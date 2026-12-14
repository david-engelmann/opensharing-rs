use clap::{Parser, Subcommand, ValueEnum};
use opensharing_client::{
    parse_ls_target, parse_three_part_name, verify_lockfile, write_batches_to_parquet,
    MountOptions, OpenSharingClient, ResponseFormatMode, TableReadOptions,
};
use opensharing_proto::{AssetKind, TableChangesRequest, TableQueryRequest};
use opensharing_server::SharesFileConfig;
use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, ValueEnum)]
enum CliResponseFormat {
    Delta,
    Parquet,
}

impl From<CliResponseFormat> for ResponseFormatMode {
    fn from(value: CliResponseFormat) -> Self {
        match value {
            CliResponseFormat::Delta => ResponseFormatMode::Delta,
            CliResponseFormat::Parquet => ResponseFormatMode::Parquet,
        }
    }
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum QueryOutputFormat {
    Json,
    Jsonl,
    Table,
    Csv,
}

#[derive(Parser)]
#[command(
    name = "opensharing",
    version,
    about = "Rust OpenSharing v2 server, client, and AgentSkill mounter",
    after_long_help = "Exit codes:\n  0  Success\n  1  Runtime, authentication, protocol, or integrity verification error\n  2  Invalid CLI arguments or usage"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Scaffold a local shares.toml, recipient.share (0600), and sample data directory.
    Init {
        /// Target workspace directory for generated configuration files.
        #[arg(long, default_value = ".")]
        dir: PathBuf,
        /// TCP bind address written into shares.toml and recipient.share.
        #[arg(long, default_value = "127.0.0.1:8088")]
        bind: String,
        /// Initial share name created in shares.toml.
        #[arg(long, default_value = "demo_share")]
        share: String,
        /// Overwrite existing shares.toml or recipient.share files.
        #[arg(long)]
        force: bool,
    },
    /// Start the self-hosted OpenSharing v2 server backed by shares.toml.
    Serve {
        /// Path to the shares.toml server configuration file.
        #[arg(long, default_value = "examples/shares.toml")]
        config: PathBuf,
        /// Optional override for the TCP bind address (e.g. 127.0.0.1:8088).
        #[arg(long)]
        bind: Option<String>,
    },
    /// List shares, schemas, or assets inside a share.schema (with tolerant capability detection).
    Ls {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Optional share or share.schema target (omit to list all shares).
        #[arg(value_name = "TARGET")]
        target: Option<String>,
    },
    /// Inspect metadata for a Table, Volume, Model, or AgentSkill.
    Inspect {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Three-part asset identifier (share.schema.asset).
        #[arg(value_name = "SHARE.SCHEMA.ASSET")]
        asset: String,
        /// Asset kind: table, volume, model, or skill.
        #[arg(long)]
        kind: String,
        /// Optional model version number (when --kind model).
        #[arg(long)]
        version: Option<u64>,
    },
    /// Query and decode rows from a Delta or Parquet table (supports Deletion Vectors & Column Mapping).
    Query {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Three-part table identifier (share.schema.table).
        #[arg(value_name = "SHARE.SCHEMA.TABLE")]
        table: String,
        /// Read a specific historical snapshot version (requires history sharing).
        #[arg(long)]
        version: Option<i64>,
        /// Read the snapshot as of an RFC3339 timestamp (requires history sharing).
        #[arg(long)]
        timestamp: Option<String>,
        /// Maximum number of decoded rows to return.
        #[arg(long)]
        limit: Option<usize>,
        /// Comma-separated list of columns to project in output.
        #[arg(long, value_delimiter = ',')]
        columns: Option<Vec<String>>,
        /// JSON predicate hint expression passed to the server (e.g. partition equal/and/or JSON).
        #[arg(long, value_name = "JSON")]
        predicate_hints: Option<String>,
        /// Maximum concurrent file downloads during multi-file table reads.
        #[arg(long, default_value_t = 8)]
        concurrency: usize,
        /// Write decoded Arrow batches directly to a Parquet file instead of stdout rows.
        #[arg(long, value_name = "PATH")]
        out_parquet: Option<PathBuf>,
        /// Negotiated response format via delta-sharing-capabilities header.
        #[arg(long, value_enum, default_value_t = CliResponseFormat::Delta)]
        format: CliResponseFormat,
        /// Output rendering format.
        #[arg(long, value_enum, default_value_t = QueryOutputFormat::Json)]
        output: QueryOutputFormat,
        /// Include Databricks internal row-tracking columns (`_row-id-col-*`, `_row-commit-version-col-*`).
        #[arg(long)]
        include_internal_columns: bool,
    },
    /// Query a table's Change Data Feed (GET .../changes).
    Changes {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Three-part table identifier (share.schema.table).
        #[arg(value_name = "SHARE.SCHEMA.TABLE")]
        table: String,
        /// Inclusive starting table version.
        #[arg(long)]
        starting_version: Option<i64>,
        /// Inclusive ending table version.
        #[arg(long)]
        ending_version: Option<i64>,
        /// Starting RFC3339 timestamp.
        #[arg(long)]
        starting_timestamp: Option<String>,
        /// Ending RFC3339 timestamp.
        #[arg(long)]
        ending_timestamp: Option<String>,
        /// Download and decode CDF row changes with `_change_type`, `_commit_version`, and `_commit_timestamp`.
        #[arg(long)]
        decode: bool,
        /// Comma-separated list of columns to project when `--decode` is enabled.
        #[arg(long, value_delimiter = ',')]
        columns: Option<Vec<String>>,
        /// Maximum number of decoded change rows when `--decode` is enabled.
        #[arg(long)]
        limit: Option<usize>,
        /// Maximum concurrent file downloads when `--decode` is enabled.
        #[arg(long, default_value_t = 8)]
        concurrency: usize,
        /// Output rendering format when `--decode` is enabled.
        #[arg(long, value_enum, default_value_t = QueryOutputFormat::Json)]
        output: QueryOutputFormat,
        /// Include internal Delta row-tracking columns when `--decode` is enabled.
        #[arg(long)]
        include_internal_columns: bool,
        /// Negotiated response format via delta-sharing-capabilities header.
        #[arg(long, value_enum, default_value_t = CliResponseFormat::Delta)]
        format: CliResponseFormat,
    },
    /// Pull an asset's files via vended temporary credentials (or pre-signed URLs) into --out.
    Pull {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Three-part asset identifier (share.schema.asset).
        #[arg(value_name = "SHARE.SCHEMA.ASSET")]
        asset: String,
        /// Output directory where files will be downloaded.
        #[arg(long)]
        out: PathBuf,
        /// Optional asset kind hint: table, volume, model, or skill.
        #[arg(long)]
        kind: Option<String>,
        /// Optional model version number when pulling a Model.
        #[arg(long)]
        version: Option<u64>,
    },
    /// Mount a governed AgentSkill into a target directory with SHA-256 lockfile verification.
    Mount {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Three-part skill identifier (share.schema.skill).
        #[arg(value_name = "SHARE.SCHEMA.SKILL")]
        skill: String,
        /// Directory in which the skill subdirectory will be mounted.
        #[arg(long)]
        target: PathBuf,
        /// Lockfile path to write or validate against.
        #[arg(long, default_value = "opensharing.lock")]
        lock: PathBuf,
        /// Overwrite existing lockfile entries for this skill instead of requiring equality.
        #[arg(long)]
        update_lock: bool,
    },
    /// Verify mounted AgentSkills offline against opensharing.lock and/or verify a live server profile.
    Verify {
        /// Lockfile path to verify offline when present.
        #[arg(long, default_value = "opensharing.lock")]
        lock: PathBuf,
        /// Optional .share profile to verify server capabilities, table reads, and CDF support.
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Optional table identifier (share.schema.table) to verify when --profile is provided.
        #[arg(long, value_name = "SHARE.SCHEMA.TABLE")]
        table: Option<String>,
    },
    /// Capture live OpenSharing v2 protocol traffic into a scrubbed VCR conformance cassette.
    Capture {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Destination path for the scrubbed JSON cassette.
        #[arg(long)]
        out: PathBuf,
        /// Optional share name filter.
        #[arg(long)]
        share: Option<String>,
        /// Optional schema name filter.
        #[arg(long)]
        schema: Option<String>,
    },
    /// Fetch an eval/benchmark dataset in memory and append a structured JSONL audit log entry.
    EvalFetch {
        /// Path to the .share recipient profile JSON file (or set OPENSHARING_PROFILE).
        #[arg(long)]
        profile: Option<PathBuf>,
        /// Three-part dataset identifier (share.schema.asset).
        #[arg(value_name = "SHARE.SCHEMA.ASSET")]
        dataset: String,
        /// Path to append the JSONL audit entry.
        #[arg(long)]
        audit_log: PathBuf,
        /// Optional asset kind hint: table or volume.
        #[arg(long)]
        kind: Option<String>,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    match cli.command {
        Commands::Init {
            dir,
            bind,
            share,
            force,
        } => {
            init_workspace(&dir, &bind, &share, force)?;
        }
        Commands::Serve { config, bind } => {
            let cfg = SharesFileConfig::from_path(&config)?;
            let base_dir = config
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .map(PathBuf::from)
                .unwrap_or_else(|| PathBuf::from("."));
            opensharing_server::serve(cfg, base_dir, bind).await?;
        }
        Commands::Ls { profile, target } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            match parse_ls_target(target.as_deref())? {
                (None, None) => {
                    let shares = client.list_all_shares().await?;
                    println!("{}", serde_json::to_string_pretty(&shares)?);
                }
                (Some(share), None) => {
                    let schemas = client.list_all_schemas(&share).await?;
                    println!("{}", serde_json::to_string_pretty(&schemas)?);
                }
                (Some(share), Some(schema)) => {
                    let caps = client.discover_capabilities(&share, &schema).await?;
                    let tables = if caps.tables {
                        client.list_all_tables_in_schema(&share, &schema).await?
                    } else {
                        Vec::new()
                    };
                    let volumes = if caps.volumes {
                        client.list_all_volumes(&share, &schema).await?
                    } else {
                        Vec::new()
                    };
                    let models = if caps.models {
                        client.list_all_models(&share, &schema).await?
                    } else {
                        Vec::new()
                    };
                    let skills = if caps.skills {
                        client.list_all_skills(&share, &schema).await?
                    } else {
                        Vec::new()
                    };
                    let summary = serde_json::json!({
                        "share": share,
                        "schema": schema,
                        "capabilities": caps,
                        "tables": tables,
                        "volumes": volumes,
                        "models": models,
                        "skills": skills,
                    });
                    println!("{}", serde_json::to_string_pretty(&summary)?);
                }
                (None, Some(_)) => unreachable!(),
            }
        }
        Commands::Inspect {
            profile,
            asset,
            kind,
            version,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let (share, schema, name) = parse_three_part_name(&asset)?;
            let parsed_kind = AssetKind::parse(&kind)?;
            match parsed_kind {
                AssetKind::Table => {
                    let ver = client.get_table_version(&share, &schema, &name).await?;
                    let meta = client.get_table_metadata(&share, &schema, &name).await?;
                    let query = client
                        .query_table(&share, &schema, &name, &TableQueryRequest::default())
                        .await?;
                    let out = serde_json::json!({
                        "kind": "table",
                        "share": share,
                        "schema": schema,
                        "name": name,
                        "version": ver,
                        "protocol": meta.protocol,
                        "metadata": meta.metadata,
                        "fileCount": query.files.len(),
                    });
                    println!("{}", serde_json::to_string_pretty(&out)?);
                }
                AssetKind::Volume => {
                    let vol = client.get_volume(&share, &schema, &name).await?;
                    println!("{}", serde_json::to_string_pretty(&vol)?);
                }
                AssetKind::Model => {
                    if let Some(v) = version {
                        let mv = client.get_model_version(&share, &schema, &name, v).await?;
                        println!("{}", serde_json::to_string_pretty(&mv)?);
                    } else {
                        let mdl = client.get_model(&share, &schema, &name).await?;
                        let versions = client
                            .list_model_versions(&share, &schema, &name, None, None)
                            .await?;
                        let out = serde_json::json!({
                            "model": mdl,
                            "versions": versions.items,
                        });
                        println!("{}", serde_json::to_string_pretty(&out)?);
                    }
                }
                AssetKind::Skill => {
                    let skill = client.get_skill(&share, &schema, &name).await?;
                    println!("{}", serde_json::to_string_pretty(&skill)?);
                }
            }
        }
        Commands::Query {
            profile,
            table,
            version,
            timestamp,
            limit,
            columns,
            predicate_hints,
            concurrency,
            out_parquet,
            format,
            output,
            include_internal_columns,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let (share, schema, name) = parse_three_part_name(&table)?;
            let parsed_hints = predicate_hints
                .as_deref()
                .map(serde_json::from_str::<serde_json::Value>)
                .transpose()
                .map_err(|err| format!("invalid --predicate-hints JSON: {err}"))?;
            let req = TableQueryRequest {
                version,
                timestamp,
                limit_hint: limit.map(|l| l as u64),
                json_predicate_hints: parsed_hints,
                ..Default::default()
            };
            let options = TableReadOptions {
                columns,
                concurrency: concurrency.max(1),
                limit,
                strip_internal_columns: !include_internal_columns,
            };
            if let Some(parquet_path) = out_parquet {
                let batch_res = client
                    .read_table_batches(&share, &schema, &name, &req, format.into(), &options)
                    .await?;
                let row_count = write_batches_to_parquet(&batch_res.batches, &parquet_path)?;
                let summary = serde_json::json!({
                    "outParquet": parquet_path.display().to_string(),
                    "version": batch_res.version,
                    "responseFormat": batch_res.response_format,
                    "accessMode": batch_res.access_mode,
                    "fileCount": batch_res.file_count,
                    "rowCount": row_count,
                });
                println!("{}", serde_json::to_string_pretty(&summary)?);
            } else {
                let result = client
                    .read_table_rows_with_options(
                        &share,
                        &schema,
                        &name,
                        &req,
                        format.into(),
                        &options,
                    )
                    .await?;
                render_table_read_result(&result, output)?;
            }
        }
        Commands::Changes {
            profile,
            table,
            starting_version,
            ending_version,
            starting_timestamp,
            ending_timestamp,
            decode,
            columns,
            limit,
            concurrency,
            output,
            include_internal_columns,
            format,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let (share, schema, name) = parse_three_part_name(&table)?;
            let req = TableChangesRequest {
                starting_version,
                ending_version,
                starting_timestamp,
                ending_timestamp,
                include_historical_metadata: Some(true),
            };
            if decode {
                let options = TableReadOptions {
                    columns,
                    concurrency: concurrency.max(1),
                    limit,
                    strip_internal_columns: !include_internal_columns,
                };
                let result = client
                    .read_table_changes_rows(&share, &schema, &name, &req, format.into(), &options)
                    .await?;
                render_table_read_result(&result, output)?;
            } else {
                let resp = client
                    .query_table_changes(&share, &schema, &name, &req, format.into())
                    .await?;
                let resolved = resp.resolved_files();
                let out = serde_json::json!({
                    "share": share,
                    "schema": schema,
                    "table": name,
                    "protocol": resp.protocol,
                    "metadata": resp.metadata,
                    "files": resp.files,
                    "resolvedFiles": resolved,
                    "endStream": resp.end_stream_action,
                });
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
        }
        Commands::Pull {
            profile,
            asset,
            out,
            kind,
            version,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let (share, schema, name) = parse_three_part_name(&asset)?;
            let parsed_kind = kind.as_deref().map(AssetKind::parse).transpose()?;
            let report = client
                .pull_asset(&share, &schema, &name, parsed_kind, version, &out)
                .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Mount {
            profile,
            skill,
            target,
            lock,
            update_lock,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let (share, schema, name) = parse_three_part_name(&skill)?;
            let report = client
                .mount_skill_with_options(
                    &share,
                    &schema,
                    &name,
                    &target,
                    &lock,
                    MountOptions { update_lock },
                )
                .await?;
            println!("{}", serde_json::to_string_pretty(&report)?);
        }
        Commands::Verify {
            lock,
            profile,
            table,
        } => {
            if let Some(profile_path) = profile {
                let lock_report = if lock.exists() {
                    Some(verify_lockfile(&lock)?)
                } else {
                    None
                };
                let client = OpenSharingClient::from_profile_path(&profile_path)?;
                let shares = client.list_all_shares().await?;
                let (target_share, target_schema, target_table) = if let Some(ref tbl) = table {
                    let (sh, sc, t) = parse_three_part_name(tbl)?;
                    (Some(sh), Some(sc), Some(t))
                } else if let Some(first_share) = shares.first() {
                    let schemas = client.list_all_schemas(&first_share.name).await?;
                    if let Some(first_schema) = schemas.first() {
                        let tables = client
                            .list_all_tables_in_schema(&first_share.name, &first_schema.name)
                            .await?;
                        (
                            Some(first_share.name.clone()),
                            Some(first_schema.name.clone()),
                            tables.first().map(|t| t.name.clone()),
                        )
                    } else {
                        (Some(first_share.name.clone()), None, None)
                    }
                } else {
                    (None, None, None)
                };

                let capabilities = match (&target_share, &target_schema) {
                    (Some(sh), Some(sc)) => Some(client.discover_capabilities(sh, sc).await?),
                    _ => None,
                };

                let table_check = match (&target_share, &target_schema, &target_table) {
                    (Some(sh), Some(sc), Some(tbl)) => {
                        let version = client.get_table_version(sh, sc, tbl).await?;
                        let read_res = client
                            .read_table_rows(
                                sh,
                                sc,
                                tbl,
                                &TableQueryRequest {
                                    limit_hint: Some(5),
                                    ..Default::default()
                                },
                                ResponseFormatMode::Delta,
                            )
                            .await?;
                        let cdf_status = match client
                            .query_table_changes(
                                sh,
                                sc,
                                tbl,
                                &TableChangesRequest {
                                    starting_version: Some(0),
                                    ending_version: Some(version),
                                    ..Default::default()
                                },
                                ResponseFormatMode::Delta,
                            )
                            .await
                        {
                            Ok(changes) => serde_json::json!({
                                "supported": true,
                                "actionCount": changes.resolved_files().len(),
                            }),
                            Err(err) => serde_json::json!({
                                "supported": false,
                                "detail": err.to_string(),
                            }),
                        };
                        Some(serde_json::json!({
                            "table": format!("{sh}.{sc}.{tbl}"),
                            "version": version,
                            "responseFormat": read_res.response_format,
                            "accessMode": read_res.access_mode,
                            "fileCount": read_res.file_count,
                            "sampleRowCount": read_res.rows.len(),
                            "cdf": cdf_status,
                        }))
                    }
                    _ => None,
                };

                let report = serde_json::json!({
                    "lockfile": lock_report,
                    "shareCount": shares.len(),
                    "capabilities": capabilities,
                    "tableCheck": table_check,
                });
                println!("{}", serde_json::to_string_pretty(&report)?);
            } else {
                let report = verify_lockfile(&lock)?;
                println!("{}", serde_json::to_string_pretty(&report)?);
            }
        }
        Commands::Capture {
            profile,
            out,
            share,
            schema,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let report = client
                .capture_conformance_cassette(share.as_deref(), schema.as_deref(), &out)
                .await?;
            let summary = serde_json::json!({
                "outPath": report.out_path,
                "interactionCount": report.cassette.interactions.len(),
                "protoChecks": report.proto_checks,
            });
            println!("{}", serde_json::to_string_pretty(&summary)?);
        }
        Commands::EvalFetch {
            profile,
            dataset,
            audit_log,
            kind,
        } => {
            let profile_path = resolve_profile(profile)?;
            let client = OpenSharingClient::from_profile_path(&profile_path)?;
            let (share, schema, name) = parse_three_part_name(&dataset)?;
            let parsed_kind = kind.as_deref().map(AssetKind::parse).transpose()?;
            let entry = client
                .eval_fetch(&share, &schema, &name, parsed_kind, &audit_log)
                .await?;
            println!("{}", serde_json::to_string_pretty(&entry)?);
        }
    }
    Ok(())
}

fn resolve_profile(cli_profile: Option<PathBuf>) -> Result<PathBuf, Box<dyn std::error::Error>> {
    if let Some(p) = cli_profile {
        return Ok(p);
    }
    if let Some(env_val) = std::env::var_os("OPENSHARING_PROFILE") {
        let s = env_val.to_string_lossy().trim().to_string();
        if !s.is_empty() {
            return Ok(PathBuf::from(s));
        }
    }
    Err("missing .share profile: pass --profile <PATH> or set OPENSHARING_PROFILE".into())
}

fn init_workspace(
    dir: &Path,
    bind: &str,
    share: &str,
    force: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if share.trim().is_empty() {
        return Err("--share cannot be empty".into());
    }
    let data_dir = dir.join("data");
    let shares_path = dir.join("shares.toml");
    let profile_path = dir.join("recipient.share");
    if !force && (shares_path.exists() || profile_path.exists()) {
        return Err(format!(
            "refusing to overwrite existing files in {} (pass --force to overwrite)",
            dir.display()
        )
        .into());
    }

    fs::create_dir_all(&data_dir)?;
    let signing_secret = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let bearer_token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let share_id = Uuid::new_v4().to_string();
    let table_id = Uuid::new_v4().to_string();

    let shares_toml = format!(
        "[server]\n\
         bind = \"{bind}\"\n\
         prefix = \"/api/2.0/sharing\"\n\
         signing_secret = \"{signing_secret}\"\n\
         credential_ttl_secs = 900\n\
         \n\
         [[recipients]]\n\
         name = \"default-recipient\"\n\
         bearer_token = \"{bearer_token}\"\n\
         allowed_shares = [\"{share}\"]\n\
         \n\
         [[shares]]\n\
         name = \"{share}\"\n\
         id = \"{share_id}\"\n\
         \n\
         [[shares.schemas]]\n\
         name = \"default\"\n\
         \n\
         [[shares.schemas.tables]]\n\
         name = \"demo_table\"\n\
         id = \"{table_id}\"\n\
         format = \"delta\"\n\
         storage_location = \"file://./data\"\n\
         version = 1\n"
    );
    fs::write(&shares_path, shares_toml)?;

    let profile_json = serde_json::json!({
        "shareCredentialsVersion": 1,
        "endpoint": format!("http://{bind}/api/2.0/sharing"),
        "bearerToken": bearer_token,
        "expirationTime": "2035-01-01T00:00:00Z"
    });
    fs::write(
        &profile_path,
        format!("{}\n", serde_json::to_string_pretty(&profile_json)?),
    )?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&profile_path, fs::Permissions::from_mode(0o600))?;
    }

    let out = serde_json::json!({
        "sharesConfig": shares_path.display().to_string(),
        "profile": profile_path.display().to_string(),
        "dataDir": data_dir.display().to_string(),
        "nextSteps": [
            format!("opensharing serve --config {}", shares_path.display()),
            format!("opensharing ls --profile {}", profile_path.display()),
        ]
    });
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

fn render_table_read_result(
    result: &opensharing_client::TableReadResult,
    output: QueryOutputFormat,
) -> Result<(), Box<dyn std::error::Error>> {
    match output {
        QueryOutputFormat::Json => {
            let out = serde_json::json!({
                "version": result.version,
                "responseFormat": result.response_format,
                "accessMode": result.access_mode,
                "fileCount": result.file_count,
                "rowCount": result.rows.len(),
                "rows": result.rows,
            });
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        QueryOutputFormat::Jsonl => {
            for row in &result.rows {
                println!("{}", serde_json::to_string(row)?);
            }
        }
        QueryOutputFormat::Table => {
            print_rows_ascii_table(&result.rows);
        }
        QueryOutputFormat::Csv => {
            print!("{}", format_rows_as_csv(&result.rows));
        }
    }
    Ok(())
}

fn collect_row_columns(rows: &[serde_json::Value]) -> Vec<String> {
    let mut cols = Vec::new();
    let mut seen = BTreeSet::new();
    for row in rows {
        if let Some(obj) = row.as_object() {
            for key in obj.keys() {
                if seen.insert(key.clone()) {
                    cols.push(key.clone());
                }
            }
        }
    }
    cols
}

fn escape_csv_field(field: &str) -> String {
    if field.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", field.replace('"', "\"\""))
    } else {
        field.to_string()
    }
}

fn format_rows_as_csv(rows: &[serde_json::Value]) -> String {
    if rows.is_empty() {
        return String::new();
    }
    let cols = collect_row_columns(rows);
    if cols.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    let header: Vec<String> = cols.iter().map(|c| escape_csv_field(c)).collect();
    out.push_str(&header.join(","));
    out.push('\n');
    for row in rows {
        let obj = row.as_object();
        let line: Vec<String> = cols
            .iter()
            .map(|c| {
                let raw = match obj.and_then(|m| m.get(c)) {
                    None | Some(serde_json::Value::Null) => String::new(),
                    Some(serde_json::Value::String(s)) => s.clone(),
                    Some(other) => other.to_string(),
                };
                escape_csv_field(&raw)
            })
            .collect();
        out.push_str(&line.join(","));
        out.push('\n');
    }
    out
}

fn format_cell(val: Option<&serde_json::Value>) -> String {
    match val {
        None | Some(serde_json::Value::Null) => "null".to_string(),
        Some(serde_json::Value::String(s)) => s.clone(),
        Some(other) => other.to_string(),
    }
}

fn print_rows_ascii_table(rows: &[serde_json::Value]) {
    if rows.is_empty() {
        println!("(empty table: 0 rows)");
        return;
    }

    let cols = collect_row_columns(rows);
    if cols.is_empty() {
        println!("({} rows)", rows.len());
        return;
    }

    let mut widths: Vec<usize> = cols.iter().map(|c| c.len()).collect();
    let formatted_rows: Vec<Vec<String>> = rows
        .iter()
        .map(|row| {
            let obj = row.as_object();
            cols.iter()
                .enumerate()
                .map(|(idx, col)| {
                    let cell = format_cell(obj.and_then(|m| m.get(col)));
                    widths[idx] = widths[idx].max(cell.len());
                    cell
                })
                .collect()
        })
        .collect();

    let header_cells: Vec<String> = cols
        .iter()
        .enumerate()
        .map(|(i, col)| format!("{:<width$}", col, width = widths[i]))
        .collect();
    println!("| {} |", header_cells.join(" | "));

    let sep_cells: Vec<String> = widths.iter().map(|w| "-".repeat(*w)).collect();
    println!("|-{}-|", sep_cells.join("-|-"));

    for row in formatted_rows {
        let cells: Vec<String> = row
            .iter()
            .enumerate()
            .map(|(i, val)| format!("{:<width$}", val, width = widths[i]))
            .collect();
        println!("| {} |", cells.join(" | "));
    }
}
