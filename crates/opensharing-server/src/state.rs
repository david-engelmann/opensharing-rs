use crate::config::{ServerError, SharesFileConfig, StorageBackendConfig};
use crate::storage::AssetStorage;
use opensharing_proto::{
    AgentSkill, GlobalDistribution, Model, ModelVersion, Schema, Share, Table, Volume,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

/// Recipient ACL entry storing only the fixed-length SHA-256 digest of the bearer token.
#[derive(Clone, Debug)]
pub struct HashedRecipient {
    pub name: String,
    pub token_sha256: [u8; 32],
    pub allowed_shares: Vec<String>,
}

/// Canonical runtime record for a Table and its storage scope.
#[derive(Clone, Debug)]
pub struct TableRecord {
    pub proto: Table,
    pub version: i64,
    pub schema_string: String,
    pub partition_columns: Vec<String>,
    pub configuration: BTreeMap<String, String>,
    pub version_timestamps: BTreeMap<i64, String>,
    pub version_scopes: BTreeMap<i64, String>,
    pub scope_id: String,
    pub regional_scopes: HashMap<String, String>,
}

/// Canonical runtime record for a Volume and its storage scope.
#[derive(Clone, Debug)]
pub struct VolumeRecord {
    pub proto: Volume,
    pub scope_id: String,
    pub regional_scopes: HashMap<String, String>,
}

/// Canonical runtime record for a Model and its versions.
#[derive(Clone, Debug)]
pub struct ModelRecord {
    pub proto: Model,
    pub versions: Vec<ModelVersionRecord>,
    pub version_index: HashMap<u64, usize>,
}

/// Canonical runtime record for a ModelVersion and its storage scope.
#[derive(Clone, Debug)]
pub struct ModelVersionRecord {
    pub proto: ModelVersion,
    pub scope_id: String,
    pub regional_scopes: HashMap<String, String>,
}

/// Canonical runtime record for an AgentSkill and its storage scope.
#[derive(Clone, Debug)]
pub struct SkillRecord {
    pub proto: AgentSkill,
    pub scope_id: String,
    pub regional_scopes: HashMap<String, String>,
}

/// Canonical runtime record for a Schema.
#[derive(Clone, Debug)]
pub struct SchemaRecord {
    pub proto: Schema,
    pub tables: Vec<TableRecord>,
    pub table_index: HashMap<String, usize>,
    pub volumes: Vec<VolumeRecord>,
    pub volume_index: HashMap<String, usize>,
    pub models: Vec<ModelRecord>,
    pub model_index: HashMap<String, usize>,
    pub skills: Vec<SkillRecord>,
    pub skill_index: HashMap<String, usize>,
}

/// Canonical runtime record for a Share.
#[derive(Clone, Debug)]
pub struct ShareRecord {
    pub proto: Share,
    pub schemas: Vec<SchemaRecord>,
    pub schema_index: HashMap<String, usize>,
}

/// Prometheus-compatible atomic counters tracked by [`AppState`].
#[derive(Debug, Default)]
pub struct ServerMetrics {
    pub requests_total: AtomicU64,
    pub auth_failures_total: AtomicU64,
    pub table_queries_total: AtomicU64,
    pub table_changes_total: AtomicU64,
    pub credential_vends_total: AtomicU64,
    pub storage_bytes_served_total: AtomicU64,
}

impl ServerMetrics {
    /// Formats metrics in Prometheus text exposition format (`0.0.4`).
    pub fn render_prometheus(&self) -> String {
        format!(
            "# HELP opensharing_requests_total Total authenticated OpenSharing protocol requests.\n\
             # TYPE opensharing_requests_total counter\n\
             opensharing_requests_total {}\n\
             # HELP opensharing_auth_failures_total Total failed bearer or scoped storage auth attempts.\n\
             # TYPE opensharing_auth_failures_total counter\n\
             opensharing_auth_failures_total {}\n\
             # HELP opensharing_table_queries_total Total table snapshot queries executed.\n\
             # TYPE opensharing_table_queries_total counter\n\
             opensharing_table_queries_total {}\n\
             # HELP opensharing_table_changes_total Total table Change Data Feed queries executed.\n\
             # TYPE opensharing_table_changes_total counter\n\
             opensharing_table_changes_total {}\n\
             # HELP opensharing_credential_vends_total Total temporary credential vend requests served.\n\
             # TYPE opensharing_credential_vends_total counter\n\
             opensharing_credential_vends_total {}\n\
             # HELP opensharing_storage_bytes_served_total Total storage object bytes streamed to clients.\n\
             # TYPE opensharing_storage_bytes_served_total counter\n\
             opensharing_storage_bytes_served_total {}\n",
            self.requests_total.load(Ordering::Relaxed),
            self.auth_failures_total.load(Ordering::Relaxed),
            self.table_queries_total.load(Ordering::Relaxed),
            self.table_changes_total.load(Ordering::Relaxed),
            self.credential_vends_total.load(Ordering::Relaxed),
            self.storage_bytes_served_total.load(Ordering::Relaxed),
        )
    }
}

/// Shared Axum server state holding validated metadata, hashed recipient ACLs, and scoped storages.
pub struct AppState {
    pub signing_secret: String,
    pub credential_ttl_secs: u64,
    pub prefix: String,
    pub public_base_url: RwLock<Option<String>>,
    pub recipients: Vec<HashedRecipient>,
    pub shares: Vec<ShareRecord>,
    pub share_index: HashMap<String, usize>,
    pub storage_scopes: HashMap<String, AssetStorage>,
    pub metrics: ServerMetrics,
}

impl AppState {
    /// Builds validated in-memory state and initializes `object_store` handles for all assets.
    pub fn from_config(config: SharesFileConfig, base_dir: &Path) -> Result<Self, ServerError> {
        config.validate()?;

        let mut shares = Vec::new();
        let mut share_index = HashMap::new();
        let mut storage_scopes = HashMap::new();

        for share_cfg in &config.shares {
            let share_lc = share_cfg.name.to_ascii_lowercase();
            let mut schemas = Vec::new();
            let mut schema_index = HashMap::new();

            for schema_cfg in &share_cfg.schemas {
                let schema_lc = schema_cfg.name.to_ascii_lowercase();
                let mut tables = Vec::new();
                let mut table_index = HashMap::new();
                let mut volumes = Vec::new();
                let mut volume_index = HashMap::new();
                let mut models = Vec::new();
                let mut model_index = HashMap::new();
                let mut skills = Vec::new();
                let mut skill_index = HashMap::new();

                for tbl_cfg in &schema_cfg.tables {
                    let tbl_lc = tbl_cfg.name.to_ascii_lowercase();
                    let scope_id = format!("table:{share_lc}:{schema_lc}:{tbl_lc}");
                    let gd = tbl_cfg
                        .global_distribution
                        .as_ref()
                        .map(GlobalDistribution::from);
                    let regional_scopes = register_storage_with_replicas(
                        &scope_id,
                        &tbl_cfg.storage_location,
                        gd.as_ref(),
                        base_dir,
                        &config.storage_backends,
                        &mut storage_scopes,
                    )?;
                    let mut version_timestamps = BTreeMap::new();
                    let mut version_scopes = BTreeMap::new();
                    for hist in &tbl_cfg.history {
                        let hist_scope = format!("{scope_id}:v{}", hist.version);
                        let storage = AssetStorage::from_location_with_backends(
                            hist_scope.clone(),
                            hist.storage_location.clone(),
                            base_dir,
                            &config.storage_backends,
                        )?;
                        storage_scopes.insert(hist_scope.clone(), storage);
                        version_scopes.insert(hist.version, hist_scope);
                        if let Some(ref ts) = hist.timestamp {
                            version_timestamps.insert(hist.version, ts.clone());
                        }
                    }
                    let proto = Table {
                        name: tbl_cfg.name.clone(),
                        schema: schema_cfg.name.clone(),
                        share: share_cfg.name.clone(),
                        share_id: share_cfg.id.clone(),
                        id: tbl_cfg.id.clone(),
                        format: tbl_cfg.format,
                        storage_location: Some(tbl_cfg.storage_location.clone()),
                        access_modes: vec!["url".to_string(), "dir".to_string()],
                        global_distribution: gd,
                    };
                    table_index.insert(tbl_lc, tables.len());
                    tables.push(TableRecord {
                        proto,
                        version: tbl_cfg.version.unwrap_or(1),
                        schema_string: tbl_cfg
                            .schema_string
                            .clone()
                            .unwrap_or_else(|| "{\"type\":\"struct\",\"fields\":[]}".to_string()),
                        partition_columns: tbl_cfg.partition_columns.clone(),
                        configuration: tbl_cfg.configuration.clone(),
                        version_timestamps,
                        version_scopes,
                        scope_id,
                        regional_scopes,
                    });
                }

                for vol_cfg in &schema_cfg.volumes {
                    let vol_lc = vol_cfg.name.to_ascii_lowercase();
                    let scope_id = format!("volume:{share_lc}:{schema_lc}:{vol_lc}");
                    let gd = vol_cfg
                        .global_distribution
                        .as_ref()
                        .map(GlobalDistribution::from);
                    let regional_scopes = register_storage_with_replicas(
                        &scope_id,
                        &vol_cfg.storage_location,
                        gd.as_ref(),
                        base_dir,
                        &config.storage_backends,
                        &mut storage_scopes,
                    )?;
                    let proto = Volume {
                        name: vol_cfg.name.clone(),
                        schema: schema_cfg.name.clone(),
                        share: share_cfg.name.clone(),
                        share_id: share_cfg.id.clone(),
                        id: vol_cfg.id.clone(),
                        storage_location: vol_cfg.storage_location.clone(),
                        comment: vol_cfg.comment.clone(),
                        global_distribution: gd,
                    };
                    volume_index.insert(vol_lc, volumes.len());
                    volumes.push(VolumeRecord {
                        proto,
                        scope_id,
                        regional_scopes,
                    });
                }

                for mdl_cfg in &schema_cfg.models {
                    let mdl_lc = mdl_cfg.name.to_ascii_lowercase();
                    let mut versions = Vec::new();
                    let mut version_index = HashMap::new();
                    for ver_cfg in &mdl_cfg.versions {
                        let scope_id =
                            format!("model:{share_lc}:{schema_lc}:{mdl_lc}:v{}", ver_cfg.version);
                        let gd = ver_cfg
                            .global_distribution
                            .as_ref()
                            .map(GlobalDistribution::from);
                        let regional_scopes = register_storage_with_replicas(
                            &scope_id,
                            &ver_cfg.storage_location,
                            gd.as_ref(),
                            base_dir,
                            &config.storage_backends,
                            &mut storage_scopes,
                        )?;
                        let proto = ModelVersion {
                            model_name: mdl_cfg.name.clone(),
                            version: ver_cfg.version,
                            schema: schema_cfg.name.clone(),
                            share: share_cfg.name.clone(),
                            share_id: share_cfg.id.clone(),
                            id: ver_cfg.id.clone(),
                            status: ver_cfg.status,
                            storage_location: ver_cfg.storage_location.clone(),
                            source: ver_cfg.source.clone(),
                            run_id: ver_cfg.run_id.clone(),
                            comment: ver_cfg.comment.clone(),
                            created_at: ver_cfg.created_at,
                            updated_at: ver_cfg.updated_at,
                            global_distribution: gd,
                        };
                        version_index.insert(ver_cfg.version, versions.len());
                        versions.push(ModelVersionRecord {
                            proto,
                            scope_id,
                            regional_scopes,
                        });
                    }
                    let proto = Model {
                        name: mdl_cfg.name.clone(),
                        schema: schema_cfg.name.clone(),
                        share: share_cfg.name.clone(),
                        share_id: share_cfg.id.clone(),
                        id: mdl_cfg.id.clone(),
                        comment: mdl_cfg.comment.clone(),
                        aliases: mdl_cfg.aliases.clone(),
                        tags: mdl_cfg.tags.clone(),
                        global_distribution: mdl_cfg
                            .global_distribution
                            .as_ref()
                            .map(GlobalDistribution::from),
                    };
                    model_index.insert(mdl_lc, models.len());
                    models.push(ModelRecord {
                        proto,
                        versions,
                        version_index,
                    });
                }

                for skill_cfg in &schema_cfg.skills {
                    let skill_lc = skill_cfg.name.to_ascii_lowercase();
                    let scope_id = format!("skill:{share_lc}:{schema_lc}:{skill_lc}");
                    let gd = skill_cfg
                        .global_distribution
                        .as_ref()
                        .map(GlobalDistribution::from);
                    let regional_scopes = register_storage_with_replicas(
                        &scope_id,
                        &skill_cfg.storage_location,
                        gd.as_ref(),
                        base_dir,
                        &config.storage_backends,
                        &mut storage_scopes,
                    )?;
                    let proto = AgentSkill {
                        name: skill_cfg.name.clone(),
                        schema: schema_cfg.name.clone(),
                        share: share_cfg.name.clone(),
                        description: skill_cfg.description.clone(),
                        storage_location: skill_cfg.storage_location.clone(),
                        share_id: share_cfg.id.clone(),
                        id: skill_cfg.id.clone(),
                        license: skill_cfg.license.clone(),
                        compatibility: skill_cfg.compatibility.clone(),
                        allowed_tools: skill_cfg.allowed_tools.clone(),
                        metadata: skill_cfg.metadata.clone(),
                        global_distribution: gd,
                    };
                    skill_index.insert(skill_lc, skills.len());
                    skills.push(SkillRecord {
                        proto,
                        scope_id,
                        regional_scopes,
                    });
                }

                schema_index.insert(schema_lc, schemas.len());
                schemas.push(SchemaRecord {
                    proto: Schema {
                        name: schema_cfg.name.clone(),
                        share: share_cfg.name.clone(),
                    },
                    tables,
                    table_index,
                    volumes,
                    volume_index,
                    models,
                    model_index,
                    skills,
                    skill_index,
                });
            }

            share_index.insert(share_lc, shares.len());
            shares.push(ShareRecord {
                proto: Share {
                    name: share_cfg.name.clone(),
                    id: share_cfg.id.clone(),
                    global_distribution: share_cfg
                        .global_distribution
                        .as_ref()
                        .map(GlobalDistribution::from),
                },
                schemas,
                schema_index,
            });
        }

        let normalized_prefix = {
            let trimmed = config.server.prefix.trim().trim_end_matches('/');
            if trimmed.is_empty() {
                "/".to_string()
            } else {
                trimmed.to_string()
            }
        };

        let resolved_signing_secret = if let Some(ref env_name) = config.server.signing_secret_env {
            let name = env_name.trim();
            if !name.is_empty() {
                let val = std::env::var(name).map_err(|_| {
                        ServerError::Config(format!(
                            "environment variable '{name}' referenced by server.signing_secret_env is not set"
                        ))
                    })?;
                if val.trim().is_empty() {
                    return Err(ServerError::Config(format!(
                            "environment variable '{name}' referenced by server.signing_secret_env cannot be empty"
                        )));
                }
                val
            } else {
                config.server.signing_secret
            }
        } else {
            config.server.signing_secret
        };

        let mut recipients = Vec::with_capacity(config.recipients.len());
        for r in config.recipients {
            let resolved_token = if let Some(ref env_name) = r.bearer_token_env {
                let name = env_name.trim();
                if !name.is_empty() {
                    let val = std::env::var(name).map_err(|_| {
                        ServerError::Config(format!(
                            "environment variable '{name}' referenced by recipient '{}' bearer_token_env is not set",
                            r.name
                        ))
                    })?;
                    if val.trim().is_empty() {
                        return Err(ServerError::Config(format!(
                            "environment variable '{name}' referenced by recipient '{}' bearer_token_env cannot be empty",
                            r.name
                        )));
                    }
                    val
                } else {
                    r.bearer_token
                }
            } else {
                r.bearer_token
            };
            let digest: [u8; 32] = Sha256::digest(resolved_token.as_bytes()).into();
            recipients.push(HashedRecipient {
                name: r.name,
                token_sha256: digest,
                allowed_shares: r.allowed_shares,
            });
        }

        Ok(Self {
            signing_secret: resolved_signing_secret,
            credential_ttl_secs: config.server.credential_ttl_secs,
            prefix: normalized_prefix,
            public_base_url: RwLock::new(None),
            recipients,
            shares,
            share_index,
            storage_scopes,
            metrics: ServerMetrics::default(),
        })
    }

    /// Sets the externally reachable base URL (used when vending local signed storage URLs).
    pub fn set_public_base_url(&self, base_url: String) {
        if let Ok(mut guard) = self.public_base_url.write() {
            *guard = Some(base_url.trim_end_matches('/').to_string());
        }
    }

    /// Case-insensitive share lookup.
    pub fn find_share(&self, share: &str) -> Option<&ShareRecord> {
        let idx = *self.share_index.get(&share.to_ascii_lowercase())?;
        self.shares.get(idx)
    }

    /// Case-insensitive schema lookup inside a share.
    pub fn find_schema<'a>(
        &'a self,
        share: &str,
        schema: &str,
    ) -> Option<(&'a ShareRecord, &'a SchemaRecord)> {
        let share_rec = self.find_share(share)?;
        let idx = *share_rec.schema_index.get(&schema.to_ascii_lowercase())?;
        Some((share_rec, share_rec.schemas.get(idx)?))
    }
}

fn register_storage_with_replicas(
    primary_scope_id: &str,
    primary_location: &str,
    gd: Option<&GlobalDistribution>,
    base_dir: &Path,
    backends: &[StorageBackendConfig],
    scopes: &mut HashMap<String, AssetStorage>,
) -> Result<HashMap<String, String>, ServerError> {
    let primary = AssetStorage::from_location_with_backends(
        primary_scope_id.to_string(),
        primary_location.to_string(),
        base_dir,
        backends,
    )?;
    scopes.insert(primary_scope_id.to_string(), primary);

    let mut regional_scopes = HashMap::new();
    if let Some(dist) = gd {
        for replica in &dist.replicas {
            let region_lc = replica.region.to_ascii_lowercase();
            let replica_scope_id = format!("{primary_scope_id}:region:{region_lc}");
            if !scopes.contains_key(&replica_scope_id) {
                let storage = AssetStorage::from_location_with_backends(
                    replica_scope_id.clone(),
                    replica.storage_location.clone(),
                    base_dir,
                    backends,
                )?;
                scopes.insert(replica_scope_id.clone(), storage);
            }
            regional_scopes.entry(region_lc).or_insert(replica_scope_id);
        }
    }
    Ok(regional_scopes)
}
