use chrono::Utc;
use opensharing_client::{
    EvalAuditEntry, OpenSharingClient, ProviderCapabilities, ResponseFormatMode,
};
use opensharing_proto::{
    AssetKind, Lockfile, ModelVersionStatus, ScopedObjectEntry, ScopedObjectList, ShareProfile,
    TableChangesRequest, TableFormat, TableQueryRequest, TemporaryCredentialsRequest,
};
use opensharing_server::{
    mint_token, spawn_ephemeral, AssetStorage, DistributionReplicaConfig, GlobalDistributionConfig,
    ModelConfig, ModelVersionConfig, RecipientConfig, SchemaConfig, ScopedTokenClaims,
    ServerConfig, ShareConfig, SharesFileConfig, SkillConfig, StorageBackendConfig, TableConfig,
    TableVersionConfig, VolumeConfig,
};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::TempDir;
use tokio::process::Command;

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("repo root")
}

fn build_fixture_config(root: &Path, ttl_secs: u64) -> SharesFileConfig {
    let tbl_dir = root.join("table_scores");
    let vol_dir = root.join("vol_corpus");
    let mdl_v1_dir = root.join("model_v1");
    let mdl_v2_dir = root.join("model_v2");
    let skill_primary = root.join("skill_primary");
    let skill_eu = root.join("skill_eu");
    let skill_b = root.join("skill_b");
    let secret_dir = root.join("secret_share");

    for d in [
        &tbl_dir,
        &vol_dir,
        &mdl_v1_dir,
        &mdl_v2_dir,
        &skill_primary,
        &skill_eu,
        &skill_b,
        &secret_dir,
    ] {
        fs::create_dir_all(d).expect("create fixture dir");
    }
    fs::create_dir_all(skill_primary.join("scripts")).expect("create scripts dir");

    fs::write(tbl_dir.join("part-0000.parquet"), b"PARQUET_DATA_1").expect("write tbl 1");
    fs::write(tbl_dir.join("part-0001.parquet"), b"PARQUET_DATA_2").expect("write tbl 2");
    fs::write(vol_dir.join("prompts.jsonl"), b"{\"id\":1}\n").expect("write vol");
    fs::write(mdl_v1_dir.join("weights.bin"), b"READY_WEIGHTS_V1").expect("write model v1");
    fs::write(mdl_v2_dir.join("weights.bin"), b"PENDING_WEIGHTS_V2").expect("write model v2");
    fs::write(
        skill_primary.join("SKILL.md"),
        "---\nname: hello-skill\ndescription: Primary skill\n---\n# Primary\n",
    )
    .expect("write skill primary");
    fs::write(
        skill_primary.join("scripts/helper.sh"),
        "#!/bin/sh\necho ok\n",
    )
    .expect("write helper");
    fs::write(
        skill_eu.join("SKILL.md"),
        "---\nname: hello-skill\ndescription: EU Replica skill\n---\n# EU Replica\n",
    )
    .expect("write skill eu");
    fs::write(
        skill_b.join("SKILL.md"),
        "---\nname: second-skill\ndescription: Second skill\n---\n# Second\n",
    )
    .expect("write skill b");
    fs::write(secret_dir.join("classified.txt"), b"TOP_SECRET_SHARE_DATA").expect("write secret");

    SharesFileConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            prefix: "/api/2.0/sharing".into(),
            signing_secret: "integration-test-hmac-secret".into(),
            credential_ttl_secs: ttl_secs,
            ..Default::default()
        },
        storage_backends: vec![],
        recipients: vec![RecipientConfig {
            name: "test-agent".into(),
            bearer_token: "test-bearer-123".into(),
            allowed_shares: vec!["agent_hub".into()],
            ..Default::default()
        }],
        shares: vec![
            ShareConfig {
                name: "agent_hub".into(),
                id: Some("share-agent-hub".into()),
                global_distribution: None,
                schemas: vec![SchemaConfig {
                    name: "core".into(),
                    tables: vec![TableConfig {
                        name: "benchmark_scores".into(),
                        id: Some("tbl-1".into()),
                        format: TableFormat::Delta,
                        storage_location: format!("file://{}", tbl_dir.display()),
                        version: Some(3),
                        schema_string: None,
                        partition_columns: vec![],
                        configuration: BTreeMap::new(),
                        history: vec![],
                        global_distribution: None,
                    }],
                    volumes: vec![VolumeConfig {
                        name: "eval_corpus".into(),
                        id: Some("vol-1".into()),
                        storage_location: format!("file://{}", vol_dir.display()),
                        comment: Some("eval prompts".into()),
                        global_distribution: None,
                    }],
                    models: vec![ModelConfig {
                        name: "tiny-reranker".into(),
                        id: Some("mdl-1".into()),
                        comment: None,
                        aliases: BTreeMap::from([("champion".into(), 1)]),
                        tags: BTreeMap::new(),
                        global_distribution: None,
                        versions: vec![
                            ModelVersionConfig {
                                version: 1,
                                id: Some("mv-1".into()),
                                status: ModelVersionStatus::Ready,
                                storage_location: format!("file://{}", mdl_v1_dir.display()),
                                source: None,
                                run_id: None,
                                comment: None,
                                created_at: None,
                                updated_at: None,
                                global_distribution: None,
                            },
                            ModelVersionConfig {
                                version: 2,
                                id: Some("mv-2".into()),
                                status: ModelVersionStatus::PendingRegistration,
                                storage_location: format!("file://{}", mdl_v2_dir.display()),
                                source: None,
                                run_id: None,
                                comment: None,
                                created_at: None,
                                updated_at: None,
                                global_distribution: None,
                            },
                        ],
                    }],
                    skills: vec![
                        SkillConfig {
                            name: "hello-skill".into(),
                            id: Some("sk-1".into()),
                            description: "Primary test skill".into(),
                            storage_location: format!("file://{}", skill_primary.display()),
                            license: Some("MIT".into()),
                            compatibility: Some("Any agent".into()),
                            allowed_tools: Some("Read".into()),
                            metadata: BTreeMap::new(),
                            global_distribution: Some(GlobalDistributionConfig {
                                primary_cloud: Some("local".into()),
                                primary_region: Some("us-east-1".into()),
                                replicas: vec![DistributionReplicaConfig {
                                    cloud: "local".into(),
                                    region: "eu-west-1".into(),
                                    storage_location: format!("file://{}", skill_eu.display()),
                                    priority: Some(1),
                                }],
                                replication_policy: Some("sync".into()),
                            }),
                        },
                        SkillConfig {
                            name: "second-skill".into(),
                            id: Some("sk-2".into()),
                            description: "Second test skill for pagination".into(),
                            storage_location: format!("file://{}", skill_b.display()),
                            license: None,
                            compatibility: None,
                            allowed_tools: None,
                            metadata: BTreeMap::new(),
                            global_distribution: None,
                        },
                    ],
                }],
            },
            ShareConfig {
                name: "enterprise_private".into(),
                id: Some("share-private".into()),
                global_distribution: None,
                schemas: vec![SchemaConfig {
                    name: "restricted".into(),
                    tables: vec![],
                    volumes: vec![VolumeConfig {
                        name: "classified".into(),
                        id: Some("vol-secret".into()),
                        storage_location: format!("file://{}", secret_dir.display()),
                        comment: None,
                        global_distribution: None,
                    }],
                    models: vec![],
                    skills: vec![],
                }],
            },
        ],
    }
}

fn client_for(addr: std::net::SocketAddr, token: &str) -> OpenSharingClient {
    OpenSharingClient::from_profile(ShareProfile {
        share_credentials_version: 1,
        endpoint: format!("http://{addr}/api/2.0/sharing"),
        bearer_token: token.into(),
        expiration_time: None,
    })
    .expect("client")
}

#[tokio::test]
async fn e2e_all_four_assets_and_global_distribution() {
    let tmp = TempDir::new().expect("tempdir");
    let cfg = build_fixture_config(tmp.path(), 900);
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn");
    let client = client_for(addr, "test-bearer-123");

    // Shares & Schemas
    let shares = client.list_all_shares().await.expect("list shares");
    assert_eq!(shares.len(), 1);
    assert_eq!(shares[0].name, "agent_hub");
    let share = client.get_share("AGENT_HUB").await.expect("get share");
    assert_eq!(share.name, "agent_hub");
    let schemas = client.list_all_schemas("agent_hub").await.expect("schemas");
    assert_eq!(schemas[0].name, "core");

    // 1. Table (version, metadata, query, signed URL fetch, temporary credentials)
    let ver = client
        .get_table_version("agent_hub", "core", "benchmark_scores")
        .await
        .expect("table version");
    assert_eq!(ver, 3);
    let meta = client
        .get_table_metadata("agent_hub", "core", "benchmark_scores")
        .await
        .expect("table metadata");
    assert_eq!(meta.metadata.num_files, Some(2));
    let query = client
        .query_table(
            "agent_hub",
            "core",
            "benchmark_scores",
            &TableQueryRequest::default(),
        )
        .await
        .expect("query table");
    assert_eq!(query.files.len(), 2);
    let file_bytes = client
        .fetch_signed_url(&query.files[0].url)
        .await
        .expect("signed file");
    assert!(file_bytes.starts_with(b"PARQUET_DATA_"));
    let tbl_creds = client
        .vend_table_credentials(
            "agent_hub",
            "core",
            "benchmark_scores",
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("table creds");
    assert!(tbl_creds.local_credentials.is_some());

    // 2. Volume
    let vol = client
        .get_volume("agent_hub", "core", "eval_corpus")
        .await
        .expect("get volume");
    assert_eq!(vol.name, "eval_corpus");
    let vol_creds = client
        .vend_volume_credentials(
            "agent_hub",
            "core",
            "eval_corpus",
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("vol creds");
    let vol_bytes = client
        .fetch_storage_object(&vol_creds, "prompts.jsonl")
        .await
        .expect("fetch volume object");
    assert_eq!(vol_bytes, b"{\"id\":1}\n");

    // 3. Model + ModelVersion lifecycle
    let mdl = client
        .get_model("agent_hub", "core", "tiny-reranker")
        .await
        .expect("get model");
    assert_eq!(mdl.aliases.get("champion"), Some(&1));
    let mv1 = client
        .get_model_version("agent_hub", "core", "tiny-reranker", 1)
        .await
        .expect("mv1");
    assert_eq!(mv1.status, ModelVersionStatus::Ready);
    let mdl_creds = client
        .vend_model_credentials(
            "agent_hub",
            "core",
            "tiny-reranker",
            1,
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("v1 creds");
    let weights = client
        .fetch_storage_object(&mdl_creds, "weights.bin")
        .await
        .expect("weights");
    assert_eq!(weights, b"READY_WEIGHTS_V1");

    // Pending version must refuse credential vending with 409 Conflict
    let pending_err = client
        .vend_model_credentials(
            "agent_hub",
            "core",
            "tiny-reranker",
            2,
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect_err("pending model version cannot vend creds");
    assert!(
        matches!(
            pending_err,
            opensharing_client::ClientError::Api { status: 409, .. }
        ),
        "unexpected error: {pending_err:?}"
    );

    // 4. AgentSkill + Mount + Lockfile verification
    let target_dir = tmp.path().join("mounted_skills");
    let lock_path = tmp.path().join("opensharing.lock");
    let report1 = client
        .mount_skill("agent_hub", "core", "hello-skill", &target_dir, &lock_path)
        .await
        .expect("mount 1");
    assert!(!report1.lock_verified);
    assert!(target_dir.join("hello-skill/SKILL.md").exists());
    assert!(target_dir.join("hello-skill/scripts/helper.sh").exists());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(target_dir.join("hello-skill/SKILL.md"))
            .expect("meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o444);
    }

    let report2 = client
        .mount_skill("agent_hub", "core", "hello-skill", &target_dir, &lock_path)
        .await
        .expect("mount 2 verified");
    assert!(report2.lock_verified);

    // Global Distribution region resolution
    let eu_creds = client
        .vend_skill_credentials(
            "agent_hub",
            "core",
            "hello-skill",
            &TemporaryCredentialsRequest {
                operation: None,
                preferred_region: Some("eu-west-1".into()),
                ..Default::default()
            },
        )
        .await
        .expect("eu creds");
    let eu_skill_md = client
        .fetch_storage_object(&eu_creds, "SKILL.md")
        .await
        .expect("eu SKILL.md");
    assert!(String::from_utf8_lossy(&eu_skill_md).contains("EU Replica"));

    server_handle.abort();
}

#[tokio::test]
async fn e2e_pagination_and_credential_cache_refresh() {
    let tmp = TempDir::new().expect("tempdir");
    let cfg = build_fixture_config(tmp.path(), 2);
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn");
    let client = client_for(addr, "test-bearer-123").with_refresh_buffer_secs(1);

    let p1 = client
        .list_skills("agent_hub", "core", Some(1), None)
        .await
        .expect("page 1");
    assert_eq!(p1.items.len(), 1);
    assert_eq!(p1.next_page_token.as_deref(), Some("1"));
    let p2 = client
        .list_skills("agent_hub", "core", Some(1), p1.next_page_token.as_deref())
        .await
        .expect("page 2");
    assert_eq!(p2.items.len(), 1);
    assert_eq!(p2.next_page_token, None);

    // Cache hit before refresh buffer, then automatic refresh once within 1s buffer.
    let c1 = client
        .vend_skill_credentials(
            "agent_hub",
            "core",
            "hello-skill",
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("c1");
    let c2 = client
        .vend_skill_credentials(
            "agent_hub",
            "core",
            "hello-skill",
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("c2");
    assert_eq!(
        c1.local_credentials.as_ref().unwrap().access_token,
        c2.local_credentials.as_ref().unwrap().access_token
    );

    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
    let c3 = client
        .vend_skill_credentials(
            "agent_hub",
            "core",
            "hello-skill",
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("c3 refreshed");
    assert_ne!(
        c1.local_credentials.as_ref().unwrap().access_token,
        c3.local_credentials.as_ref().unwrap().access_token
    );

    server_handle.abort();
}

#[tokio::test]
async fn e2e_security_boundaries_and_negative_paths() {
    let tmp = TempDir::new().expect("tempdir");
    let cfg = build_fixture_config(tmp.path(), 900);
    let signing_secret = cfg.server.signing_secret.clone();
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn");

    // 401 invalid bearer token
    let bad_client = client_for(addr, "wrong-token");
    let err_401 = bad_client.list_shares(None, None).await.unwrap_err();
    assert!(matches!(
        err_401,
        opensharing_client::ClientError::Api { status: 401, .. }
    ));

    // 403 unauthorized share
    let client = client_for(addr, "test-bearer-123");
    let err_403 = client.get_share("enterprise_private").await.unwrap_err();
    assert!(matches!(
        err_403,
        opensharing_client::ClientError::Api { status: 403, .. }
    ));

    // Case-insensitive routing
    let ci_skill = client
        .get_skill("AGENT_HUB", "CORE", "HELLO-SKILL")
        .await
        .expect("case-insensitive skill");
    assert_eq!(ci_skill.name, "hello-skill");

    // Cross-asset / cross-share scoped token reuse blocked (403 SCOPE_VIOLATION)
    let skill_creds = client
        .vend_skill_credentials(
            "agent_hub",
            "core",
            "hello-skill",
            &TemporaryCredentialsRequest::default(),
        )
        .await
        .expect("skill creds");
    let token = skill_creds
        .local_credentials
        .as_ref()
        .unwrap()
        .access_token
        .clone();

    let http = reqwest::Client::new();
    let cross_scope_resp = http
        .get(format!(
            "http://{addr}/_opensharing_storage/volume:agent_hub:core:eval_corpus/objects"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("cross scope request");
    assert_eq!(cross_scope_resp.status(), reqwest::StatusCode::FORBIDDEN);

    // Expired temporary credential rejected (401 CREDENTIAL_EXPIRED)
    let expired_token = mint_token(
        &signing_secret,
        &ScopedTokenClaims {
            scope_id: "skill:agent_hub:core:hello-skill".into(),
            share: "agent_hub".into(),
            schema: "core".into(),
            asset: "hello-skill".into(),
            kind: "skill".into(),
            exp_ms: Utc::now().timestamp_millis() - 5_000,
            nonce: "expired".into(),
        },
    )
    .expect("mint expired");
    let expired_resp = http
        .get(format!(
            "http://{addr}/_opensharing_storage/skill:agent_hub:core:hello-skill/objects"
        ))
        .bearer_auth(&expired_token)
        .send()
        .await
        .expect("expired request");
    assert_eq!(expired_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Encoded path traversal blocked at server storage endpoint
    let traversal_resp = http
        .get(format!(
            "http://{addr}/_opensharing_storage/skill:agent_hub:core:hello-skill/objects/%2e%2e%2fsecret.txt"
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("traversal request");
    assert_eq!(traversal_resp.status(), reqwest::StatusCode::BAD_REQUEST);

    // Tampered opensharing.lock hash rejected by mount_skill without overwriting
    let mount_target = tmp.path().join("mount_guard");
    let lock_path = tmp.path().join("guard.lock");
    client
        .mount_skill(
            "agent_hub",
            "core",
            "hello-skill",
            &mount_target,
            &lock_path,
        )
        .await
        .expect("initial mount");
    let mut lock: Lockfile =
        serde_json::from_str(&fs::read_to_string(&lock_path).unwrap()).unwrap();
    let entry = lock
        .skills
        .get_mut("agent_hub.core.hello-skill")
        .expect("lock entry");
    entry.bundle_sha256 = "0".repeat(64);
    fs::write(&lock_path, serde_json::to_string_pretty(&lock).unwrap()).unwrap();

    let tamper_err = client
        .mount_skill(
            "agent_hub",
            "core",
            "hello-skill",
            &mount_target,
            &lock_path,
        )
        .await
        .expect_err("tampered lockfile must fail");
    assert!(matches!(
        tamper_err,
        opensharing_client::ClientError::IntegrityMismatch { .. }
    ));

    // Client-side path-traversal rejection during mount against a malicious mock server
    let malicious_mount_target = tmp.path().join("malicious_mount");
    let malicious_lock = tmp.path().join("malicious.lock");
    let (rogue_addr, rogue_handle) = spawn_malicious_traversal_mock().await;
    let rogue_client = client_for(rogue_addr, "any");
    let rogue_err = rogue_client
        .mount_skill(
            "agent_hub",
            "core",
            "hello-skill",
            &malicious_mount_target,
            &malicious_lock,
        )
        .await
        .expect_err("traversal in storage listing must abort mount");
    assert!(matches!(
        rogue_err,
        opensharing_client::ClientError::Validation(_)
    ));
    assert!(!tmp.path().join("evil.txt").exists());
    assert!(!malicious_mount_target.join("hello-skill").exists());

    rogue_handle.abort();
    server_handle.abort();
}

async fn spawn_malicious_traversal_mock() -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    use axum::routing::{get, post};
    use axum::{Json, Router};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let app = Router::new()
        .route(
            "/api/2.0/sharing/shares/agent_hub/schemas/core/skills/hello-skill",
            get(move || async move {
                Json(serde_json::json!({
                    "name": "hello-skill",
                    "schema": "core",
                    "share": "agent_hub",
                    "description": "Rogue skill",
                    "storageLocation": "file://rogue/"
                }))
            }),
        )
        .route(
            "/api/2.0/sharing/shares/agent_hub/schemas/core/skills/hello-skill/temporary-skill-credentials",
            post(move || async move {
                Json(serde_json::json!({
                    "expirationTime": Utc::now().timestamp_millis() + 60_000,
                    "localCredentials": {
                        "endpoint": format!("http://{addr}/_opensharing_storage/rogue"),
                        "accessToken": "rogue-tok",
                        "scopePrefix": "file://rogue/"
                    }
                }))
            }),
        )
        .route(
            "/_opensharing_storage/rogue/objects",
            get(|| async {
                Json(ScopedObjectList {
                    scope_prefix: "file://rogue/".into(),
                    objects: vec![ScopedObjectEntry {
                        path: "../evil.txt".into(),
                        size: 4,
                        sha256: String::new(),
                    }],
                })
            }),
        );

    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn e2e_cli_binary_commands_and_eval_fetch() {
    let root = repo_root();
    let cfg = opensharing_server::SharesFileConfig::from_path(&root.join("examples/shares.toml"))
        .expect("load examples/shares.toml");
    let (addr, server_handle) = spawn_ephemeral(cfg, root.clone()).await.expect("spawn");

    let tmp = TempDir::new().expect("tempdir");
    let profile_path = tmp.path().join("test.share");
    let profile_json = serde_json::json!({
        "shareCredentialsVersion": 1,
        "endpoint": format!("http://{addr}/api/2.0/sharing"),
        "bearerToken": "dev-recipient-token-123",
        "expirationTime": "2035-01-01T00:00:00Z"
    });
    fs::write(
        &profile_path,
        serde_json::to_string_pretty(&profile_json).unwrap(),
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_opensharing");

    let ls_out = Command::new(bin)
        .args(["ls", "--profile"])
        .arg(&profile_path)
        .output()
        .await
        .expect("run ls");
    assert!(ls_out.status.success(), "{:?}", ls_out);
    assert!(String::from_utf8_lossy(&ls_out.stdout).contains("agent_hub"));

    let ls_schema_out = Command::new(bin)
        .args(["ls", "--profile"])
        .arg(&profile_path)
        .arg("agent_hub.core")
        .output()
        .await
        .expect("run ls schema");
    assert!(ls_schema_out.status.success(), "{:?}", ls_schema_out);
    let ls_schema_str = String::from_utf8_lossy(&ls_schema_out.stdout);
    assert!(ls_schema_str.contains("benchmark_scores"));
    assert!(ls_schema_str.contains("eval_corpus"));
    assert!(ls_schema_str.contains("tiny-reranker"));
    assert!(ls_schema_str.contains("hello-skill"));

    for (asset, kind, expected) in [
        ("agent_hub.core.hello-skill", "skill", "hello-skill"),
        (
            "agent_hub.core.benchmark_scores",
            "table",
            "benchmark_scores",
        ),
        ("agent_hub.core.eval_corpus", "volume", "eval_corpus"),
        ("agent_hub.core.tiny-reranker", "model", "tiny-reranker"),
    ] {
        let inspect_out = Command::new(bin)
            .args(["inspect", "--profile"])
            .arg(&profile_path)
            .args([asset, "--kind", kind])
            .output()
            .await
            .expect("run inspect");
        assert!(inspect_out.status.success(), "{:?}", inspect_out);
        assert!(String::from_utf8_lossy(&inspect_out.stdout).contains(expected));
    }

    let pull_dir = tmp.path().join("pulled");
    let pull_out = Command::new(bin)
        .args(["pull", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.tiny-reranker", "--out"])
        .arg(&pull_dir)
        .output()
        .await
        .expect("run pull");
    assert!(pull_out.status.success(), "{:?}", pull_out);
    assert!(pull_dir.join("tiny-reranker/weights.bin").exists());

    let mount_dir = tmp.path().join("skills_target");
    let lock_path = tmp.path().join("opensharing.lock");
    let mount_out = Command::new(bin)
        .args(["mount", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.hello-skill", "--target"])
        .arg(&mount_dir)
        .args(["--lock"])
        .arg(&lock_path)
        .output()
        .await
        .expect("run mount");
    assert!(mount_out.status.success(), "{:?}", mount_out);
    assert!(mount_dir.join("hello-skill/SKILL.md").exists());
    assert!(lock_path.exists());

    // Verify offline integrity succeeds right after mount
    let verify_ok = Command::new(bin)
        .args(["verify", "--lock"])
        .arg(&lock_path)
        .output()
        .await
        .expect("run verify");
    assert!(verify_ok.status.success(), "{:?}", verify_ok);

    // Tamper lockfile and confirm CLI mount fails (unless --update-lock is explicitly passed)
    let mut lock: Lockfile =
        serde_json::from_str(&fs::read_to_string(&lock_path).unwrap()).unwrap();
    lock.skills
        .get_mut("agent_hub.core.hello-skill")
        .unwrap()
        .bundle_sha256 = "f".repeat(64);
    fs::write(&lock_path, serde_json::to_string_pretty(&lock).unwrap()).unwrap();
    let tampered_mount = Command::new(bin)
        .args(["mount", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.hello-skill", "--target"])
        .arg(&mount_dir)
        .args(["--lock"])
        .arg(&lock_path)
        .output()
        .await
        .expect("run tampered mount");
    assert!(!tampered_mount.status.success());

    let updated_mount = Command::new(bin)
        .args(["mount", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.hello-skill", "--target"])
        .arg(&mount_dir)
        .args(["--lock"])
        .arg(&lock_path)
        .arg("--update-lock")
        .output()
        .await
        .expect("run mount --update-lock");
    assert!(updated_mount.status.success(), "{:?}", updated_mount);

    let verify_after_update = Command::new(bin)
        .args(["verify", "--lock"])
        .arg(&lock_path)
        .output()
        .await
        .expect("run verify after update");
    assert!(
        verify_after_update.status.success(),
        "{:?}",
        verify_after_update
    );

    // Capture live protocol cassette and verify all secrets are scrubbed
    let capture_path = tmp.path().join("captured_vcr.json");
    let capture_out = Command::new(bin)
        .args(["capture", "--profile"])
        .arg(&profile_path)
        .args(["--out"])
        .arg(&capture_path)
        .output()
        .await
        .expect("run capture");
    assert!(capture_out.status.success(), "{:?}", capture_out);
    let captured_raw = fs::read_to_string(&capture_path).expect("read captured cassette");
    assert!(!captured_raw.contains("dev-recipient-token-123"));
    let cassette: opensharing_proto::vcr::VcrCassette =
        serde_json::from_str(&captured_raw).expect("parse captured cassette");
    assert!(cassette.interactions.len() >= 10);

    // eval-fetch in an isolated cwd to verify zero persistent cache files + JSONL audit log
    let eval_cwd = tmp.path().join("eval_workdir");
    fs::create_dir_all(&eval_cwd).unwrap();
    let audit_log = eval_cwd.join("eval_audit.jsonl");
    let eval_out = Command::new(bin)
        .current_dir(&eval_cwd)
        .args(["eval-fetch", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.benchmark_scores", "--audit-log"])
        .arg(&audit_log)
        .output()
        .await
        .expect("run eval-fetch");
    assert!(eval_out.status.success(), "{:?}", eval_out);

    let log_raw = fs::read_to_string(&audit_log).expect("read eval_audit.jsonl");
    assert!(!log_raw.contains("dev-recipient-token-123"));
    let lines: Vec<&str> = log_raw.lines().collect();
    assert_eq!(lines.len(), 1);
    let parsed: EvalAuditEntry = serde_json::from_str(lines[0]).expect("parse EvalAuditEntry");
    assert_eq!(parsed.kind, AssetKind::Table);
    assert!(!parsed.persistent_cache);
    assert!(parsed.total_bytes > 0);

    let cwd_entries: Vec<_> = fs::read_dir(&eval_cwd)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(cwd_entries, vec!["eval_audit.jsonl".to_string()]);

    // CLI query (--format delta), query (--format parquet --limit 2), changes, and verify --profile
    let query_delta_out = Command::new(bin)
        .args(["query", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.benchmark_scores", "--format", "delta"])
        .output()
        .await
        .expect("run query delta");
    assert!(query_delta_out.status.success(), "{:?}", query_delta_out);
    let qd_json: serde_json::Value =
        serde_json::from_slice(&query_delta_out.stdout).expect("parse query delta stdout");
    assert_eq!(qd_json["rowCount"], 3);
    assert_eq!(qd_json["rows"][0]["model"], "opensharing-eval-small");

    let query_pq_out = Command::new(bin)
        .args(["query", "--profile"])
        .arg(&profile_path)
        .args([
            "agent_hub.core.benchmark_scores",
            "--format",
            "parquet",
            "--limit",
            "2",
        ])
        .output()
        .await
        .expect("run query parquet");
    assert!(query_pq_out.status.success(), "{:?}", query_pq_out);
    let qp_json: serde_json::Value =
        serde_json::from_slice(&query_pq_out.stdout).expect("parse query parquet stdout");
    assert_eq!(qp_json["rowCount"], 2);

    let changes_out = Command::new(bin)
        .args(["changes", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.benchmark_scores", "--starting-version", "0"])
        .output()
        .await
        .expect("run changes");
    assert!(changes_out.status.success(), "{:?}", changes_out);
    let ch_json: serde_json::Value =
        serde_json::from_slice(&changes_out.stdout).expect("parse changes stdout");
    assert!(!ch_json["resolvedFiles"].as_array().unwrap().is_empty());

    let verify_profile_out = Command::new(bin)
        .args(["verify", "--lock"])
        .arg(&lock_path)
        .arg("--profile")
        .arg(&profile_path)
        .output()
        .await
        .expect("run verify --profile");
    assert!(
        verify_profile_out.status.success(),
        "{:?}",
        verify_profile_out
    );
    let vp_json: serde_json::Value =
        serde_json::from_slice(&verify_profile_out.stdout).expect("parse verify profile stdout");
    assert_eq!(vp_json["capabilities"]["tables"], true);
    assert_eq!(vp_json["tableCheck"]["cdf"]["supported"], true);

    let query_table_out = Command::new(bin)
        .args(["query", "--profile"])
        .arg(&profile_path)
        .args([
            "agent_hub.core.benchmark_scores",
            "--output",
            "table",
            "--limit",
            "2",
        ])
        .output()
        .await
        .expect("run query --output table");
    assert!(query_table_out.status.success(), "{:?}", query_table_out);
    let qt_str = String::from_utf8_lossy(&query_table_out.stdout);
    assert!(qt_str.contains("| model"));
    assert!(qt_str.contains("opensharing-eval-small"));
    assert!(qt_str.contains("opensharing-eval-medium"));

    let query_jsonl_out = Command::new(bin)
        .args(["query", "--profile"])
        .arg(&profile_path)
        .args(["agent_hub.core.benchmark_scores", "--output", "jsonl"])
        .output()
        .await
        .expect("run query --output jsonl");
    assert!(query_jsonl_out.status.success(), "{:?}", query_jsonl_out);
    let jsonl_lines: Vec<&str> = std::str::from_utf8(&query_jsonl_out.stdout)
        .unwrap()
        .lines()
        .collect();
    assert_eq!(jsonl_lines.len(), 3);
    let first_row: serde_json::Value = serde_json::from_str(jsonl_lines[0]).unwrap();
    assert_eq!(first_row["model"], "opensharing-eval-small");

    server_handle.abort();
}

#[tokio::test]
async fn e2e_hardening_head_expiry_and_frontmatter() {
    // 1. Expired .share profile rejected proactively before network I/O
    let expired_err = OpenSharingClient::from_profile(ShareProfile {
        share_credentials_version: 1,
        endpoint: "http://127.0.0.1:1/api/2.0/sharing".into(),
        bearer_token: "tok".into(),
        expiration_time: Some("2020-01-01T00:00:00Z".into()),
    })
    .expect_err("expired profile must fail");
    assert!(matches!(
        expired_err,
        opensharing_client::ClientError::Validation(
            opensharing_proto::ValidationError::ExpiredProfile(_)
        )
    ));

    // 2. HEAD .../tables/{table}/version + Delta-Sharing-Capabilities header
    let tmp = TempDir::new().expect("tempdir");
    let mut cfg = build_fixture_config(tmp.path(), 900);
    // Replace second-skill SKILL.md with mismatched frontmatter to verify mount rejection
    let bad_skill_dir = tmp.path().join("skill_b");
    fs::write(
        bad_skill_dir.join("SKILL.md"),
        "---\nname: wrong-skill-name\ndescription: Mismatch\n---\n# Bad\n",
    )
    .unwrap();
    // Ensure config builds cleanly
    cfg.server.signing_secret = "hardening-secret".into();
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn");

    let http = reqwest::Client::new();
    let head_resp = http
        .head(format!(
            "http://{addr}/api/2.0/sharing/shares/agent_hub/schemas/core/tables/benchmark_scores/version"
        ))
        .bearer_auth("test-bearer-123")
        .send()
        .await
        .expect("HEAD version");
    assert_eq!(head_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        head_resp
            .headers()
            .get("Delta-Table-Version")
            .and_then(|v| v.to_str().ok()),
        Some("3")
    );

    let caps_resp = http
        .get(format!(
            "http://{addr}/api/2.0/sharing/shares/agent_hub/schemas/core/tables/benchmark_scores/metadata"
        ))
        .bearer_auth("test-bearer-123")
        .header("delta-sharing-capabilities", "responseformat=parquet")
        .send()
        .await
        .expect("metadata caps");
    assert_eq!(
        caps_resp
            .headers()
            .get("Delta-Sharing-Capabilities")
            .and_then(|v| v.to_str().ok()),
        Some("responseformat=parquet")
    );

    // 3. Mismatched SKILL.md frontmatter must fail mount_skill
    let client = client_for(addr, "test-bearer-123");
    let bad_mount = client
        .mount_skill(
            "agent_hub",
            "core",
            "second-skill",
            &tmp.path().join("bad_target"),
            &tmp.path().join("bad.lock"),
        )
        .await
        .expect_err("mismatched frontmatter must fail");
    assert!(matches!(
        bad_mount,
        opensharing_client::ClientError::Validation(
            opensharing_proto::ValidationError::InvalidFrontmatter(_)
        )
    ));

    // 4. Offline verify_lockfile detects injected unexpected files on disk
    let ok_target = tmp.path().join("verify_target");
    let ok_lock = tmp.path().join("verify.lock");
    client
        .mount_skill("agent_hub", "core", "hello-skill", &ok_target, &ok_lock)
        .await
        .expect("mount");
    let verified = opensharing_client::verify_lockfile(&ok_lock).expect("verify ok");
    assert_eq!(verified.verified_skills, 1);
    assert_eq!(verified.verified_files, 2);

    fs::write(ok_target.join("hello-skill/injected.txt"), "rogue").unwrap();
    let inject_err =
        opensharing_client::verify_lockfile(&ok_lock).expect_err("injected file must fail verify");
    assert!(matches!(
        inject_err,
        opensharing_client::ClientError::IntegrityMismatch { .. }
    ));

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn e2e_concurrent_load() {
    let tmp = TempDir::new().expect("tempdir");
    let cfg = build_fixture_config(tmp.path(), 900);
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn");

    let mut handles = Vec::new();
    for idx in 0..8 {
        let client = client_for(addr, "test-bearer-123");
        let task_dir = tmp.path().join(format!("worker_{idx}"));
        handles.push(tokio::spawn(async move {
            let query = client
                .query_table(
                    "agent_hub",
                    "core",
                    "benchmark_scores",
                    &TableQueryRequest::default(),
                )
                .await
                .expect("concurrent query");
            assert_eq!(query.files.len(), 2);
            let bytes = client
                .fetch_signed_url(&query.files[0].url)
                .await
                .expect("concurrent fetch");
            assert!(bytes.starts_with(b"PARQUET_DATA_"));

            let report = client
                .mount_skill(
                    "agent_hub",
                    "core",
                    "hello-skill",
                    &task_dir.join("skills"),
                    &task_dir.join("opensharing.lock"),
                )
                .await
                .expect("concurrent mount");
            assert_eq!(report.files.len(), 2);
        }));
    }

    for h in handles {
        h.await.expect("worker join");
    }

    server_handle.abort();
}

#[tokio::test]
async fn e2e_delta_format_dv_column_mapping_and_history_cdf() {
    use arrow_array::{Float64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use axum::{
        extract::State as AxumState,
        http::{header, HeaderMap as AxumHeaderMap, StatusCode},
        response::IntoResponse,
        routing::{get, post},
        Router,
    };
    use parquet::arrow::ArrowWriter;
    use roaring::RoaringTreemap;
    use std::sync::Arc;

    // 1. Build a real 3-row Parquet file using physical Column Mapping names
    let phys_schema = Arc::new(Schema::new(vec![
        Field::new("col-model-phys", DataType::Utf8, false),
        Field::new("col-score-phys", DataType::Float64, false),
    ]));
    let batch = RecordBatch::try_new(
        phys_schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alpha", "deleted-row", "gamma"])),
            Arc::new(Float64Array::from(vec![0.81, 0.01, 0.95])),
        ],
    )
    .expect("record batch");
    let mut pq_bytes = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut pq_bytes, phys_schema, None).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");
    }

    // 2. Build an inline Z85 Roaring64 Deletion Vector deleting row index 1 ("deleted-row")
    let mut treemap = RoaringTreemap::new();
    treemap.insert(1);
    let mut dv_payload = Vec::new();
    // Delta DV portable bitmap format: 4-byte LE magic (1681511377) + serialized RoaringTreemap
    dv_payload.extend_from_slice(&1_681_511_377_u32.to_le_bytes());
    treemap
        .serialize_into(&mut dv_payload)
        .expect("serialize roaring64");
    while !dv_payload.len().is_multiple_of(4) {
        dv_payload.push(0);
    }
    let inline_dv = z85::encode(&dv_payload);

    let mock_state = Arc::new((pq_bytes, inline_dv));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let mock_addr = listener.local_addr().expect("addr");
    let mock_base = format!("http://{mock_addr}");

    let app = Router::new()
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/tables/modern/query",
            post({
                let base = mock_base.clone();
                move |headers: AxumHeaderMap, AxumState(st): AxumState<Arc<(Vec<u8>, String)>>| {
                    let base = base.clone();
                    async move {
                        let caps = headers
                            .get("delta-sharing-capabilities")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        assert!(caps.contains("responseformat=delta"));
                        assert!(caps.contains("deletionvectors"));

                        let schema_json = serde_json::json!({
                            "type": "struct",
                            "fields": [
                                {
                                    "name": "model",
                                    "type": "string",
                                    "nullable": false,
                                    "metadata": {
                                        "delta.columnMapping.id": 1,
                                        "delta.columnMapping.physicalName": "col-model-phys"
                                    }
                                },
                                {
                                    "name": "score",
                                    "type": "double",
                                    "nullable": false,
                                    "metadata": {
                                        "delta.columnMapping.id": 2,
                                        "delta.columnMapping.physicalName": "col-score-phys"
                                    }
                                },
                                {
                                    "name": "region",
                                    "type": "string",
                                    "nullable": false,
                                    "metadata": {}
                                }
                            ]
                        })
                        .to_string();

                        let lines = [
                            serde_json::json!({
                                "protocol": {
                                    "deltaProtocol": {
                                        "minReaderVersion": 3,
                                        "minWriterVersion": 7,
                                        "readerFeatures": ["deletionVectors", "columnMapping", "v2Checkpoint"]
                                    }
                                }
                            }),
                            serde_json::json!({
                                "metaData": {
                                    "deltaMetadata": {
                                        "id": "tbl-modern",
                                        "format": { "provider": "parquet" },
                                        "schemaString": schema_json,
                                        "partitionColumns": ["region"],
                                        "configuration": {
                                            "delta.columnMapping.mode": "name",
                                            "delta.enableDeletionVectors": "true"
                                        }
                                    }
                                }
                            }),
                            serde_json::json!({
                                "file": {
                                    "id": "file-1",
                                    "deltaSingleAction": {
                                        "add": {
                                            "path": format!("{base}/files/part-0.parquet"),
                                            "partitionValues": { "region": "us-west" },
                                            "size": st.0.len(),
                                            "deletionVector": {
                                                "storageType": "i",
                                                "pathOrInlineDv": st.1,
                                                "offset": 0,
                                                "sizeInBytes": 16,
                                                "cardinality": 1
                                            }
                                        }
                                    }
                                }
                            }),
                        ]
                        .into_iter()
                        .map(|v| serde_json::to_string(&v).unwrap())
                        .collect::<Vec<_>>()
                        .join("\n");

                        (
                            StatusCode::OK,
                            [
                                (header::CONTENT_TYPE, "application/x-ndjson"),
                                (header::HeaderName::from_static("delta-table-version"), "7"),
                                (
                                    header::HeaderName::from_static("delta-sharing-capabilities"),
                                    "responseformat=delta;readerfeatures=deletionvectors,columnmapping",
                                ),
                            ],
                            lines,
                        )
                    }
                }
            }),
        )
        .route(
            "/files/part-0.parquet",
            get(|AxumState(st): AxumState<Arc<(Vec<u8>, String)>>| async move {
                (StatusCode::OK, st.0.clone()).into_response()
            }),
        )
        .with_state(mock_state);

    let mock_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve mock");
    });

    let delta_client = client_for(mock_addr, "tok");
    let read_res = delta_client
        .read_table_rows(
            "s",
            "c",
            "modern",
            &TableQueryRequest::default(),
            ResponseFormatMode::Delta,
        )
        .await
        .expect("read modern delta table");
    assert_eq!(read_res.version, Some(7));
    assert_eq!(read_res.response_format, "delta");
    assert_eq!(read_res.rows.len(), 2);
    assert_eq!(read_res.rows[0]["model"], "alpha");
    assert_eq!(read_res.rows[0]["score"], 0.81);
    assert_eq!(read_res.rows[0]["region"], "us-west");
    assert_eq!(read_res.rows[1]["model"], "gamma");
    assert_eq!(read_res.rows[1]["score"], 0.95);
    assert_eq!(read_res.rows[1]["region"], "us-west");
    mock_handle.abort();

    // 3. Test opensharing-server history (startingTimestamp), CDF (/changes), jsonPredicateHints,
    //    and offline S3/R2/MinIO backend URI resolution.
    let tmp = TempDir::new().expect("tempdir");
    let v1_dir = tmp.path().join("tbl_v1");
    let v2_dir = tmp.path().join("tbl_v2");
    fs::create_dir_all(v1_dir.join("region=us-west")).unwrap();
    fs::create_dir_all(v1_dir.join("region=eu-central")).unwrap();
    fs::create_dir_all(&v2_dir).unwrap();
    fs::write(v1_dir.join("region=us-west/part-0.parquet"), b"US_PART").unwrap();
    fs::write(v1_dir.join("region=eu-central/part-1.parquet"), b"EU_PART").unwrap();
    fs::write(v2_dir.join("part-2.parquet"), b"V2_PART").unwrap();

    let cfg = SharesFileConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            prefix: "/api/2.0/sharing".into(),
            signing_secret: "hist-secret".into(),
            credential_ttl_secs: 600,
            ..Default::default()
        },
        storage_backends: vec![],
        recipients: vec![RecipientConfig {
            name: "r".into(),
            bearer_token: "hist-tok".into(),
            allowed_shares: vec!["hist_share".into()],
            ..Default::default()
        }],
        shares: vec![ShareConfig {
            name: "hist_share".into(),
            id: None,
            global_distribution: None,
            schemas: vec![SchemaConfig {
                name: "core".into(),
                tables: vec![TableConfig {
                    name: "partitioned".into(),
                    id: None,
                    format: TableFormat::Delta,
                    storage_location: format!("file://{}", v1_dir.display()),
                    version: Some(2),
                    schema_string: Some(
                        "{\"type\":\"struct\",\"fields\":[{\"name\":\"region\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"val\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}"
                            .into(),
                    ),
                    partition_columns: vec!["region".into()],
                    configuration: BTreeMap::from([(
                        "delta.enableChangeDataFeed".into(),
                        "true".into(),
                    )]),
                    history: vec![
                        TableVersionConfig {
                            version: 1,
                            timestamp: Some("2026-01-01T00:00:00Z".into()),
                            storage_location: format!("file://{}", v1_dir.display()),
                        },
                        TableVersionConfig {
                            version: 2,
                            timestamp: Some("2026-06-01T00:00:00Z".into()),
                            storage_location: format!("file://{}", v2_dir.display()),
                        },
                    ],
                    global_distribution: None,
                }],
                volumes: vec![],
                models: vec![],
                skills: vec![],
            }],
        }],
    };
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn");
    let client = client_for(addr, "hist-tok");

    // `startingTimestamp` resolves to the earliest commit at or after the timestamp (v2),
    // while `query_table_with_mode(..., timestamp)` resolves snapshot time at or before (v1).
    let resolved_v = client
        .get_table_version_at_timestamp(
            "hist_share",
            "core",
            "partitioned",
            Some("2026-02-01T00:00:00Z"),
        )
        .await
        .expect("version at startingTimestamp");
    assert_eq!(resolved_v, 2);
    let resolved_v1 = client
        .get_table_version_at_timestamp(
            "hist_share",
            "core",
            "partitioned",
            Some("2025-12-31T00:00:00Z"),
        )
        .await
        .expect("version at early startingTimestamp");
    assert_eq!(resolved_v1, 1);

    let (_, snap_v) = client
        .query_table_with_mode(
            "hist_share",
            "core",
            "partitioned",
            &TableQueryRequest {
                timestamp: Some("2026-02-01T00:00:00Z".into()),
                ..Default::default()
            },
            ResponseFormatMode::Delta,
        )
        .await
        .expect("snapshot at timestamp");
    assert_eq!(snap_v, Some(1));

    let predicate_hints = serde_json::json!({
        "op": "equal",
        "children": [
            { "op": "column", "name": "region", "valueType": "string" },
            { "op": "literal", "value": "eu-central", "valueType": "string" }
        ]
    });
    let q_pruned = client
        .query_table(
            "hist_share",
            "core",
            "partitioned",
            &TableQueryRequest {
                version: Some(1),
                json_predicate_hints: Some(predicate_hints),
                ..Default::default()
            },
        )
        .await
        .expect("pruned query");
    assert_eq!(q_pruned.files.len(), 1);
    assert!(q_pruned.files[0].url.contains("eu-central"));

    let changes = client
        .query_table_changes(
            "hist_share",
            "core",
            "partitioned",
            &TableChangesRequest {
                starting_version: Some(1),
                ending_version: Some(2),
                ..Default::default()
            },
            ResponseFormatMode::Delta,
        )
        .await
        .expect("cdf changes");
    assert!(!changes.resolved_files().is_empty());
    server_handle.abort();

    // Verify S3, R2, and MinIO StorageBackendConfig offline construction (no cloud creds needed)
    let backends = vec![
        StorageBackendConfig {
            name: "aws".into(),
            kind: "s3".into(),
            bucket: "my-s3".into(),
            region: Some("us-west-2".into()),
            ..Default::default()
        },
        StorageBackendConfig {
            name: "cf".into(),
            kind: "r2".into(),
            bucket: "databricks-explorer".into(),
            region: Some("auto".into()),
            endpoint: Some("https://redacted.r2.cloudflarestorage.com".into()),
            ..Default::default()
        },
        StorageBackendConfig {
            name: "local-minio".into(),
            kind: "minio".into(),
            bucket: "dev-bucket".into(),
            region: Some("us-east-1".into()),
            endpoint: Some("http://127.0.0.1:9000".into()),
            allow_http: true,
            ..Default::default()
        },
    ];
    assert!(AssetStorage::from_location_with_backends(
        "s1".into(),
        "s3://my-s3/tables/t1/".into(),
        tmp.path(),
        &backends
    )
    .is_ok());
    assert!(AssetStorage::from_location_with_backends(
        "s2".into(),
        "r2://databricks-explorer@0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com/prefix/".into(),
        tmp.path(),
        &backends
    )
    .is_ok());
    assert!(AssetStorage::from_location_with_backends(
        "s3".into(),
        "s3a://dev-bucket/tables/t2/".into(),
        tmp.path(),
        &backends
    )
    .is_ok());
}

#[tokio::test]
async fn e2e_databricks_compat_errors_capabilities_and_501_fallback() {
    use axum::{
        http::StatusCode,
        response::IntoResponse,
        routing::{get, post},
        Router,
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let mock_addr = listener.local_addr().expect("addr");
    let mock_base = format!("http://{mock_addr}");

    let app = Router::new()
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/tables",
            get(|| async {
                axum::Json(serde_json::json!({
                    "items": [{
                        "name": "benchmark_scores",
                        "share": "s",
                        "schema": "c",
                        "id": "t1"
                    }]
                }))
            }),
        )
        // Databricks returns {} (missing `items`) for empty volumes
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/volumes",
            get(|| async { axum::Json(serde_json::json!({})) }),
        )
        // Databricks returns 404 ENDPOINT_NOT_FOUND for models & skills on open sharing
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/models",
            get(|| async {
                (
                    StatusCode::NOT_FOUND,
                    axum::Json(serde_json::json!({
                        "error_code": "ENDPOINT_NOT_FOUND",
                        "message": "Models endpoint not supported"
                    })),
                )
            }),
        )
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/skills",
            get(|| async {
                (
                    StatusCode::NOT_FOUND,
                    axum::Json(serde_json::json!({
                        "error_code": "ENDPOINT_NOT_FOUND",
                        "message": "Skills endpoint not supported"
                    })),
                )
            }),
        )
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/tables/benchmark_scores/temporary-table-credentials",
            post(|| async {
                (
                    StatusCode::NOT_IMPLEMENTED,
                    axum::Json(serde_json::json!({
                        "error_code": "NOT_IMPLEMENTED",
                        "message": "DS_UNSUPPORTED_OPERATION: Unsupported temporary credential type from Unity Catalog: R2TempCredentials",
                        "details": [{
                            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                            "reason": "DS_UNSUPPORTED_OPERATION",
                            "metadata": {
                                "dsError": "DS_UNSUPPORTED_OPERATION: R2TempCredentials"
                            }
                        }]
                    })),
                )
            }),
        )
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/tables/benchmark_scores/query",
            post({
                let base = mock_base.clone();
                move || {
                    let base = base.clone();
                    async move {
                        let ndjson = format!(
                            "{{\"protocol\":{{\"minReaderVersion\":1}}}}\n{{\"metaData\":{{\"id\":\"t1\",\"format\":{{\"provider\":\"parquet\"}}}}}}\n{{\"file\":{{\"url\":\"{base}/presigned/part-0.parquet?X-Amz-Signature=sig\",\"id\":\"f1\",\"partitionValues\":{{}},\"size\":11}}}}\n"
                        );
                        (
                            StatusCode::OK,
                            [("delta-table-version", "1")],
                            ndjson,
                        )
                    }
                }
            }),
        )
        .route(
            "/presigned/part-0.parquet",
            get(|| async { (StatusCode::OK, b"PRESIGNED_OK".to_vec()).into_response() }),
        )
        .route(
            "/api/2.0/sharing/shares/s/schemas/c/tables/modern_fail/metadata",
            get(|| async {
                (
                    StatusCode::BAD_REQUEST,
                    axum::Json(serde_json::json!({
                        "error_code": "INVALID_PARAMETER_VALUE",
                        "message": "Unsupported Delta table features",
                        "details": [{
                            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                            "reason": "DS_UNSUPPORTED_DELTA_TABLE_FEATURES",
                            "metadata": {
                                "dsError": "DS_UNSUPPORTED_DELTA_TABLE_FEATURES: deletionVectors"
                            }
                        }]
                    })),
                )
            }),
        );

    let mock_handle = tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve mock");
    });

    let client = client_for(mock_addr, "tok");
    let caps = client
        .discover_capabilities("s", "c")
        .await
        .expect("discover capabilities");
    assert_eq!(
        caps,
        ProviderCapabilities {
            tables: true,
            volumes: true,
            models: false,
            skills: false,
        }
    );

    let tmp = TempDir::new().expect("tempdir");
    let out_dir = tmp.path().join("pulled_table");
    let pull_report = client
        .pull_asset(
            "s",
            "c",
            "benchmark_scores",
            Some(AssetKind::Table),
            None,
            &out_dir,
        )
        .await
        .expect("pull fallback to url");
    assert_eq!(pull_report.access_mode.as_deref(), Some("url"));
    assert_eq!(pull_report.files_downloaded, 1);

    let meta_err = client
        .get_table_metadata("s", "c", "modern_fail")
        .await
        .expect_err("expected 400 error");
    match meta_err {
        opensharing_client::ClientError::Api {
            status,
            error_code,
            hint,
            ..
        } => {
            assert_eq!(status, 400);
            assert!(
                error_code.contains("DS_UNSUPPORTED_DELTA_TABLE_FEATURES")
                    || hint
                        .as_deref()
                        .unwrap_or_default()
                        .contains("deletionVectors")
                    || hint
                        .as_deref()
                        .unwrap_or_default()
                        .contains("responseformat=delta"),
                "unexpected hint: {hint:?}"
            );
            assert!(hint.is_some());
        }
        other => panic!("expected ClientError::Api, got {other:?}"),
    }

    mock_handle.abort();
}

#[tokio::test]
async fn e2e_healthz_cloud_config_and_mock_s3_presigned_query() {
    use arrow_array::{Float64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use axum::{
        extract::{Query as AxumQuery, State as AxumState},
        http::{header, StatusCode},
        response::IntoResponse,
        routing::get,
        Router,
    };
    use parquet::arrow::ArrowWriter;
    use std::collections::HashMap;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    };

    // 1. Validate example cloud config parses cleanly without secrets.
    let cloud_cfg = SharesFileConfig::from_path(&repo_root().join("examples/shares.cloud.toml"))
        .expect("load examples/shares.cloud.toml");
    assert_eq!(cloud_cfg.storage_backends.len(), 3);

    // 2. Build genuine Parquet payload served from the offline mock S3/MinIO server.
    let schema = Arc::new(Schema::new(vec![
        Field::new("model", DataType::Utf8, true),
        Field::new("score", DataType::Float64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["s3-alpha", "s3-beta"])),
            Arc::new(Float64Array::from(vec![0.88, 0.94])),
        ],
    )
    .expect("record batch");
    let mut pq_bytes = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut pq_bytes, schema, None).expect("writer");
        writer.write(&batch).expect("write");
        writer.close().expect("close");
    }

    #[derive(Clone)]
    struct MockS3State {
        pq: Vec<u8>,
        saw_presigned_get: Arc<AtomicBool>,
    }

    let s3_state = MockS3State {
        pq: pq_bytes,
        saw_presigned_get: Arc::new(AtomicBool::new(false)),
    };

    let s3_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock s3");
    let s3_addr = s3_listener.local_addr().expect("s3 addr");

    let s3_app = Router::new()
        .route(
            "/test-bucket",
            get(
                |AxumQuery(params): AxumQuery<HashMap<String, String>>,
                 AxumState(st): AxumState<MockS3State>| async move {
                    if params.get("list-type").map(String::as_str) == Some("2") {
                        let xml = format!(
                            r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>test-bucket</Name>
  <Prefix>tables/scores/</Prefix>
  <KeyCount>1</KeyCount>
  <MaxKeys>1000</MaxKeys>
  <IsTruncated>false</IsTruncated>
  <Contents>
    <Key>tables/scores/part-0000.parquet</Key>
    <LastModified>2026-12-13T00:00:00.000Z</LastModified>
    <ETag>"deadbeef"</ETag>
    <Size>{}</Size>
    <StorageClass>STANDARD</StorageClass>
  </Contents>
</ListBucketResult>"#,
                            st.pq.len()
                        );
                        return (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, "application/xml")],
                            xml,
                        )
                            .into_response();
                    }
                    StatusCode::BAD_REQUEST.into_response()
                },
            ),
        )
        .route(
            "/test-bucket/tables/scores/part-0000.parquet",
            get(
                |headers: axum::http::HeaderMap,
                 AxumQuery(params): AxumQuery<HashMap<String, String>>,
                 AxumState(st): AxumState<MockS3State>| async move {
                    let is_presigned = params.contains_key("X-Amz-Signature")
                        && params.contains_key("X-Amz-Credential");
                    let is_header_sigv4 = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .is_some_and(|a| a.starts_with("AWS4-HMAC-SHA256"));
                    assert!(
                        is_presigned || is_header_sigv4,
                        "expected SigV4 header or presigned query params, got headers={headers:?} params={params:?}"
                    );
                    if is_presigned {
                        st.saw_presigned_get.store(true, Ordering::SeqCst);
                    }
                    (StatusCode::OK, st.pq.clone()).into_response()
                },
            ),
        )
        .with_state(s3_state.clone());

    let s3_handle = tokio::spawn(async move {
        axum::serve(s3_listener, s3_app)
            .await
            .expect("serve mock s3");
    });

    // Unique env vars isolated to this test for SigV4 request & presigned URL signing.
    std::env::set_var("OPENS_MOCK_S3_KEY_E2E", "TESTACCESSKEY123456");
    std::env::set_var(
        "OPENS_MOCK_S3_SECRET_E2E",
        "testsecretkeyabcdefghijklmnopqrstuvwxyz",
    );

    let cfg = SharesFileConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            prefix: "/api/2.0/sharing".into(),
            signing_secret: "s3-test-secret".into(),
            credential_ttl_secs: 300,
            ..Default::default()
        },
        storage_backends: vec![StorageBackendConfig {
            name: "mock-minio".into(),
            kind: "minio".into(),
            bucket: "test-bucket".into(),
            region: Some("us-east-1".into()),
            endpoint: Some(format!("http://{s3_addr}")),
            access_key_id_env: Some("OPENS_MOCK_S3_KEY_E2E".into()),
            secret_access_key_env: Some("OPENS_MOCK_S3_SECRET_E2E".into()),
            allow_http: true,
            ..Default::default()
        }],
        recipients: vec![RecipientConfig {
            name: "s3-reader".into(),
            bearer_token: "s3-tok".into(),
            allowed_shares: vec!["cloud_share".into()],
            ..Default::default()
        }],
        shares: vec![ShareConfig {
            name: "cloud_share".into(),
            id: None,
            global_distribution: None,
            schemas: vec![SchemaConfig {
                name: "prod".into(),
                tables: vec![TableConfig {
                    name: "s3_scores".into(),
                    id: None,
                    format: TableFormat::Delta,
                    storage_location: "s3://test-bucket/tables/scores/".into(),
                    version: Some(1),
                    schema_string: Some(
                        "{\"type\":\"struct\",\"fields\":[{\"name\":\"model\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},{\"name\":\"score\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}]}"
                            .into(),
                    ),
                    partition_columns: vec![],
                    configuration: BTreeMap::new(),
                    history: vec![],
                    global_distribution: None,
                }],
                volumes: vec![],
                models: vec![],
                skills: vec![],
            }],
        }],
    };

    let tmp = TempDir::new().expect("tempdir");
    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn server");

    // 3. Verify unauthenticated GET /healthz
    let health = reqwest::get(format!("http://{addr}/healthz"))
        .await
        .expect("healthz request");
    assert_eq!(health.status(), reqwest::StatusCode::OK);
    let health_json: serde_json::Value = health.json().await.expect("healthz json");
    assert_eq!(health_json["status"], "ok");
    assert_eq!(health_json["version"], env!("CARGO_PKG_VERSION"));

    // 4. Query via OpenSharingClient and verify SigV4 presigned URL fetch + Parquet decoding
    let client = client_for(addr, "s3-tok");
    let res = client
        .read_table_rows(
            "cloud_share",
            "prod",
            "s3_scores",
            &TableQueryRequest::default(),
            ResponseFormatMode::Delta,
        )
        .await
        .expect("read s3 presigned table");
    assert_eq!(res.rows.len(), 2);
    assert_eq!(res.rows[0]["model"], "s3-alpha");
    assert_eq!(res.rows[0]["score"], 0.88);
    assert_eq!(res.rows[1]["model"], "s3-beta");
    assert_eq!(res.rows[1]["score"], 0.94);
    assert!(
        s3_state.saw_presigned_get.load(Ordering::SeqCst),
        "client did not fetch directly from SigV4 presigned mock S3 URL"
    );

    server_handle.abort();
    s3_handle.abort();
}

#[tokio::test]
async fn e2e_native_delta_log_table_snapshots_dv_and_cdf() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use opensharing_client::{batches_to_json_rows, TableReadOptions};
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use parquet::arrow::ArrowWriter;
    use roaring::RoaringTreemap;
    use std::sync::Arc;

    let tmp = TempDir::new().expect("tempdir");
    let tbl_dir = tmp.path().join("delta_events");
    let log_dir = tbl_dir.join("_delta_log");
    let part2025_dir = tbl_dir.join("year=2025");
    let part2026_dir = tbl_dir.join("year=2026");
    let cdc2026_dir = tbl_dir.join("_change_data/year=2026");
    fs::create_dir_all(&log_dir).unwrap();
    fs::create_dir_all(&part2025_dir).unwrap();
    fs::create_dir_all(&part2026_dir).unwrap();
    fs::create_dir_all(&cdc2026_dir).unwrap();

    let phys_schema = Arc::new(Schema::new(vec![
        Field::new("col_id", DataType::Int64, false),
        Field::new("col_label", DataType::Utf8, false),
    ]));

    let write_pq = |path: &Path, ids: Vec<i64>, labels: Vec<&str>| -> u64 {
        let batch = RecordBatch::try_new(
            phys_schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(labels)),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut buf, phys_schema.clone(), None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        }
        fs::write(path, &buf).unwrap();
        buf.len() as u64
    };

    let p0_size = write_pq(
        &part2025_dir.join("part-0.parquet"),
        vec![1, 2, 3],
        vec!["alpha", "beta", "gamma"],
    );
    let p1_size = write_pq(&part2026_dir.join("part-1.parquet"), vec![4], vec!["delta"]);

    // Explicit CDF Parquet file for v2 with `_change_type`
    let cdc_schema = Arc::new(Schema::new(vec![
        Field::new("col_id", DataType::Int64, false),
        Field::new("col_label", DataType::Utf8, false),
        Field::new("_change_type", DataType::Utf8, false),
    ]));
    let cdc_size = {
        let batch = RecordBatch::try_new(
            cdc_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![4])),
                Arc::new(StringArray::from(vec!["delta"])),
                Arc::new(StringArray::from(vec!["insert"])),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut w = ArrowWriter::try_new(&mut buf, cdc_schema, None).unwrap();
            w.write(&batch).unwrap();
            w.close().unwrap();
        }
        let path = cdc2026_dir.join("cdc-0.parquet");
        fs::write(&path, &buf).unwrap();
        buf.len() as u64
    };

    // Build inline Z85 DV deleting row index 1 (`id=2, label="beta"`)
    let mut tm = RoaringTreemap::new();
    tm.insert(1);
    let mut raw_dv = Vec::new();
    raw_dv.extend_from_slice(&opensharing_client::delta_reader::DV_MAGIC.to_le_bytes());
    tm.serialize_into(&mut raw_dv).unwrap();
    while raw_dv.len() % 4 != 0 {
        raw_dv.push(0);
    }
    let inline_dv_z85 = z85::encode(&raw_dv);

    let schema_json = serde_json::json!({
        "type": "struct",
        "fields": [
            {
                "name": "id",
                "type": "long",
                "nullable": false,
                "metadata": { "delta.columnMapping.physicalName": "col_id" }
            },
            {
                "name": "label",
                "type": "string",
                "nullable": false,
                "metadata": { "delta.columnMapping.physicalName": "col_label" }
            },
            {
                "name": "year",
                "type": "integer",
                "nullable": true,
                "metadata": {}
            }
        ]
    })
    .to_string();

    let v0_lines = [
        serde_json::json!({ "commitInfo": { "timestamp": 1_767_225_600_000_i64 } }).to_string(),
        serde_json::json!({
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["deletionVectors", "columnMapping"],
                "writerFeatures": ["deletionVectors", "columnMapping"]
            }
        })
        .to_string(),
        serde_json::json!({
            "metaData": {
                "id": "tbl-delta-log-01",
                "name": "events",
                "format": { "provider": "parquet", "options": {} },
                "schemaString": schema_json,
                "partitionColumns": ["year"],
                "configuration": {
                    "delta.columnMapping.mode": "name",
                    "delta.enableChangeDataFeed": "true"
                }
            }
        })
        .to_string(),
        serde_json::json!({
            "add": {
                "path": "year=2025/part-0.parquet",
                "partitionValues": { "year": "2025" },
                "size": p0_size,
                "modificationTime": 1_767_225_600_000_i64,
                "dataChange": true
            }
        })
        .to_string(),
    ];
    fs::write(
        log_dir.join("00000000000000000000.json"),
        format!("{}\n", v0_lines.join("\n")),
    )
    .unwrap();

    let v1_lines = [
        serde_json::json!({ "commitInfo": { "timestamp": 1_775_001_600_000_i64 } }).to_string(),
        serde_json::json!({
            "remove": {
                "path": "year=2025/part-0.parquet",
                "deletionTimestamp": 1_775_001_600_000_i64,
                "dataChange": true,
                "size": p0_size,
                "partitionValues": { "year": "2025" }
            }
        })
        .to_string(),
        serde_json::json!({
            "add": {
                "path": "year=2025/part-0.parquet",
                "partitionValues": { "year": "2025" },
                "size": p0_size,
                "modificationTime": 1_775_001_600_000_i64,
                "dataChange": true,
                "deletionVector": {
                    "storageType": "i",
                    "pathOrInlineDv": inline_dv_z85,
                    "sizeInBytes": raw_dv.len(),
                    "cardinality": 1
                }
            }
        })
        .to_string(),
    ];
    fs::write(
        log_dir.join("00000000000000000001.json"),
        format!("{}\n", v1_lines.join("\n")),
    )
    .unwrap();

    let v2_lines = [
        serde_json::json!({ "commitInfo": { "timestamp": 1_780_272_000_000_i64 } }).to_string(),
        serde_json::json!({
            "add": {
                "path": "year=2026/part-1.parquet",
                "partitionValues": { "year": "2026" },
                "size": p1_size,
                "modificationTime": 1_780_272_000_000_i64,
                "dataChange": true
            }
        })
        .to_string(),
        serde_json::json!({
            "cdc": {
                "path": "_change_data/year=2026/cdc-0.parquet",
                "partitionValues": { "year": "2026" },
                "size": cdc_size
            }
        })
        .to_string(),
    ];
    fs::write(
        log_dir.join("00000000000000000002.json"),
        format!("{}\n", v2_lines.join("\n")),
    )
    .unwrap();

    // Server config omits manual `schema_string`, `partition_columns`, and `history`.
    let cfg = SharesFileConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            prefix: "/api/2.0/sharing".into(),
            signing_secret: "delta-log-secret".into(),
            credential_ttl_secs: 600,
            ..Default::default()
        },
        storage_backends: vec![],
        recipients: vec![RecipientConfig {
            name: "lake-reader".into(),
            bearer_token: "delta-log-tok".into(),
            allowed_shares: vec!["lake".into()],
            ..Default::default()
        }],
        shares: vec![ShareConfig {
            name: "lake".into(),
            id: None,
            global_distribution: None,
            schemas: vec![SchemaConfig {
                name: "prod".into(),
                tables: vec![TableConfig {
                    name: "events".into(),
                    id: None,
                    format: TableFormat::Delta,
                    storage_location: format!("file://{}", tbl_dir.display()),
                    version: None,
                    schema_string: None,
                    partition_columns: vec![],
                    configuration: BTreeMap::new(),
                    history: vec![],
                    global_distribution: None,
                }],
                volumes: vec![],
                models: vec![],
                skills: vec![],
            }],
        }],
    };

    let (addr, server_handle) = spawn_ephemeral(cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn delta log server");
    let client = client_for(addr, "delta-log-tok");

    assert_eq!(
        client
            .get_table_version("lake", "prod", "events")
            .await
            .unwrap(),
        2
    );
    assert_eq!(
        client
            .get_table_version_at_timestamp("lake", "prod", "events", Some("2026-03-01T00:00:00Z"))
            .await
            .unwrap(),
        1
    );

    // v0 snapshot should return all 3 original rows with typed Int32 partition `year`.
    let v0_res = client
        .read_table_batches(
            "lake",
            "prod",
            "events",
            &TableQueryRequest {
                version: Some(0),
                ..Default::default()
            },
            ResponseFormatMode::Delta,
            &TableReadOptions::default(),
        )
        .await
        .expect("v0 read");
    let v0_rows = batches_to_json_rows(&v0_res.batches).unwrap();
    assert_eq!(v0_rows.len(), 3);
    assert_eq!(v0_rows[0]["year"], 2025);

    // Latest snapshot applies DV (row 1 removed) and reads across 2 files concurrently + projection.
    let latest_res = client
        .read_table_batches(
            "lake",
            "prod",
            "events",
            &TableQueryRequest::default(),
            ResponseFormatMode::Delta,
            &TableReadOptions {
                columns: Some(vec!["id".into(), "year".into()]),
                concurrency: 4,
                ..Default::default()
            },
        )
        .await
        .expect("latest batches");
    assert_eq!(latest_res.version, Some(2));
    assert_eq!(latest_res.file_count, 2);
    let latest_rows = batches_to_json_rows(&latest_res.batches).unwrap();
    assert_eq!(latest_rows.len(), 3);
    assert_eq!(latest_rows[0]["id"], 1);
    assert_eq!(latest_rows[1]["id"], 3);
    assert_eq!(latest_rows[2]["id"], 4);
    assert_eq!(latest_rows[2]["year"], 2026);
    assert!(latest_rows[0].get("label").is_none());

    // Read decoded CDF v1..=v2 (v1 remove/add + v2 cdc).
    let cdf_rows = client
        .read_table_changes_rows(
            "lake",
            "prod",
            "events",
            &TableChangesRequest {
                starting_version: Some(1),
                ending_version: Some(2),
                ..Default::default()
            },
            ResponseFormatMode::Delta,
            &TableReadOptions::default(),
        )
        .await
        .expect("cdf rows");
    assert!(!cdf_rows.rows.is_empty());
    assert!(cdf_rows
        .rows
        .iter()
        .any(|r| r["_change_type"] == "insert" && r["_commit_version"] == 2 && r["id"] == 4));
    assert!(cdf_rows
        .rows
        .iter()
        .any(|r| r["_change_type"] == "delete" && r["_commit_version"] == 1));

    // Verify CLI query CSV, predicate-hints, --out-parquet, and changes --decode
    let profile_path = tmp.path().join("lake.share");
    let profile = ShareProfile {
        share_credentials_version: 1,
        endpoint: format!("http://{addr}/api/2.0/sharing"),
        bearer_token: "delta-log-tok".into(),
        expiration_time: None,
    };
    fs::write(&profile_path, serde_json::to_string(&profile).unwrap()).unwrap();

    let csv_out = Command::new(env!("CARGO_BIN_EXE_opensharing"))
        .args([
            "query",
            "--profile",
            profile_path.to_str().unwrap(),
            "lake.prod.events",
            "--columns",
            "id,label,year",
            "--predicate-hints",
            r#"{"op":"equal","children":[{"op":"column","name":"year"},{"op":"literal","value":"2026"}]}"#,
            "--output",
            "csv",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        csv_out.status.success(),
        "csv cli failed: {}",
        String::from_utf8_lossy(&csv_out.stderr)
    );
    let csv_text = String::from_utf8_lossy(&csv_out.stdout);
    assert!(csv_text.contains("id,label,year"));
    assert!(csv_text.contains("4,delta,2026"));

    let out_pq_path = tmp.path().join("exported/events.parquet");
    let pq_cli = Command::new(env!("CARGO_BIN_EXE_opensharing"))
        .args([
            "query",
            "--profile",
            profile_path.to_str().unwrap(),
            "lake.prod.events",
            "--concurrency",
            "4",
            "--out-parquet",
            out_pq_path.to_str().unwrap(),
        ])
        .output()
        .await
        .unwrap();
    assert!(
        pq_cli.status.success(),
        "out-parquet cli failed: {}",
        String::from_utf8_lossy(&pq_cli.stderr)
    );
    let exported_file = fs::File::open(&out_pq_path).unwrap();
    let exported_batches: Vec<_> = ParquetRecordBatchReaderBuilder::try_new(exported_file)
        .unwrap()
        .build()
        .unwrap()
        .map(|b| b.unwrap())
        .collect();
    let total_exported: usize = exported_batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_exported, 3);

    let cdf_cli = Command::new(env!("CARGO_BIN_EXE_opensharing"))
        .args([
            "changes",
            "--profile",
            profile_path.to_str().unwrap(),
            "lake.prod.events",
            "--starting-version",
            "2",
            "--ending-version",
            "2",
            "--decode",
            "--output",
            "jsonl",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        cdf_cli.status.success(),
        "changes --decode cli failed: {}",
        String::from_utf8_lossy(&cdf_cli.stderr)
    );
    let cdf_text = String::from_utf8_lossy(&cdf_cli.stdout);
    assert!(cdf_text.contains("\"label\":\"delta\""));
    assert!(cdf_text.contains("\"_change_type\":\"insert\""));

    server_handle.abort();
}

#[tokio::test]
async fn e2e_env_secrets_metrics_and_init_cli() {
    let tmp = TempDir::new().expect("tempdir");
    let init_dir = tmp.path().join("scaffold");

    // 1. Verify `opensharing init` creates secret-isolated shares.toml and 0600 recipient.share.
    let init_out = Command::new(env!("CARGO_BIN_EXE_opensharing"))
        .args([
            "init",
            "--dir",
            init_dir.to_str().unwrap(),
            "--share",
            "init_share",
            "--bind",
            "127.0.0.1:0",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        init_out.status.success(),
        "opensharing init failed: {}",
        String::from_utf8_lossy(&init_out.stderr)
    );
    let init_shares = init_dir.join("shares.toml");
    let init_profile = init_dir.join("recipient.share");
    assert!(init_shares.exists());
    assert!(init_profile.exists());
    assert!(init_dir.join("data").is_dir());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&init_profile).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    // Spawn the scaffolded config ephemerally and run `opensharing ls` via OPENSHARING_PROFILE.
    let scaffold_cfg = SharesFileConfig::from_path(&init_shares).unwrap();
    let (init_addr, init_srv) = spawn_ephemeral(scaffold_cfg, init_dir.clone())
        .await
        .unwrap();
    let mut prof_val: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&init_profile).unwrap()).unwrap();
    prof_val["endpoint"] = serde_json::json!(format!("http://{init_addr}/api/2.0/sharing"));
    fs::write(
        &init_profile,
        serde_json::to_string_pretty(&prof_val).unwrap(),
    )
    .unwrap();

    let ls_env_out = Command::new(env!("CARGO_BIN_EXE_opensharing"))
        .env("OPENSHARING_PROFILE", &init_profile)
        .args(["ls"])
        .output()
        .await
        .unwrap();
    assert!(
        ls_env_out.status.success(),
        "ls with OPENSHARING_PROFILE failed: {}",
        String::from_utf8_lossy(&ls_env_out.stderr)
    );
    assert!(String::from_utf8_lossy(&ls_env_out.stdout).contains("init_share"));
    init_srv.abort();

    // 2. Verify `signing_secret_env` / `bearer_token_env` and Prometheus `/metrics`.
    std::env::set_var("OPENS_E2E_SIGNING_SECRET", "env-hmac-secret-xyz");
    std::env::set_var("OPENS_E2E_BEARER_TOKEN", "env-bearer-token-xyz");
    let data_dir = tmp.path().join("tbl_metrics");
    fs::create_dir_all(&data_dir).unwrap();
    fs::write(data_dir.join("part-0.parquet"), b"METRICS_BYTES").unwrap();

    let env_cfg = SharesFileConfig {
        server: ServerConfig {
            bind: "127.0.0.1:0".into(),
            prefix: "/api/2.0/sharing".into(),
            signing_secret_env: Some("OPENS_E2E_SIGNING_SECRET".into()),
            credential_ttl_secs: 300,
            ..Default::default()
        },
        storage_backends: vec![],
        recipients: vec![RecipientConfig {
            name: "env-user".into(),
            bearer_token_env: Some("OPENS_E2E_BEARER_TOKEN".into()),
            allowed_shares: vec!["metrics_share".into()],
            ..Default::default()
        }],
        shares: vec![ShareConfig {
            name: "metrics_share".into(),
            id: None,
            global_distribution: None,
            schemas: vec![SchemaConfig {
                name: "core".into(),
                tables: vec![TableConfig {
                    name: "m_tbl".into(),
                    id: None,
                    format: TableFormat::Delta,
                    storage_location: format!("file://{}", data_dir.display()),
                    version: Some(1),
                    schema_string: None,
                    partition_columns: vec![],
                    configuration: BTreeMap::new(),
                    history: vec![],
                    global_distribution: None,
                }],
                volumes: vec![],
                models: vec![],
                skills: vec![],
            }],
        }],
    };
    env_cfg.validate().expect("validate env-based config");
    let (addr, srv) = spawn_ephemeral(env_cfg, tmp.path().to_path_buf())
        .await
        .expect("spawn env server");
    std::env::remove_var("OPENS_E2E_SIGNING_SECRET");
    std::env::remove_var("OPENS_E2E_BEARER_TOKEN");

    // Unauthorized request increments auth_failures_total.
    let bad_resp = reqwest::get(format!("http://{addr}/api/2.0/sharing/shares"))
        .await
        .unwrap();
    assert_eq!(bad_resp.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Authorized query + file fetch increments queries + storage bytes.
    let client = client_for(addr, "env-bearer-token-xyz");
    let q = client
        .query_table(
            "metrics_share",
            "core",
            "m_tbl",
            &TableQueryRequest::default(),
        )
        .await
        .unwrap();
    assert_eq!(q.files.len(), 1);
    let fetched = client.fetch_signed_url(&q.files[0].url).await.unwrap();
    assert_eq!(fetched, b"METRICS_BYTES");

    let metrics_resp = reqwest::get(format!("http://{addr}/metrics"))
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), reqwest::StatusCode::OK);
    let metrics_body = metrics_resp.text().await.unwrap();
    assert!(metrics_body.contains("opensharing_auth_failures_total 1"));
    assert!(metrics_body.contains("opensharing_table_queries_total 1"));
    assert!(metrics_body.contains("opensharing_requests_total "));
    assert!(metrics_body.contains("opensharing_storage_bytes_served_total 13"));

    srv.abort();
}
