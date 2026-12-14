use opensharing_proto::{
    AgentSkill, DistributionReplica, GlobalDistribution, Model, ModelVersion, ModelVersionStatus,
    Table, TableFormat, ValidationError, Volume,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use thiserror::Error;

/// Configuration and runtime errors for `opensharing-server`.
#[derive(Debug, Error)]
pub enum ServerError {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("validation error: {0}")]
    Validation(#[from] ValidationError),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Top-level `shares.toml` configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharesFileConfig {
    pub server: ServerConfig,
    #[serde(default)]
    pub storage_backends: Vec<StorageBackendConfig>,
    #[serde(default)]
    pub recipients: Vec<RecipientConfig>,
    #[serde(default)]
    pub shares: Vec<ShareConfig>,
}

/// Optional S3 / Cloudflare R2 / MinIO / Azure ADLS / GCP GCS object-store backend configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StorageBackendConfig {
    pub name: String,
    /// `"s3"`, `"r2"`, `"minio"`, `"azure"`, or `"gcs"`
    pub kind: String,
    pub bucket: String,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub access_key_id_env: Option<String>,
    pub secret_access_key_env: Option<String>,
    pub session_token_env: Option<String>,
    /// Azure storage account name (`kind = "azure"`).
    pub account_name: Option<String>,
    /// Environment variable holding an Azure SAS token (`kind = "azure"`).
    pub sas_token_env: Option<String>,
    /// Environment variable holding an Azure storage account access key (`kind = "azure"`).
    pub access_key_env: Option<String>,
    /// Environment variable pointing to a GCP service account JSON path (`kind = "gcs"`).
    pub service_account_path_env: Option<String>,
    #[serde(default)]
    pub allow_http: bool,
}

/// HTTP server and credential-signing settings.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServerConfig {
    pub bind: String,
    #[serde(default = "default_prefix")]
    pub prefix: String,
    #[serde(default)]
    pub signing_secret: String,
    #[serde(default)]
    pub signing_secret_env: Option<String>,
    #[serde(default = "default_ttl_secs")]
    pub credential_ttl_secs: u64,
}

fn default_prefix() -> String {
    "/api/2.0/sharing".to_string()
}

fn default_ttl_secs() -> u64 {
    900
}

/// Bearer-token recipient ACL entry.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RecipientConfig {
    pub name: String,
    #[serde(default)]
    pub bearer_token: String,
    #[serde(default)]
    pub bearer_token_env: Option<String>,
    #[serde(default)]
    pub allowed_shares: Vec<String>,
}

/// Share entry in `shares.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShareConfig {
    pub name: String,
    pub id: Option<String>,
    pub global_distribution: Option<GlobalDistributionConfig>,
    #[serde(default)]
    pub schemas: Vec<SchemaConfig>,
}

/// Schema entry inside a share.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchemaConfig {
    pub name: String,
    #[serde(default)]
    pub tables: Vec<TableConfig>,
    #[serde(default)]
    pub volumes: Vec<VolumeConfig>,
    #[serde(default)]
    pub models: Vec<ModelConfig>,
    #[serde(default)]
    pub skills: Vec<SkillConfig>,
}

/// Historical snapshot entry for a table in `shares.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableVersionConfig {
    pub version: i64,
    pub timestamp: Option<String>,
    pub storage_location: String,
}

/// Table entry inside a schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableConfig {
    pub name: String,
    pub id: Option<String>,
    #[serde(default)]
    pub format: TableFormat,
    pub storage_location: String,
    pub version: Option<i64>,
    pub schema_string: Option<String>,
    #[serde(default)]
    pub partition_columns: Vec<String>,
    #[serde(default)]
    pub configuration: BTreeMap<String, String>,
    #[serde(default)]
    pub history: Vec<TableVersionConfig>,
    pub global_distribution: Option<GlobalDistributionConfig>,
}

/// Volume entry inside a schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VolumeConfig {
    pub name: String,
    pub id: Option<String>,
    pub storage_location: String,
    pub comment: Option<String>,
    pub global_distribution: Option<GlobalDistributionConfig>,
}

/// ML Model entry inside a schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelConfig {
    pub name: String,
    pub id: Option<String>,
    pub comment: Option<String>,
    #[serde(default)]
    pub aliases: BTreeMap<String, u64>,
    #[serde(default)]
    pub tags: BTreeMap<String, String>,
    pub global_distribution: Option<GlobalDistributionConfig>,
    #[serde(default)]
    pub versions: Vec<ModelVersionConfig>,
}

/// ML ModelVersion entry inside a model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelVersionConfig {
    pub version: u64,
    pub id: Option<String>,
    #[serde(default)]
    pub status: ModelVersionStatus,
    pub storage_location: String,
    pub source: Option<String>,
    pub run_id: Option<String>,
    pub comment: Option<String>,
    pub created_at: Option<i64>,
    pub updated_at: Option<i64>,
    pub global_distribution: Option<GlobalDistributionConfig>,
}

/// AgentSkill entry inside a schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SkillConfig {
    pub name: String,
    pub id: Option<String>,
    pub description: String,
    pub storage_location: String,
    pub license: Option<String>,
    pub compatibility: Option<String>,
    pub allowed_tools: Option<String>,
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
    pub global_distribution: Option<GlobalDistributionConfig>,
}

/// Global Distribution config section in `shares.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GlobalDistributionConfig {
    pub primary_cloud: Option<String>,
    pub primary_region: Option<String>,
    #[serde(default)]
    pub replicas: Vec<DistributionReplicaConfig>,
    pub replication_policy: Option<String>,
}

/// Regional replica entry in `shares.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DistributionReplicaConfig {
    pub cloud: String,
    pub region: String,
    pub storage_location: String,
    pub priority: Option<u32>,
}

impl From<&GlobalDistributionConfig> for GlobalDistribution {
    fn from(cfg: &GlobalDistributionConfig) -> Self {
        Self {
            primary_cloud: cfg.primary_cloud.clone(),
            primary_region: cfg.primary_region.clone(),
            replicas: cfg
                .replicas
                .iter()
                .map(|r| DistributionReplica {
                    cloud: r.cloud.clone(),
                    region: r.region.clone(),
                    storage_location: r.storage_location.clone(),
                    priority: r.priority,
                })
                .collect(),
            replication_policy: cfg.replication_policy.clone(),
        }
    }
}

impl SharesFileConfig {
    /// Loads and validates a `shares.toml` file from disk.
    pub fn from_path(path: &Path) -> Result<Self, ServerError> {
        let raw = fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw).map_err(|err| {
            ServerError::Config(format!("failed to parse {}: {err}", path.display()))
        })?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates server config, recipient ACLs, and every declared asset.
    pub fn validate(&self) -> Result<(), ServerError> {
        let has_signing_env = self
            .server
            .signing_secret_env
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        if self.server.signing_secret.trim().is_empty() && !has_signing_env {
            return Err(ServerError::Config(
                "server.signing_secret or server.signing_secret_env must be configured".to_string(),
            ));
        }
        if self.server.credential_ttl_secs == 0 {
            return Err(ServerError::Config(
                "server.credential_ttl_secs must be > 0".to_string(),
            ));
        }
        if !self.server.prefix.starts_with('/') {
            return Err(ServerError::Config(
                "server.prefix must start with '/'".to_string(),
            ));
        }
        for backend in &self.storage_backends {
            if !matches!(
                backend.kind.to_ascii_lowercase().as_str(),
                "s3" | "r2" | "minio" | "azure" | "gcs"
            ) {
                return Err(ServerError::Config(format!(
                    "storage_backends '{}' unsupported kind '{}' (expected s3, r2, minio, azure, or gcs)",
                    backend.name, backend.kind
                )));
            }
            if backend.bucket.trim().is_empty() {
                return Err(ServerError::Config(format!(
                    "storage_backends '{}' bucket/container cannot be empty",
                    backend.name
                )));
            }
        }
        for recipient in &self.recipients {
            let has_tok_env = recipient
                .bearer_token_env
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            if recipient.bearer_token.trim().is_empty() && !has_tok_env {
                return Err(ServerError::Config(format!(
                    "recipient '{}' bearer_token or bearer_token_env must be configured",
                    recipient.name
                )));
            }
        }
        for share in &self.shares {
            if share.name.trim().is_empty() {
                return Err(ServerError::Config(
                    "share name cannot be empty".to_string(),
                ));
            }
            if let Some(ref gd) = share.global_distribution {
                GlobalDistribution::from(gd).validate()?;
            }
            for schema in &share.schemas {
                if schema.name.trim().is_empty() {
                    return Err(ServerError::Config(
                        "schema name cannot be empty".to_string(),
                    ));
                }
                for tbl in &schema.tables {
                    let model = Table {
                        name: tbl.name.clone(),
                        schema: schema.name.clone(),
                        share: share.name.clone(),
                        share_id: share.id.clone(),
                        id: tbl.id.clone(),
                        format: tbl.format,
                        storage_location: Some(tbl.storage_location.clone()),
                        access_modes: vec!["url".to_string(), "dir".to_string()],
                        global_distribution: tbl
                            .global_distribution
                            .as_ref()
                            .map(GlobalDistribution::from),
                    };
                    model.validate()?;
                }
                for vol in &schema.volumes {
                    let model = Volume {
                        name: vol.name.clone(),
                        schema: schema.name.clone(),
                        share: share.name.clone(),
                        share_id: share.id.clone(),
                        id: vol.id.clone(),
                        storage_location: vol.storage_location.clone(),
                        comment: vol.comment.clone(),
                        global_distribution: vol
                            .global_distribution
                            .as_ref()
                            .map(GlobalDistribution::from),
                    };
                    model.validate()?;
                }
                for mdl in &schema.models {
                    let model = Model {
                        name: mdl.name.clone(),
                        schema: schema.name.clone(),
                        share: share.name.clone(),
                        share_id: share.id.clone(),
                        id: mdl.id.clone(),
                        comment: mdl.comment.clone(),
                        aliases: mdl.aliases.clone(),
                        tags: mdl.tags.clone(),
                        global_distribution: mdl
                            .global_distribution
                            .as_ref()
                            .map(GlobalDistribution::from),
                    };
                    model.validate()?;
                    for ver in &mdl.versions {
                        let mv = ModelVersion {
                            model_name: mdl.name.clone(),
                            version: ver.version,
                            schema: schema.name.clone(),
                            share: share.name.clone(),
                            share_id: share.id.clone(),
                            id: ver.id.clone(),
                            status: ver.status,
                            storage_location: ver.storage_location.clone(),
                            source: ver.source.clone(),
                            run_id: ver.run_id.clone(),
                            comment: ver.comment.clone(),
                            created_at: ver.created_at,
                            updated_at: ver.updated_at,
                            global_distribution: ver
                                .global_distribution
                                .as_ref()
                                .map(GlobalDistribution::from),
                        };
                        mv.validate()?;
                    }
                }
                for skill in &schema.skills {
                    let model = AgentSkill {
                        name: skill.name.clone(),
                        schema: schema.name.clone(),
                        share: share.name.clone(),
                        description: skill.description.clone(),
                        storage_location: skill.storage_location.clone(),
                        share_id: share.id.clone(),
                        id: skill.id.clone(),
                        license: skill.license.clone(),
                        compatibility: skill.compatibility.clone(),
                        allowed_tools: skill.allowed_tools.clone(),
                        metadata: skill.metadata.clone(),
                        global_distribution: skill
                            .global_distribution
                            .as_ref()
                            .map(GlobalDistribution::from),
                    };
                    model.validate()?;
                }
            }
        }
        Ok(())
    }
}
