use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use thiserror::Error;

/// Validation failures for OpenSharing v2 protocol models, profiles, and paths.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ValidationError {
    #[error("required field '{0}' cannot be empty")]
    EmptyField(&'static str),
    #[error(
        "invalid AgentSkill name '{0}': must be 1..=64 lowercase alphanumeric or single-hyphen characters without leading/trailing hyphens"
    )]
    InvalidSkillName(String),
    #[error("description exceeds 1024 characters")]
    DescriptionTooLong,
    #[error("compatibility exceeds 500 characters")]
    CompatibilityTooLong,
    #[error("invalid storageLocation '{0}': {1}")]
    InvalidStorageLocation(String, String),
    #[error("invalid .share profile: {0}")]
    InvalidProfile(String),
    #[error(".share profile expired at {0}")]
    ExpiredProfile(String),
    #[error("invalid SKILL.md frontmatter: {0}")]
    InvalidFrontmatter(String),
    #[error("invalid ModelVersion '{0}': {1}")]
    InvalidModelVersion(String, String),
    #[error("invalid GlobalDistribution metadata: {0}")]
    InvalidGlobalDistribution(String),
    #[error("invalid TemporaryCredentials: {0}")]
    InvalidCredentials(String),
    #[error("unsafe relative path '{0}': {1}")]
    UnsafeRelativePath(String, String),
}

/// Structured `google.rpc.ErrorInfo` detail block emitted by Databricks OpenSharing endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ErrorInfoDetail {
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub domain: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
}

/// OpenSharing v2 / Databricks JSON error envelope returned for 4xx/5xx responses.
///
/// Accepts both OpenSharing spec `errorCode` and Databricks `error_code`, plus optional
/// `details[]` (`google.rpc.ErrorInfo`) blocks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtocolErrorResponse {
    #[serde(alias = "error_code")]
    pub error_code: String,
    #[serde(default)]
    pub message: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<serde_json::Value>,
}

impl ProtocolErrorResponse {
    /// Creates a new OpenSharing protocol error response.
    pub fn new(error_code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            error_code: error_code.into(),
            message: message.into(),
            details: Vec::new(),
        }
    }

    /// Extracts the first `google.rpc.ErrorInfo` entry from `details`, if present.
    pub fn error_info(&self) -> Option<ErrorInfoDetail> {
        for detail in &self.details {
            let is_error_info = detail
                .get("@type")
                .and_then(|v| v.as_str())
                .is_some_and(|t| t.contains("ErrorInfo"))
                || detail.get("reason").is_some();
            if is_error_info {
                if let Ok(parsed) = serde_json::from_value::<ErrorInfoDetail>(detail.clone()) {
                    return Some(parsed);
                }
            }
        }
        None
    }

    /// Returns the Databricks `dsError` or `ErrorInfo.reason` code when present, falling back to `error_code`.
    pub fn ds_error_code(&self) -> &str {
        if let Some(info) = self.error_info_ref_reason() {
            return info;
        }
        &self.error_code
    }

    fn error_info_ref_reason(&self) -> Option<&str> {
        for detail in &self.details {
            if let Some(ds_err) = detail
                .get("metadata")
                .and_then(|m| m.get("dsError"))
                .and_then(|v| v.as_str())
            {
                return Some(ds_err);
            }
            if let Some(reason) = detail.get("reason").and_then(|v| v.as_str()) {
                return Some(reason);
            }
        }
        None
    }

    /// Maps common OpenSharing / Databricks error codes to actionable remediation guidance.
    pub fn remediation_hint(&self) -> Option<String> {
        let code = self.ds_error_code();
        if code.contains("DS_UNSUPPORTED_DELTA_TABLE_FEATURES")
            || self.message.contains("DS_UNSUPPORTED_DELTA_TABLE_FEATURES")
        {
            let features = self
                .error_info()
                .and_then(|info| info.metadata.get("tableFeatures").cloned())
                .filter(|f| !f.is_empty());
            return Some(match features {
                Some(feats) => format!(
                    "Offending Delta table features: {feats}. Send `delta-sharing-capabilities: responseformat=delta;readerfeatures=deletionvectors,columnmapping,...` \
                     or drop server-restricted features (`ALTER TABLE ... DROP FEATURE v2Checkpoint` / `catalogManaged`, or disable deletionVectors) before sharing."
                ),
                None => "Send `delta-sharing-capabilities: responseformat=delta;readerfeatures=deletionvectors,columnmapping,...` \
                    for modern Delta tables, or disable deletion vectors and drop `v2Checkpoint`/`catalogManaged` \
                    (`ALTER TABLE ... DROP FEATURE ...`) for Parquet-mode sharing."
                    .to_string(),
            });
        }
        if code.contains("DS_UNSUPPORTED_OPERATION")
            || self.message.contains("DS_UNSUPPORTED_OPERATION")
        {
            return Some(
                "This storage backend or provider does not support vended temporary credentials here; \
                 fall back to pre-signed URL query mode (`responseformat=delta` or `parquet`)."
                    .to_string(),
            );
        }
        if code.contains("CUSTOMER_UNAUTHORIZED") || code.contains("UNAUTHENTICATED") {
            return Some(
                "Check `.share` profile `bearerToken` and `expirationTime`; rotate the recipient token if expired."
                    .to_string(),
            );
        }
        if code.contains("METASTORE_DOES_NOT_EXIST") || code.contains("ENDPOINT_NOT_FOUND") {
            return Some(
                "This endpoint or asset type (e.g., open-recipient Models/Skills) is not supported by the provider."
                    .to_string(),
            );
        }
        if code.contains("SHARE_DOES_NOT_EXIST") || code.contains("SHARE_NOT_FOUND") {
            return Some(
                "Verify the share name and that `GRANT SELECT ON SHARE ... TO RECIPIENT ...` has been granted."
                    .to_string(),
            );
        }
        None
    }
}
