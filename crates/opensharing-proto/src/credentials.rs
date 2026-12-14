use crate::error::ValidationError;
use chrono::DateTime;
use serde::{Deserialize, Serialize};

/// Request body for `temporary-*-credentials` endpoints.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TemporaryCredentialsRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preferred_region: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub access_modes: Option<Vec<String>>,
}

/// AWS STS temporary credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AwsTempCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// Azure User Delegation SAS credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AzureUserDelegationSas {
    pub sas_token: String,
}

/// Google Cloud Storage OAuth token credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GcpOauthToken {
    pub oauth_token: String,
}

/// Cloudflare R2 temporary credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct R2Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
}

/// Local/self-hosted scoped HMAC-signed storage endpoint credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LocalScopedCredentials {
    pub endpoint: String,
    pub access_token: String,
    pub scope_prefix: String,
}

/// OpenSharing v2 temporary storage credentials response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TemporaryCredentials {
    /// Epoch milliseconds when the credential expires (accepts integer, numeric string, or RFC3339).
    #[serde(deserialize_with = "deserialize_epoch_ms_flexible")]
    pub expiration_time: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub aws_temp_credentials: Option<AwsTempCredentials>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub azure_user_delegation_sas: Option<AzureUserDelegationSas>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gcp_oauth_token: Option<GcpOauthToken>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub r2_credentials: Option<R2Credentials>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub local_credentials: Option<LocalScopedCredentials>,
}

impl TemporaryCredentials {
    /// Ensures `expirationTime > 0` and exactly one credential provider block is populated.
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.expiration_time <= 0 {
            return Err(ValidationError::InvalidCredentials(
                "expirationTime must be positive epoch milliseconds".to_string(),
            ));
        }
        let populated = usize::from(self.aws_temp_credentials.is_some())
            + usize::from(self.azure_user_delegation_sas.is_some())
            + usize::from(self.gcp_oauth_token.is_some())
            + usize::from(self.r2_credentials.is_some())
            + usize::from(self.local_credentials.is_some());
        if populated != 1 {
            return Err(ValidationError::InvalidCredentials(format!(
                "expected exactly 1 credential provider block, found {populated}"
            )));
        }
        Ok(())
    }

    /// Returns `true` when `now_ms >= self.expiration_time`.
    pub fn is_expired(&self, now_ms: i64) -> bool {
        now_ms >= self.expiration_time
    }
}

fn deserialize_epoch_ms_flexible<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct EpochVisitor;
    impl serde::de::Visitor<'_> for EpochVisitor {
        type Value = i64;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("epoch milliseconds integer, numeric string, or RFC3339 timestamp")
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<i64, E> {
            Ok(v)
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<i64, E> {
            i64::try_from(v).map_err(|_| E::custom("expirationTime overflow"))
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<i64, E> {
            let trimmed = v.trim();
            if let Ok(ms) = trimmed.parse::<i64>() {
                return Ok(ms);
            }
            DateTime::parse_from_rfc3339(trimmed)
                .map(|dt| dt.timestamp_millis())
                .map_err(|err| {
                    E::custom(format!(
                        "invalid expirationTime '{trimmed}': expected epoch ms or RFC3339 ({err})"
                    ))
                })
        }
    }
    deserializer.deserialize_any(EpochVisitor)
}

/// Entry describing one file inside a scoped storage prefix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopedObjectEntry {
    pub path: String,
    pub size: u64,
    pub sha256: String,
}

/// Listing returned by the isolated scoped storage endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopedObjectList {
    pub scope_prefix: String,
    pub objects: Vec<ScopedObjectEntry>,
}
