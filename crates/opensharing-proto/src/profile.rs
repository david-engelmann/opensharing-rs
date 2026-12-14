use crate::error::ValidationError;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;
use url::Url;

/// OpenSharing `.share` credential profile file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareProfile {
    pub share_credentials_version: u32,
    pub endpoint: String,
    pub bearer_token: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_time: Option<String>,
}

impl ShareProfile {
    /// Parses and validates a `.share` JSON document from a string.
    pub fn from_json_str(raw: &str) -> Result<Self, ValidationError> {
        let profile: Self = serde_json::from_str(raw)
            .map_err(|err| ValidationError::InvalidProfile(format!("malformed JSON: {err}")))?;
        profile.validate()?;
        Ok(profile)
    }

    /// Loads and validates a `.share` profile file from disk.
    pub fn from_path(path: &Path) -> Result<Self, ValidationError> {
        let raw = fs::read_to_string(path).map_err(|err| {
            ValidationError::InvalidProfile(format!("failed to read {}: {err}", path.display()))
        })?;
        Self::from_json_str(&raw)
    }

    /// Validates version, endpoint URL, non-empty bearer token, and optional RFC3339 expiration.
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.share_credentials_version == 0 {
            return Err(ValidationError::InvalidProfile(
                "shareCredentialsVersion must be >= 1".to_string(),
            ));
        }
        let parsed = Url::parse(self.endpoint.trim()).map_err(|err| {
            ValidationError::InvalidProfile(format!("invalid endpoint URL: {err}"))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(ValidationError::InvalidProfile(format!(
                "unsupported endpoint scheme '{}'",
                parsed.scheme()
            )));
        }
        if self.bearer_token.trim().is_empty() {
            return Err(ValidationError::InvalidProfile(
                "bearerToken cannot be empty".to_string(),
            ));
        }
        if let Some(ref exp) = self.expiration_time {
            DateTime::parse_from_rfc3339(exp).map_err(|err| {
                ValidationError::InvalidProfile(format!(
                    "expirationTime must be valid RFC3339 timestamp: {err}"
                ))
            })?;
        }
        Ok(())
    }

    /// Returns the endpoint URL without trailing slashes.
    pub fn normalized_endpoint(&self) -> String {
        self.endpoint.trim().trim_end_matches('/').to_string()
    }

    /// Returns `true` when `expirationTime` is present and at or before `now`.
    pub fn is_expired(&self, now: DateTime<Utc>) -> bool {
        let Some(ref exp) = self.expiration_time else {
            return false;
        };
        match DateTime::parse_from_rfc3339(exp) {
            Ok(dt) => dt.with_timezone(&Utc) <= now,
            Err(_) => true,
        }
    }
}
