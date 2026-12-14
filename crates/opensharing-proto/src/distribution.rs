use crate::error::ValidationError;
use crate::path::validate_storage_location;
use serde::{Deserialize, Serialize};

/// Regional storage replica entry for Global Distribution metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DistributionReplica {
    pub cloud: String,
    pub region: String,
    pub storage_location: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub priority: Option<u32>,
}

/// Multi-region / multi-cloud Global Distribution metadata attached to shares or assets.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GlobalDistribution {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_cloud: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub primary_region: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replicas: Vec<DistributionReplica>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replication_policy: Option<String>,
}

impl GlobalDistribution {
    /// Validates replica fields and storage locations.
    pub fn validate(&self) -> Result<(), ValidationError> {
        for replica in &self.replicas {
            if replica.cloud.trim().is_empty() {
                return Err(ValidationError::InvalidGlobalDistribution(
                    "replica cloud cannot be empty".to_string(),
                ));
            }
            if replica.region.trim().is_empty() {
                return Err(ValidationError::InvalidGlobalDistribution(
                    "replica region cannot be empty".to_string(),
                ));
            }
            validate_storage_location(&replica.storage_location)?;
        }
        Ok(())
    }

    /// Selects the storage location matching `preferred_region` (case-insensitive,
    /// preferring lowest `priority` on ties) or falls back to `fallback`.
    pub fn resolve_location(&self, fallback: &str, preferred_region: Option<&str>) -> String {
        if let Some(region) = preferred_region.map(str::trim).filter(|r| !r.is_empty()) {
            let mut matching: Vec<&DistributionReplica> = self
                .replicas
                .iter()
                .filter(|r| r.region.eq_ignore_ascii_case(region))
                .collect();
            matching.sort_by_key(|r| r.priority.unwrap_or(u32::MAX));
            if let Some(replica) = matching.first() {
                return replica.storage_location.clone();
            }
        }
        fallback.to_string()
    }
}
