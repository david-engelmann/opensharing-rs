use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Lockfile (`opensharing.lock`) recording SHA-256 checksums of mounted `AgentSkill` bundles.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Lockfile {
    pub version: u32,
    #[serde(default)]
    pub skills: BTreeMap<String, LockedSkill>,
}

impl Default for Lockfile {
    fn default() -> Self {
        Self {
            version: 1,
            skills: BTreeMap::new(),
        }
    }
}

impl Lockfile {
    /// Canonical map key `<share>.<schema>.<skill>` (lowercase).
    pub fn skill_key(share: &str, schema: &str, name: &str) -> String {
        format!(
            "{}.{}.{}",
            share.to_ascii_lowercase(),
            schema.to_ascii_lowercase(),
            name.to_ascii_lowercase()
        )
    }
}

/// Locked integrity record for one mounted `AgentSkill`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LockedSkill {
    pub share: String,
    pub schema: String,
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub target_dir: String,
    pub mounted_at: String,
    pub bundle_sha256: String,
    pub files: BTreeMap<String, String>,
}

/// Computes a deterministic SHA-256 digest across sorted `<relative_path>:<sha256>\n` entries.
pub fn compute_bundle_sha256(files: &BTreeMap<String, String>) -> String {
    let mut hasher = Sha256::new();
    for (path, digest) in files {
        hasher.update(path.as_bytes());
        hasher.update(b":");
        hasher.update(digest.as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}
