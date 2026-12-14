use crate::storage::{AssetStorage, StorageReadError};
use chrono::DateTime;
use opensharing_proto::{DeletionVectorDescriptor, DeltaMetadata, DeltaProtocol, TableFormatSpec};
use serde::Deserialize;
use std::collections::BTreeMap;

/// Active `add` file entry reconstructed from `_delta_log/<version>.json`.
#[derive(Debug, Clone)]
pub struct DeltaLogAdd {
    pub path: String,
    pub partition_values: BTreeMap<String, String>,
    pub size: u64,
    pub modification_time: Option<i64>,
    pub data_change: bool,
    pub stats: Option<String>,
    pub deletion_vector: Option<DeletionVectorDescriptor>,
}

/// Logical or CDC action entry emitted by a `_delta_log` commit for `GET .../changes`.
#[derive(Debug, Clone)]
pub enum DeltaLogChangeEntry {
    Add {
        version: i64,
        timestamp_ms: Option<i64>,
        add: DeltaLogAdd,
    },
    Remove {
        version: i64,
        timestamp_ms: Option<i64>,
        path: String,
        partition_values: BTreeMap<String, String>,
        size: u64,
        deletion_vector: Option<DeletionVectorDescriptor>,
    },
    Cdf {
        version: i64,
        timestamp_ms: Option<i64>,
        path: String,
        partition_values: BTreeMap<String, String>,
        size: u64,
    },
}

/// Reconstructed snapshot state for a `_delta_log` table at a target version.
#[derive(Debug, Clone)]
pub struct DeltaLogSnapshot {
    pub version: i64,
    pub latest_version: i64,
    pub timestamp_ms: Option<i64>,
    pub protocol: DeltaProtocol,
    pub metadata: DeltaMetadata,
    pub files: Vec<DeltaLogAdd>,
    pub version_timestamps: BTreeMap<i64, i64>,
}

/// Error raised while resolving `_delta_log` commits, versions, or timestamps.
#[derive(Debug, Clone)]
pub enum DeltaLogError {
    InvalidVersion(String),
    TimestampOutOfRange(String),
    Storage(String),
    Parse(String),
}

impl From<StorageReadError> for DeltaLogError {
    fn from(err: StorageReadError) -> Self {
        Self::Storage(format!("{err:?}"))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCommitInfo {
    timestamp: Option<i64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawAdd {
    path: String,
    #[serde(default)]
    partition_values: BTreeMap<String, String>,
    #[serde(default)]
    size: u64,
    modification_time: Option<i64>,
    #[serde(default = "default_true")]
    data_change: bool,
    stats: Option<String>,
    deletion_vector: Option<DeletionVectorDescriptor>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawRemove {
    path: String,
    deletion_timestamp: Option<i64>,
    #[serde(default = "default_true")]
    data_change: bool,
    #[serde(default)]
    size: u64,
    #[serde(default)]
    partition_values: BTreeMap<String, String>,
    deletion_vector: Option<DeletionVectorDescriptor>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawCdc {
    path: String,
    #[serde(default)]
    partition_values: BTreeMap<String, String>,
    #[serde(default)]
    size: u64,
}

fn default_true() -> bool {
    true
}

#[derive(Debug)]
struct ParsedCommit {
    version: i64,
    timestamp_ms: Option<i64>,
    protocol: Option<DeltaProtocol>,
    metadata: Option<DeltaMetadata>,
    adds: Vec<DeltaLogAdd>,
    removes: Vec<RawRemove>,
    cdcs: Vec<RawCdc>,
}

fn parse_commit_version(rel_path: &str) -> Option<i64> {
    let rest = rel_path.strip_prefix("_delta_log/")?;
    if rest.contains('/') {
        return None;
    }
    let stem = rest.strip_suffix(".json")?;
    if stem.is_empty() || !stem.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    stem.parse::<i64>().ok()
}

fn file_key(path: &str, dv: Option<&DeletionVectorDescriptor>) -> (String, String) {
    let dv_id = dv
        .map(|d| {
            format!(
                "{}:{}:{}",
                d.storage_type,
                d.path_or_inline_dv,
                d.offset.unwrap_or(-1)
            )
        })
        .unwrap_or_default();
    (path.to_string(), dv_id)
}

async fn read_all_commits(
    storage: &AssetStorage,
) -> Result<Option<Vec<ParsedCommit>>, DeltaLogError> {
    let entries = storage.list_raw_entries().await?;
    let mut commit_files: Vec<(i64, String)> = entries
        .into_iter()
        .filter_map(|(path, _, _)| parse_commit_version(&path).map(|v| (v, path)))
        .collect();
    if commit_files.is_empty() {
        return Ok(None);
    }
    commit_files.sort_by_key(|(v, _)| *v);

    let mut commits = Vec::with_capacity(commit_files.len());
    for (version, path) in commit_files {
        let bytes = storage.read_object(&path).await?;
        let text = String::from_utf8(bytes)
            .map_err(|err| DeltaLogError::Parse(format!("non-UTF8 commit {path}: {err}")))?;

        let mut timestamp_ms: Option<i64> = None;
        let mut protocol: Option<DeltaProtocol> = None;
        let mut metadata: Option<DeltaMetadata> = None;
        let mut adds = Vec::new();
        let mut removes = Vec::new();
        let mut cdcs = Vec::new();

        for (line_idx, raw_line) in text.lines().enumerate() {
            let trimmed = raw_line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let val: serde_json::Value = serde_json::from_str(trimmed).map_err(|err| {
                DeltaLogError::Parse(format!(
                    "invalid JSON in {path} line {}: {err}",
                    line_idx + 1
                ))
            })?;
            if let Some(ci) = val.get("commitInfo") {
                if let Ok(parsed) = serde_json::from_value::<RawCommitInfo>(ci.clone()) {
                    timestamp_ms = parsed.timestamp.or(timestamp_ms);
                }
            }
            if let Some(p) = val.get("protocol") {
                let parsed: DeltaProtocol = serde_json::from_value(p.clone()).map_err(|err| {
                    DeltaLogError::Parse(format!("invalid protocol action in {path}: {err}"))
                })?;
                protocol = Some(parsed);
            }
            if let Some(m) = val.get("metaData") {
                let parsed: DeltaMetadata = serde_json::from_value(m.clone()).map_err(|err| {
                    DeltaLogError::Parse(format!("invalid metaData action in {path}: {err}"))
                })?;
                metadata = Some(parsed);
            }
            if let Some(a) = val.get("add") {
                let parsed: RawAdd = serde_json::from_value(a.clone()).map_err(|err| {
                    DeltaLogError::Parse(format!("invalid add action in {path}: {err}"))
                })?;
                timestamp_ms = timestamp_ms.or(parsed.modification_time);
                adds.push(DeltaLogAdd {
                    path: parsed.path.trim_start_matches("./").to_string(),
                    partition_values: parsed.partition_values,
                    size: parsed.size,
                    modification_time: parsed.modification_time,
                    data_change: parsed.data_change,
                    stats: parsed.stats,
                    deletion_vector: parsed.deletion_vector,
                });
            }
            if let Some(r) = val.get("remove") {
                let mut parsed: RawRemove = serde_json::from_value(r.clone()).map_err(|err| {
                    DeltaLogError::Parse(format!("invalid remove action in {path}: {err}"))
                })?;
                parsed.path = parsed.path.trim_start_matches("./").to_string();
                timestamp_ms = timestamp_ms.or(parsed.deletion_timestamp);
                removes.push(parsed);
            }
            if let Some(c) = val.get("cdc") {
                let mut parsed: RawCdc = serde_json::from_value(c.clone()).map_err(|err| {
                    DeltaLogError::Parse(format!("invalid cdc action in {path}: {err}"))
                })?;
                parsed.path = parsed.path.trim_start_matches("./").to_string();
                cdcs.push(parsed);
            }
        }

        commits.push(ParsedCommit {
            version,
            timestamp_ms,
            protocol,
            metadata,
            adds,
            removes,
            cdcs,
        });
    }

    Ok(Some(commits))
}

fn build_version_timestamps(commits: &[ParsedCommit]) -> BTreeMap<i64, i64> {
    let mut out = BTreeMap::new();
    for c in commits {
        if let Some(ts) = c.timestamp_ms {
            out.insert(c.version, ts);
        }
    }
    out
}

/// Resolves an RFC3339 timestamp against commit timestamps in a `_delta_log`.
pub fn resolve_commit_version_by_timestamp(
    commits_ts: &BTreeMap<i64, i64>,
    latest_version: i64,
    ts_str: &str,
    latest_before: bool,
) -> Result<i64, DeltaLogError> {
    let target_ms = DateTime::parse_from_rfc3339(ts_str)
        .map_err(|err| {
            DeltaLogError::TimestampOutOfRange(format!(
                "invalid RFC3339 timestamp '{ts_str}': {err}"
            ))
        })?
        .timestamp_millis();
    if commits_ts.is_empty() {
        return Ok(latest_version);
    }
    if latest_before {
        commits_ts
            .iter()
            .rev()
            .find(|(_, ts)| **ts <= target_ms)
            .map(|(v, _)| *v)
            .ok_or_else(|| {
                DeltaLogError::TimestampOutOfRange(format!(
                    "no table version at or before '{ts_str}'"
                ))
            })
    } else {
        Ok(commits_ts
            .iter()
            .find(|(_, ts)| **ts >= target_ms)
            .map(|(v, _)| *v)
            .unwrap_or(latest_version))
    }
}

fn replay_commits_until(
    commits: &[ParsedCommit],
    target_version: i64,
) -> Result<DeltaLogSnapshot, DeltaLogError> {
    let latest_version = commits.last().map(|c| c.version).unwrap_or(0);
    let min_version = commits.first().map(|c| c.version).unwrap_or(0);
    if target_version < min_version || target_version > latest_version {
        return Err(DeltaLogError::InvalidVersion(format!(
            "table version {target_version} is outside available range [{min_version}, {latest_version}]"
        )));
    }

    let mut protocol = DeltaProtocol {
        min_reader_version: 1,
        min_writer_version: Some(2),
        reader_features: Vec::new(),
        writer_features: Vec::new(),
    };
    let mut metadata = DeltaMetadata {
        id: String::new(),
        name: None,
        description: None,
        format: TableFormatSpec {
            provider: "parquet".to_string(),
            options: BTreeMap::new(),
        },
        schema_string: "{\"type\":\"struct\",\"fields\":[]}".to_string(),
        partition_columns: Vec::new(),
        configuration: BTreeMap::new(),
        created_time: None,
    };
    let mut active: BTreeMap<(String, String), DeltaLogAdd> = BTreeMap::new();
    let mut target_ts = None;

    for commit in commits {
        if commit.version > target_version {
            break;
        }
        if let Some(ref p) = commit.protocol {
            protocol = p.clone();
        }
        if let Some(ref m) = commit.metadata {
            metadata = m.clone();
        }
        for rem in &commit.removes {
            if rem.deletion_vector.is_some() {
                active.remove(&file_key(&rem.path, rem.deletion_vector.as_ref()));
            } else {
                active.retain(|(p, _), _| p != &rem.path);
            }
        }
        for add in &commit.adds {
            active.insert(
                file_key(&add.path, add.deletion_vector.as_ref()),
                add.clone(),
            );
        }
        if commit.version == target_version {
            target_ts = commit.timestamp_ms;
        }
    }

    let version_timestamps = build_version_timestamps(commits);
    Ok(DeltaLogSnapshot {
        version: target_version,
        latest_version,
        timestamp_ms: target_ts,
        protocol,
        metadata,
        files: active.into_values().collect(),
        version_timestamps,
    })
}

/// Loads a snapshot of a `_delta_log`-backed table if `_delta_log/*.json` exists in `storage`.
pub async fn load_delta_log_snapshot(
    storage: &AssetStorage,
    requested_version: Option<i64>,
    requested_timestamp: Option<&str>,
    latest_before: bool,
) -> Result<Option<DeltaLogSnapshot>, DeltaLogError> {
    let Some(commits) = read_all_commits(storage).await? else {
        return Ok(None);
    };
    let latest_version = commits.last().map(|c| c.version).unwrap_or(0);
    let ts_map = build_version_timestamps(&commits);

    let effective_version = if let Some(v) = requested_version {
        v
    } else if let Some(ts) = requested_timestamp {
        resolve_commit_version_by_timestamp(&ts_map, latest_version, ts, latest_before)?
    } else {
        latest_version
    };

    replay_commits_until(&commits, effective_version).map(Some)
}

/// Loads `_delta_log` Change Data Feed actions across `[starting_version..=ending_version]`.
pub async fn load_delta_log_changes(
    storage: &AssetStorage,
    starting_version: Option<i64>,
    ending_version: Option<i64>,
    starting_timestamp: Option<&str>,
    ending_timestamp: Option<&str>,
) -> Result<Option<(DeltaLogSnapshot, Vec<DeltaLogChangeEntry>)>, DeltaLogError> {
    let Some(commits) = read_all_commits(storage).await? else {
        return Ok(None);
    };
    let min_version = commits.first().map(|c| c.version).unwrap_or(0);
    let latest_version = commits.last().map(|c| c.version).unwrap_or(0);
    let ts_map = build_version_timestamps(&commits);

    let start_v = if let Some(v) = starting_version {
        v
    } else if let Some(ts) = starting_timestamp {
        resolve_commit_version_by_timestamp(&ts_map, latest_version, ts, false)?
    } else {
        return Err(DeltaLogError::InvalidVersion(
            "startingVersion or startingTimestamp is required".to_string(),
        ));
    };
    let end_v = if let Some(v) = ending_version {
        v
    } else if let Some(ts) = ending_timestamp {
        resolve_commit_version_by_timestamp(&ts_map, latest_version, ts, true)?
    } else {
        latest_version
    };

    if start_v < min_version || end_v < start_v || end_v > latest_version {
        return Err(DeltaLogError::InvalidVersion(format!(
            "invalid change version range [{start_v}, {end_v}] (available [{min_version}, {latest_version}])"
        )));
    }

    let snapshot = replay_commits_until(&commits, end_v)?;
    let mut changes = Vec::new();
    for commit in &commits {
        if commit.version < start_v || commit.version > end_v {
            continue;
        }
        if !commit.cdcs.is_empty() {
            for cdc in &commit.cdcs {
                changes.push(DeltaLogChangeEntry::Cdf {
                    version: commit.version,
                    timestamp_ms: commit.timestamp_ms,
                    path: cdc.path.clone(),
                    partition_values: cdc.partition_values.clone(),
                    size: cdc.size,
                });
            }
        } else {
            for add in &commit.adds {
                if add.data_change {
                    changes.push(DeltaLogChangeEntry::Add {
                        version: commit.version,
                        timestamp_ms: commit.timestamp_ms,
                        add: add.clone(),
                    });
                }
            }
            for rem in &commit.removes {
                if rem.data_change {
                    changes.push(DeltaLogChangeEntry::Remove {
                        version: commit.version,
                        timestamp_ms: commit.timestamp_ms,
                        path: rem.path.clone(),
                        partition_values: rem.partition_values.clone(),
                        size: rem.size,
                        deletion_vector: rem.deletion_vector.clone(),
                    });
                }
            }
        }
    }

    Ok(Some((snapshot, changes)))
}
