use crate::distribution::GlobalDistribution;
use crate::error::ValidationError;
use crate::path::validate_storage_location;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Asset classification supported by OpenSharing v2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AssetKind {
    Table,
    Volume,
    Model,
    Skill,
}

impl AssetKind {
    /// Parses a CLI or query asset kind name case-insensitively.
    pub fn parse(raw: &str) -> Result<Self, ValidationError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "table" | "tables" => Ok(Self::Table),
            "volume" | "volumes" => Ok(Self::Volume),
            "model" | "models" => Ok(Self::Model),
            "skill" | "skills" | "agentskill" | "agent_skill" => Ok(Self::Skill),
            _ => Err(ValidationError::EmptyField("kind")),
        }
    }
}

/// Top-level OpenSharing Share object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Share {
    pub name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_distribution: Option<GlobalDistribution>,
}

/// Envelope returned by `GET /shares/{share}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GetShareResponse {
    pub share: Share,
}

/// Logical namespace inside a Share.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Schema {
    pub name: String,
    pub share: String,
}

/// Tabular storage formats covered by OpenSharing v2 `TABLES.md`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum TableFormat {
    #[default]
    Delta,
    Iceberg,
    Parquet,
}

impl TableFormat {
    /// Returns the provider string used inside NDJSON `metaData.format.provider`.
    pub fn as_provider(self) -> &'static str {
        match self {
            Self::Delta => "parquet",
            Self::Iceberg => "iceberg",
            Self::Parquet => "parquet",
        }
    }
}

/// Shared Table descriptor (`Delta`, `Iceberg`, or `Parquet`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Table {
    pub name: String,
    pub schema: String,
    pub share: String,
    #[serde(default, alias = "share_id", skip_serializing_if = "Option::is_none")]
    pub share_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default)]
    pub format: TableFormat,
    #[serde(default, alias = "location", skip_serializing_if = "Option::is_none")]
    pub storage_location: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub access_modes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_distribution: Option<GlobalDistribution>,
}

impl Table {
    /// Validates required identifiers and optional storage/distribution metadata.
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_non_empty("name", &self.name)?;
        validate_non_empty("schema", &self.schema)?;
        validate_non_empty("share", &self.share)?;
        if let Some(ref loc) = self.storage_location {
            validate_storage_location(loc)?;
        }
        if let Some(ref gd) = self.global_distribution {
            gd.validate()?;
        }
        Ok(())
    }
}

/// Default `delta-sharing-capabilities` header enabling Delta format and modern reader features.
pub const DEFAULT_DELTA_CAPABILITIES: &str = "responseformat=delta;readerfeatures=deletionvectors,columnmapping,timestampntz,v2checkpoint,domainmetadata,incommittimestamp,vacuumprotocolcheck,catalogmanaged,rowtracking";

/// Legacy Parquet-mode `delta-sharing-capabilities` header.
pub const PARQUET_CAPABILITIES: &str = "responseformat=parquet";

/// Parsed `delta-sharing-capabilities` header values.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeltaSharingCapabilities {
    pub response_format: Option<String>,
    pub reader_features: Vec<String>,
}

impl DeltaSharingCapabilities {
    /// Parses a semicolon-separated `delta-sharing-capabilities` header value.
    pub fn parse(header: &str) -> Self {
        let mut caps = Self::default();
        for part in header.split(';') {
            let trimmed = part.trim();
            if let Some((k, v)) = trimmed.split_once('=') {
                let key = k.trim().to_ascii_lowercase();
                let val = v.trim();
                if key == "responseformat" && !val.is_empty() {
                    caps.response_format = Some(val.to_ascii_lowercase());
                } else if key == "readerfeatures" {
                    caps.reader_features = val
                        .split(',')
                        .map(|f| f.trim().to_ascii_lowercase())
                        .filter(|f| !f.is_empty())
                        .collect();
                }
            }
        }
        caps
    }

    /// Returns `true` when `responseformat=delta` is requested or negotiated.
    pub fn wants_delta(&self) -> bool {
        self.response_format.as_deref() == Some("delta")
    }
}

/// Nested Delta protocol action emitted when `responseformat=delta` is active.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaProtocol {
    #[serde(default)]
    pub min_reader_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_writer_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub reader_features: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub writer_features: Vec<String>,
}

/// Protocol line in a table metadata or query NDJSON response.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableProtocol {
    #[serde(default)]
    pub min_reader_version: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_writer_version: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_protocol: Option<DeltaProtocol>,
}

/// Format descriptor inside `TableMetadata`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableFormatSpec {
    pub provider: String,
    #[serde(default)]
    pub options: BTreeMap<String, String>,
}

impl Default for TableFormatSpec {
    fn default() -> Self {
        Self {
            provider: "parquet".to_string(),
            options: BTreeMap::new(),
        }
    }
}

/// Nested Delta metadata payload emitted when `responseformat=delta` is active.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaMetadata {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub format: TableFormatSpec,
    #[serde(default)]
    pub schema_string: String,
    #[serde(default)]
    pub partition_columns: Vec<String>,
    #[serde(default)]
    pub configuration: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_time: Option<i64>,
}

/// Table metadata line in a table metadata or query NDJSON response.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableMetadata {
    #[serde(default)]
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default)]
    pub format: TableFormatSpec,
    #[serde(default)]
    pub schema_string: String,
    #[serde(default)]
    pub partition_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub configuration: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub num_files: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub access_modes: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_metadata: Option<DeltaMetadata>,
}

/// Delta Lake Deletion Vector descriptor (`storageType`, `pathOrInlineDv`, `offset`, `sizeInBytes`, `cardinality`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeletionVectorDescriptor {
    pub storage_type: String,
    pub path_or_inline_dv: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub offset: Option<i64>,
    pub size_in_bytes: i64,
    pub cardinality: i64,
}

/// Delta `add` file action inside `deltaSingleAction`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaAddAction {
    pub path: String,
    #[serde(default)]
    pub partition_values: BTreeMap<String, String>,
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub modification_time: Option<i64>,
    #[serde(default)]
    pub data_change: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deletion_vector: Option<DeletionVectorDescriptor>,
}

/// Delta `remove` file action inside `deltaSingleAction` or CDF stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaRemoveAction {
    pub path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deletion_timestamp: Option<i64>,
    #[serde(default)]
    pub data_change: bool,
    #[serde(default)]
    pub partition_values: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deletion_vector: Option<DeletionVectorDescriptor>,
}

/// Delta `cdf` file action inside `deltaSingleAction` or CDF stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaCdfAction {
    pub path: String,
    #[serde(default)]
    pub partition_values: BTreeMap<String, String>,
    pub size: u64,
}

/// Delta log single action wrapper emitted when `responseformat=delta` is negotiated.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeltaSingleAction {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub add: Option<DeltaAddAction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remove: Option<DeltaRemoveAction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cdf: Option<DeltaCdfAction>,
}

/// Signed file entry in a table query or CDF NDJSON response (supports both Parquet and Delta formats).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableFileAction {
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub id: String,
    #[serde(default)]
    pub partition_values: BTreeMap<String, String>,
    #[serde(default)]
    pub size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expiration_timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delta_single_action: Option<DeltaSingleAction>,
}

/// Logical change type for Change Data Feed actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TableChangeType {
    Add,
    Remove,
    Cdf,
}

/// Normalized file descriptor extracted from either legacy Parquet or `responseformat=delta` lines.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResolvedTableFile {
    pub url: String,
    pub id: String,
    pub partition_values: BTreeMap<String, String>,
    pub size: u64,
    pub deletion_vector: Option<DeletionVectorDescriptor>,
    pub change_type: TableChangeType,
    pub version: Option<i64>,
    pub timestamp: Option<i64>,
}

impl TableFileAction {
    /// Extracts the normalized file URL, partition values, size, and optional deletion vector.
    pub fn resolve(&self) -> Option<ResolvedTableFile> {
        if let Some(ref single) = self.delta_single_action {
            if let Some(ref add) = single.add {
                return Some(ResolvedTableFile {
                    url: add.path.clone(),
                    id: self.id.clone(),
                    partition_values: add.partition_values.clone(),
                    size: add.size,
                    deletion_vector: add.deletion_vector.clone(),
                    change_type: TableChangeType::Add,
                    version: self.version,
                    timestamp: self.timestamp,
                });
            }
            if let Some(ref cdf) = single.cdf {
                return Some(ResolvedTableFile {
                    url: cdf.path.clone(),
                    id: self.id.clone(),
                    partition_values: cdf.partition_values.clone(),
                    size: cdf.size,
                    deletion_vector: None,
                    change_type: TableChangeType::Cdf,
                    version: self.version,
                    timestamp: self.timestamp,
                });
            }
            if let Some(ref rem) = single.remove {
                return Some(ResolvedTableFile {
                    url: rem.path.clone(),
                    id: self.id.clone(),
                    partition_values: rem.partition_values.clone(),
                    size: rem.size.unwrap_or(self.size),
                    deletion_vector: rem.deletion_vector.clone(),
                    change_type: TableChangeType::Remove,
                    version: self.version,
                    timestamp: self.timestamp,
                });
            }
        }
        if !self.url.is_empty() {
            return Some(ResolvedTableFile {
                url: self.url.clone(),
                id: self.id.clone(),
                partition_values: self.partition_values.clone(),
                size: self.size,
                deletion_vector: None,
                change_type: TableChangeType::Add,
                version: self.version,
                timestamp: self.timestamp,
            });
        }
        None
    }
}

/// Optional end-of-stream control line in an NDJSON query response.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EndStreamAction {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub refresh_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_url_expiration_timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status_error_code: Option<u16>,
}

/// Single NDJSON action line emitted by `GET .../metadata`, `POST .../query`, and `GET .../changes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum NdjsonAction {
    Protocol(TableProtocol),
    #[serde(rename = "metaData")]
    MetaData(TableMetadata),
    File(TableFileAction),
    Add(TableFileAction),
    Remove(TableFileAction),
    Cdf(TableFileAction),
    EndStreamAction(EndStreamAction),
}

/// Request body for `POST /shares/{share}/schemas/{schema}/tables/{table}/query`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableQueryRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicate_hints: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub json_predicate_hints: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit_hint: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starting_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ending_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starting_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ending_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_files: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page_token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_historical_metadata: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_format: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_end_stream_action: Option<bool>,
}

/// Query parameters for `GET /shares/{share}/schemas/{schema}/tables/{table}/changes`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableChangesRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starting_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ending_version: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starting_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ending_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_historical_metadata: Option<bool>,
}

/// Parsed representation of a table NDJSON response stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableQueryResponse {
    pub protocol: TableProtocol,
    pub metadata: TableMetadata,
    pub files: Vec<TableFileAction>,
    pub end_stream_action: Option<EndStreamAction>,
}

impl TableQueryResponse {
    /// Returns `schemaString` from either `deltaMetadata` or top-level `metadata`.
    pub fn effective_schema_string(&self) -> &str {
        self.metadata
            .delta_metadata
            .as_ref()
            .map(|m| m.schema_string.as_str())
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.metadata.schema_string)
    }

    /// Returns table `configuration` from either `deltaMetadata` or top-level `metadata`.
    pub fn effective_configuration(&self) -> &BTreeMap<String, String> {
        self.metadata
            .delta_metadata
            .as_ref()
            .filter(|m| !m.configuration.is_empty())
            .map(|m| &m.configuration)
            .unwrap_or(&self.metadata.configuration)
    }

    /// Returns `delta.columnMapping.mode` (`"name"`, `"id"`, etc.) if enabled on this table.
    pub fn column_mapping_mode(&self) -> Option<&str> {
        self.effective_configuration()
            .get("delta.columnMapping.mode")
            .map(String::as_str)
    }

    /// Returns Delta reader features declared in `deltaProtocol.readerFeatures`.
    pub fn reader_features(&self) -> &[String] {
        self.protocol
            .delta_protocol
            .as_ref()
            .map(|p| p.reader_features.as_slice())
            .unwrap_or(&[])
    }

    /// Resolves all file actions into normalized URL + DeletionVector + ChangeType entries.
    pub fn resolved_files(&self) -> Vec<ResolvedTableFile> {
        self.files
            .iter()
            .filter_map(TableFileAction::resolve)
            .collect()
    }
}

/// Parses an OpenSharing `application/x-ndjson` response body into structured actions.
pub fn parse_ndjson(body: &str) -> Result<TableQueryResponse, ValidationError> {
    let mut protocol = None;
    let mut metadata = None;
    let mut files = Vec::new();
    let mut end_stream_action = None;

    for (idx, line) in body.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed).map_err(|err| {
            ValidationError::InvalidProfile(format!("invalid NDJSON line {}: {err}", idx + 1))
        })?;
        let Some(obj) = val.as_object() else {
            return Err(ValidationError::InvalidProfile(format!(
                "invalid NDJSON line {}: expected JSON object",
                idx + 1
            )));
        };
        let is_known = obj.contains_key("protocol")
            || obj.contains_key("metaData")
            || obj.contains_key("file")
            || obj.contains_key("add")
            || obj.contains_key("remove")
            || obj.contains_key("cdf")
            || obj.contains_key("endStreamAction");
        if !is_known {
            continue;
        }
        let action: NdjsonAction = serde_json::from_value(val).map_err(|err| {
            ValidationError::InvalidProfile(format!("invalid NDJSON line {}: {err}", idx + 1))
        })?;
        match action {
            NdjsonAction::Protocol(p) => protocol = Some(p),
            NdjsonAction::MetaData(m) => metadata = Some(m),
            NdjsonAction::File(f) => files.push(f),
            NdjsonAction::Add(mut f) => {
                if let Some(ref mut single) = f.delta_single_action {
                    if single.add.is_none() && !f.url.is_empty() {
                        single.add = Some(DeltaAddAction {
                            path: f.url.clone(),
                            partition_values: f.partition_values.clone(),
                            size: f.size,
                            modification_time: f.timestamp,
                            data_change: true,
                            stats: f.stats.clone(),
                            deletion_vector: None,
                        });
                    }
                }
                files.push(f);
            }
            NdjsonAction::Remove(mut f) => {
                if f.delta_single_action.is_none() && !f.url.is_empty() {
                    f.delta_single_action = Some(DeltaSingleAction {
                        add: None,
                        remove: Some(DeltaRemoveAction {
                            path: f.url.clone(),
                            deletion_timestamp: f.timestamp,
                            data_change: true,
                            partition_values: f.partition_values.clone(),
                            size: Some(f.size),
                            deletion_vector: None,
                        }),
                        cdf: None,
                    });
                }
                files.push(f);
            }
            NdjsonAction::Cdf(mut f) => {
                if f.delta_single_action.is_none() && !f.url.is_empty() {
                    f.delta_single_action = Some(DeltaSingleAction {
                        add: None,
                        remove: None,
                        cdf: Some(DeltaCdfAction {
                            path: f.url.clone(),
                            partition_values: f.partition_values.clone(),
                            size: f.size,
                        }),
                    });
                }
                files.push(f);
            }
            NdjsonAction::EndStreamAction(e) => end_stream_action = Some(e),
        }
    }

    Ok(TableQueryResponse {
        protocol: protocol.ok_or_else(|| {
            ValidationError::InvalidProfile("NDJSON stream missing protocol line".to_string())
        })?,
        metadata: metadata.ok_or_else(|| {
            ValidationError::InvalidProfile("NDJSON stream missing metaData line".to_string())
        })?,
        files,
        end_stream_action,
    })
}

/// Serializes a list of NDJSON actions into newline-delimited JSON.
pub fn serialize_ndjson(actions: &[NdjsonAction]) -> Result<String, serde_json::Error> {
    let mut out = String::new();
    for action in actions {
        out.push_str(&serde_json::to_string(action)?);
        out.push('\n');
    }
    Ok(out)
}

/// Shared Volume asset representing an unstructured/semi-structured file directory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Volume {
    pub name: String,
    pub schema: String,
    pub share: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    pub storage_location: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_distribution: Option<GlobalDistribution>,
}

impl Volume {
    /// Validates required volume fields, `storageLocation`, and optional Global Distribution.
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_non_empty("name", &self.name)?;
        validate_non_empty("schema", &self.schema)?;
        validate_non_empty("share", &self.share)?;
        validate_storage_location(&self.storage_location)?;
        if let Some(ref gd) = self.global_distribution {
            gd.validate()?;
        }
        Ok(())
    }
}

/// Lifecycle status for an ML `ModelVersion`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ModelVersionStatus {
    PendingRegistration,
    FailedRegistration,
    #[default]
    Ready,
}

/// Shared ML Model metadata object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Model {
    pub name: String,
    pub schema: String,
    pub share: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub aliases: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tags: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_distribution: Option<GlobalDistribution>,
}

impl Model {
    /// Validates required model fields and optional Global Distribution.
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_non_empty("name", &self.name)?;
        validate_non_empty("schema", &self.schema)?;
        validate_non_empty("share", &self.share)?;
        if let Some(ref gd) = self.global_distribution {
            gd.validate()?;
        }
        Ok(())
    }
}

/// Shared ML ModelVersion object with lifecycle status and isolated `storageLocation`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelVersion {
    pub model_name: String,
    #[serde(deserialize_with = "deserialize_u64_or_string")]
    pub version: u64,
    pub schema: String,
    pub share: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default)]
    pub status: ModelVersionStatus,
    pub storage_location: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub comment: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_distribution: Option<GlobalDistribution>,
}

impl ModelVersion {
    /// Validates version number, required names, `storageLocation`, and optional Global Distribution.
    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.version == 0 {
            return Err(ValidationError::InvalidModelVersion(
                self.model_name.clone(),
                "version must be >= 1".to_string(),
            ));
        }
        validate_non_empty("modelName", &self.model_name)?;
        validate_non_empty("schema", &self.schema)?;
        validate_non_empty("share", &self.share)?;
        validate_storage_location(&self.storage_location)?;
        if let Some(ref gd) = self.global_distribution {
            gd.validate()?;
        }
        Ok(())
    }
}

/// Shared AgentSkill object (`agentskills.io` `SKILL.md` bundle).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentSkill {
    pub name: String,
    pub schema: String,
    pub share: String,
    pub description: String,
    pub storage_location: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub share_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub license: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub compatibility: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub allowed_tools: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub global_distribution: Option<GlobalDistribution>,
}

impl AgentSkill {
    /// Validates all `AgentSkill` field constraints from OpenSharing `AGENT_SKILLS.md`.
    pub fn validate(&self) -> Result<(), ValidationError> {
        let valid_chars = !self.name.is_empty()
            && self.name.len() <= 64
            && !self.name.starts_with('-')
            && !self.name.ends_with('-')
            && !self.name.contains("--")
            && self
                .name
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !valid_chars {
            return Err(ValidationError::InvalidSkillName(self.name.clone()));
        }
        validate_non_empty("schema", &self.schema)?;
        validate_non_empty("share", &self.share)?;
        validate_non_empty("description", &self.description)?;
        if self.description.chars().count() > 1024 {
            return Err(ValidationError::DescriptionTooLong);
        }
        if let Some(ref c) = self.compatibility {
            if c.chars().count() > 500 {
                return Err(ValidationError::CompatibilityTooLong);
            }
        }
        validate_storage_location(&self.storage_location)?;
        if let Some(ref gd) = self.global_distribution {
            gd.validate()?;
        }
        Ok(())
    }
}

fn deserialize_u64_or_string<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct U64OrStr;
    impl serde::de::Visitor<'_> for U64OrStr {
        type Value = u64;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("u64 integer or numeric string")
        }
        fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<u64, E> {
            Ok(v)
        }
        fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<u64, E> {
            u64::try_from(v).map_err(|_| E::custom(format!("negative version {v}")))
        }
        fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<u64, E> {
            v.trim()
                .parse::<u64>()
                .map_err(|err| E::custom(format!("invalid version string '{v}': {err}")))
        }
    }
    deserializer.deserialize_any(U64OrStr)
}

fn validate_non_empty(field: &'static str, value: &str) -> Result<(), ValidationError> {
    if value.trim().is_empty() {
        return Err(ValidationError::EmptyField(field));
    }
    Ok(())
}

/// Parsed YAML frontmatter header from an `AgentSkill` `SKILL.md` file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillFrontmatter {
    pub name: String,
    pub description: String,
}

/// Validates and extracts `name` and `description` from leading `---` YAML frontmatter in `SKILL.md`.
pub fn parse_skill_frontmatter(markdown: &str) -> Result<SkillFrontmatter, ValidationError> {
    let trimmed = markdown.trim_start_matches('\u{feff}');
    let mut lines = trimmed.lines();
    let Some(first) = lines.next() else {
        return Err(ValidationError::InvalidFrontmatter(
            "SKILL.md is empty".to_string(),
        ));
    };
    if first.trim() != "---" {
        return Err(ValidationError::InvalidFrontmatter(
            "missing opening '---' YAML frontmatter delimiter".to_string(),
        ));
    }

    let mut name: Option<String> = None;
    let mut description: Option<String> = None;
    let mut closed = false;
    for line in lines {
        let l = line.trim();
        if l == "---" {
            closed = true;
            break;
        }
        if l.is_empty() || l.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = l.split_once(':') {
            let key = k.trim();
            let val = v.trim().trim_matches('"').trim_matches('\'').to_string();
            match key {
                "name" if !val.is_empty() => name = Some(val),
                "description" if !val.is_empty() => description = Some(val),
                _ => {}
            }
        }
    }

    if !closed {
        return Err(ValidationError::InvalidFrontmatter(
            "missing closing '---' YAML frontmatter delimiter".to_string(),
        ));
    }
    let name = name.ok_or_else(|| {
        ValidationError::InvalidFrontmatter("frontmatter missing required 'name'".to_string())
    })?;
    let description = description.ok_or_else(|| {
        ValidationError::InvalidFrontmatter(
            "frontmatter missing required 'description'".to_string(),
        )
    })?;
    Ok(SkillFrontmatter { name, description })
}
