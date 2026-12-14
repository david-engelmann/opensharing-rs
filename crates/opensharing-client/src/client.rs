use crate::cache::CredentialCache;
use crate::cloud_storage::{build_scoped_cloud_store, fetch_cloud_object, list_cloud_objects};
use crate::delta_reader::{
    append_cdf_metadata_columns, batches_to_json_rows, decode_external_dv_slice, decode_inline_dv,
    read_parquet_with_options, resolve_external_dv_location,
    strip_internal_delta_columns_from_batch,
};
use crate::error::ClientError;
use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use chrono::Utc;
use futures::stream::{self, StreamExt};
use opensharing_proto::vcr::{
    scrub_cassette, VcrCassette, VcrInteraction, VcrRequest, VcrResponse,
};
use opensharing_proto::{
    compute_bundle_sha256, parse_ndjson, parse_skill_frontmatter, validate_relative_path,
    AgentSkill, AssetKind, GetShareResponse, ListResponse, LockedSkill, Lockfile, Model,
    ModelVersion, ProtocolErrorResponse, Schema, ScopedObjectList, Share, ShareProfile, Table,
    TableChangeType, TableChangesRequest, TableQueryRequest, TableQueryResponse,
    TemporaryCredentials, TemporaryCredentialsRequest, ValidationError, Volume,
    DEFAULT_DELTA_CAPABILITIES, PARQUET_CAPABILITIES,
};
use percent_encoding::{utf8_percent_encode, AsciiSet, CONTROLS};
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use reqwest::{Client, Method, Response};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tempfile::{NamedTempFile, TempDir};
use url::Url;

const SEGMENT_ENCODE_SET: &AsciiSet = &CONTROLS
    .add(b' ')
    .add(b'"')
    .add(b'#')
    .add(b'%')
    .add(b'/')
    .add(b'?')
    .add(b'\\')
    .add(b'{')
    .add(b'}');

fn encode_segment(seg: &str) -> String {
    utf8_percent_encode(seg, SEGMENT_ENCODE_SET).to_string()
}

fn encode_rel_path(rel: &str) -> String {
    rel.split('/')
        .map(encode_segment)
        .collect::<Vec<_>>()
        .join("/")
}

/// Options controlling [`OpenSharingClient::mount_skill_with_options`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MountOptions {
    pub update_lock: bool,
}

/// Summary returned by [`verify_lockfile`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifyReport {
    pub lockfile_path: String,
    pub verified_skills: usize,
    pub verified_files: usize,
}

/// Schema compatibility result for a single captured VCR interaction.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProtoCheckResult {
    pub interaction: String,
    pub status: u16,
    pub proto_ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Result returned by [`OpenSharingClient::capture_conformance_cassette`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CaptureReport {
    pub out_path: String,
    pub cassette: VcrCassette,
    pub proto_checks: Vec<ProtoCheckResult>,
}

/// Negotiated OpenSharing / Delta Sharing table response format mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ResponseFormatMode {
    #[default]
    Delta,
    Parquet,
}

impl ResponseFormatMode {
    /// Returns the `delta-sharing-capabilities` header value for this mode.
    pub fn capabilities_header(self) -> &'static str {
        match self {
            Self::Delta => DEFAULT_DELTA_CAPABILITIES,
            Self::Parquet => PARQUET_CAPABILITIES,
        }
    }
}

/// Options controlling Arrow/row table & Change Data Feed reads.
#[derive(Debug, Clone)]
pub struct TableReadOptions {
    pub columns: Option<Vec<String>>,
    pub concurrency: usize,
    pub limit: Option<usize>,
    pub strip_internal_columns: bool,
}

impl Default for TableReadOptions {
    fn default() -> Self {
        Self {
            columns: None,
            concurrency: 8,
            limit: None,
            strip_internal_columns: true,
        }
    }
}

/// Zero-copy Arrow [`RecordBatch`]es returned by [`OpenSharingClient::read_table_batches`]
/// and [`OpenSharingClient::read_table_changes_batches`].
#[derive(Debug, Clone)]
pub struct TableBatchesResult {
    pub version: Option<i64>,
    pub response_format: String,
    pub access_mode: String,
    pub file_count: usize,
    pub schema: Option<SchemaRef>,
    pub batches: Vec<RecordBatch>,
}

/// Decoded table rows returned by [`OpenSharingClient::read_table_rows`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableReadResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i64>,
    pub response_format: String,
    pub access_mode: String,
    pub file_count: usize,
    pub rows: Vec<serde_json::Value>,
}

/// Asset-type capability flags discovered on a remote provider.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderCapabilities {
    pub tables: bool,
    pub volumes: bool,
    pub models: bool,
    pub skills: bool,
}

/// Summary returned by [`OpenSharingClient::pull_asset`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullReport {
    pub kind: AssetKind,
    pub share: String,
    pub schema: String,
    pub asset: String,
    pub output_dir: String,
    pub files_downloaded: usize,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_mode: Option<String>,
}

/// Summary returned by [`OpenSharingClient::mount_skill`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MountReport {
    pub skill: AgentSkill,
    pub mounted_dir: String,
    pub lockfile_path: String,
    pub bundle_sha256: String,
    pub files: BTreeMap<String, String>,
    pub lock_verified: bool,
}

/// Structured audit record appended by [`OpenSharingClient::eval_fetch`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EvalAuditEntry {
    pub timestamp: String,
    pub endpoint: String,
    pub share: String,
    pub schema: String,
    pub dataset: String,
    pub kind: AssetKind,
    pub file_count: usize,
    pub total_bytes: u64,
    pub sha256: String,
    pub persistent_cache: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_mode: Option<String>,
}

/// Async client for OpenSharing v2 servers using `.share` credential profiles.
#[derive(Debug, Clone)]
pub struct OpenSharingClient {
    pub profile: ShareProfile,
    http: Client,
    cred_cache: CredentialCache,
}

impl OpenSharingClient {
    /// Builds a client from an in-memory [`ShareProfile`].
    pub fn from_profile(profile: ShareProfile) -> Result<Self, ClientError> {
        profile.validate()?;
        if profile.is_expired(Utc::now()) {
            return Err(ClientError::Validation(ValidationError::ExpiredProfile(
                profile.expiration_time.clone().unwrap_or_default(),
            )));
        }
        let http = Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(60))
            .build()?;
        Ok(Self {
            profile,
            http,
            cred_cache: CredentialCache::default(),
        })
    }

    /// Loads a `.share` profile file from disk and builds a client.
    pub fn from_profile_path(path: &Path) -> Result<Self, ClientError> {
        let profile = ShareProfile::from_path(path)?;
        Self::from_profile(profile)
    }

    /// Overrides the credential cache refresh buffer in seconds.
    pub fn with_refresh_buffer_secs(mut self, secs: u64) -> Self {
        self.cred_cache = CredentialCache::new((secs as i64).saturating_mul(1000));
        self
    }

    /// Clears the in-memory temporary credential cache.
    pub fn clear_credential_cache(&self) {
        self.cred_cache.clear();
    }

    fn api_url(&self, path: &str) -> Result<Url, ClientError> {
        let base = self.profile.normalized_endpoint();
        let rel = path.trim_start_matches('/');
        Ok(Url::parse(&format!("{base}/{rel}"))?)
    }

    async fn send_authed(
        &self,
        method: Method,
        url: Url,
        body: Option<serde_json::Value>,
    ) -> Result<Response, ClientError> {
        self.send_authed_with_headers(method, url, body, HeaderMap::new())
            .await
    }

    async fn send_authed_with_headers(
        &self,
        method: Method,
        url: Url,
        body: Option<serde_json::Value>,
        extra_headers: HeaderMap,
    ) -> Result<Response, ClientError> {
        let mut req = self
            .http
            .request(method, url)
            .header(
                AUTHORIZATION,
                format!("Bearer {}", self.profile.bearer_token),
            )
            .headers(extra_headers);
        if let Some(json_body) = body {
            req = req.json(&json_body);
        }
        let resp = req.send().await?;
        check_api_status(resp).await
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        let url = self.api_url(path)?;
        let resp = self.send_authed(Method::GET, url, None).await?;
        Ok(resp.json::<T>().await?)
    }

    async fn get_paginated<T: DeserializeOwned>(
        &self,
        path: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<T>, ClientError> {
        let mut url = self.api_url(path)?;
        if max_results.is_some() || page_token.is_some() {
            let mut pairs = url.query_pairs_mut();
            if let Some(max) = max_results {
                pairs.append_pair("maxResults", &max.to_string());
            }
            if let Some(token) = page_token {
                pairs.append_pair("pageToken", token);
            }
        }
        let resp = self.send_authed(Method::GET, url, None).await?;
        Ok(resp.json::<ListResponse<T>>().await?)
    }

    async fn collect_all_pages<T, F, Fut>(&self, mut fetch: F) -> Result<Vec<T>, ClientError>
    where
        F: FnMut(Option<String>) -> Fut,
        Fut: std::future::Future<Output = Result<ListResponse<T>, ClientError>>,
    {
        let mut all = Vec::new();
        let mut next_token: Option<String> = None;
        loop {
            let page = fetch(next_token).await?;
            all.extend(page.items);
            match page.next_page_token {
                Some(tok) if !tok.is_empty() => next_token = Some(tok),
                _ => break,
            }
        }
        Ok(all)
    }

    /// Lists shares (single page).
    pub async fn list_shares(
        &self,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<Share>, ClientError> {
        self.get_paginated("shares", max_results, page_token).await
    }

    /// Lists all shares across pages.
    pub async fn list_all_shares(&self) -> Result<Vec<Share>, ClientError> {
        self.collect_all_pages(|tok| async move { self.list_shares(None, tok.as_deref()).await })
            .await
    }

    /// Fetches metadata for a single share.
    pub async fn get_share(&self, share: &str) -> Result<Share, ClientError> {
        let share = encode_segment(share);
        let resp: GetShareResponse = self.get_json(&format!("shares/{share}")).await?;
        Ok(resp.share)
    }

    /// Lists schemas in a share (single page).
    pub async fn list_schemas(
        &self,
        share: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<Schema>, ClientError> {
        let share = encode_segment(share);
        self.get_paginated(&format!("shares/{share}/schemas"), max_results, page_token)
            .await
    }

    /// Lists all schemas in a share across pages.
    pub async fn list_all_schemas(&self, share: &str) -> Result<Vec<Schema>, ClientError> {
        self.collect_all_pages(
            |tok| async move { self.list_schemas(share, None, tok.as_deref()).await },
        )
        .await
    }

    /// Lists all tables across all schemas in a share (single page).
    pub async fn list_all_tables(
        &self,
        share: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<Table>, ClientError> {
        let share = encode_segment(share);
        self.get_paginated(
            &format!("shares/{share}/all-tables"),
            max_results,
            page_token,
        )
        .await
    }

    /// Lists tables in a schema (single page).
    pub async fn list_tables(
        &self,
        share: &str,
        schema: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<Table>, ClientError> {
        let (share, schema) = (encode_segment(share), encode_segment(schema));
        self.get_paginated(
            &format!("shares/{share}/schemas/{schema}/tables"),
            max_results,
            page_token,
        )
        .await
    }

    /// Lists all tables in a schema across pages.
    pub async fn list_all_tables_in_schema(
        &self,
        share: &str,
        schema: &str,
    ) -> Result<Vec<Table>, ClientError> {
        self.collect_all_pages(|tok| async move {
            self.list_tables(share, schema, None, tok.as_deref()).await
        })
        .await
    }

    /// Fetches the current `Delta-Table-Version` of a table.
    pub async fn get_table_version(
        &self,
        share: &str,
        schema: &str,
        table: &str,
    ) -> Result<i64, ClientError> {
        self.get_table_version_at_timestamp(share, schema, table, None)
            .await
    }

    /// Fetches `Delta-Table-Version` at an optional `startingTimestamp` (RFC3339).
    pub async fn get_table_version_at_timestamp(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        starting_timestamp: Option<&str>,
    ) -> Result<i64, ClientError> {
        let (share, schema, table) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(table),
        );
        let mut url = self.api_url(&format!(
            "shares/{share}/schemas/{schema}/tables/{table}/version"
        ))?;
        if let Some(ts) = starting_timestamp {
            url.query_pairs_mut().append_pair("startingTimestamp", ts);
        }
        let resp = self.send_authed(Method::GET, url, None).await?;
        let header = resp
            .headers()
            .get("Delta-Table-Version")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| ClientError::Api {
                status: 500,
                error_code: "MISSING_HEADER".to_string(),
                message: "response missing Delta-Table-Version header".to_string(),
                hint: None,
            })?;
        header.parse::<i64>().map_err(|err| ClientError::Api {
            status: 500,
            error_code: "INVALID_HEADER".to_string(),
            message: format!("invalid Delta-Table-Version header '{header}': {err}"),
            hint: None,
        })
    }

    /// Fetches table `protocol` + `metaData` NDJSON lines (negotiating Delta capabilities).
    pub async fn get_table_metadata(
        &self,
        share: &str,
        schema: &str,
        table: &str,
    ) -> Result<TableQueryResponse, ClientError> {
        self.get_table_metadata_with_mode(share, schema, table, ResponseFormatMode::Delta)
            .await
    }

    /// Fetches table `protocol` + `metaData` NDJSON lines with an explicit [`ResponseFormatMode`].
    pub async fn get_table_metadata_with_mode(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        mode: ResponseFormatMode,
    ) -> Result<TableQueryResponse, ClientError> {
        let (share, schema, table) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(table),
        );
        let url = self.api_url(&format!(
            "shares/{share}/schemas/{schema}/tables/{table}/metadata"
        ))?;
        let mut headers = HeaderMap::new();
        if let Ok(val) = HeaderValue::from_str(mode.capabilities_header()) {
            headers.insert("delta-sharing-capabilities", val);
        }
        let resp = self
            .send_authed_with_headers(Method::GET, url, None, headers)
            .await?;
        let text = resp.text().await?;
        Ok(parse_ndjson(&text)?)
    }

    /// Queries a table using Delta capability negotiation and parses the NDJSON response.
    pub async fn query_table(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableQueryRequest,
    ) -> Result<TableQueryResponse, ClientError> {
        let mode = match request.response_format.as_deref() {
            Some(f) if f.eq_ignore_ascii_case("parquet") => ResponseFormatMode::Parquet,
            _ => ResponseFormatMode::Delta,
        };
        let (mut resp, _) = self
            .query_table_with_mode(share, schema, table, request, mode)
            .await?;
        for file in &mut resp.files {
            if file.url.is_empty() {
                if let Some(resolved) = file.resolve() {
                    file.url = resolved.url;
                    if file.partition_values.is_empty() {
                        file.partition_values = resolved.partition_values;
                    }
                }
            }
        }
        Ok(resp)
    }

    /// Queries a table with an explicit [`ResponseFormatMode`], returning both parsed NDJSON
    /// and the server's `Delta-Table-Version` / negotiated format header.
    pub async fn query_table_with_mode(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableQueryRequest,
        mode: ResponseFormatMode,
    ) -> Result<(TableQueryResponse, Option<i64>), ClientError> {
        let (share, schema, table) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(table),
        );
        let url = self.api_url(&format!(
            "shares/{share}/schemas/{schema}/tables/{table}/query"
        ))?;
        let mut headers = HeaderMap::new();
        if let Ok(val) = HeaderValue::from_str(mode.capabilities_header()) {
            headers.insert("delta-sharing-capabilities", val);
        }
        let body = serde_json::to_value(request)?;
        let resp = self
            .send_authed_with_headers(Method::POST, url, Some(body), headers)
            .await?;
        let version = resp
            .headers()
            .get("Delta-Table-Version")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok());
        let text = resp.text().await?;
        Ok((parse_ndjson(&text)?, version))
    }

    /// Queries a table's Change Data Feed (`GET .../changes`) and parses NDJSON actions.
    pub async fn query_table_changes(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableChangesRequest,
        mode: ResponseFormatMode,
    ) -> Result<TableQueryResponse, ClientError> {
        let (resp, _) = self
            .query_table_changes_with_mode(share, schema, table, request, mode)
            .await?;
        Ok(resp)
    }

    /// Queries a table's Change Data Feed (`GET .../changes`), returning both parsed NDJSON
    /// and the optional `Delta-Table-Version` response header.
    pub async fn query_table_changes_with_mode(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableChangesRequest,
        mode: ResponseFormatMode,
    ) -> Result<(TableQueryResponse, Option<i64>), ClientError> {
        let (share, schema, table) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(table),
        );
        let mut url = self.api_url(&format!(
            "shares/{share}/schemas/{schema}/tables/{table}/changes"
        ))?;
        {
            let mut pairs = url.query_pairs_mut();
            if let Some(v) = request.starting_version {
                pairs.append_pair("startingVersion", &v.to_string());
            }
            if let Some(v) = request.ending_version {
                pairs.append_pair("endingVersion", &v.to_string());
            }
            if let Some(ref ts) = request.starting_timestamp {
                pairs.append_pair("startingTimestamp", ts);
            }
            if let Some(ref ts) = request.ending_timestamp {
                pairs.append_pair("endingTimestamp", ts);
            }
            if let Some(inc) = request.include_historical_metadata {
                pairs.append_pair("includeHistoricalMetadata", &inc.to_string());
            }
        }
        let mut headers = HeaderMap::new();
        if let Ok(val) = HeaderValue::from_str(mode.capabilities_header()) {
            headers.insert("delta-sharing-capabilities", val);
        }
        let resp = self
            .send_authed_with_headers(Method::GET, url, None, headers)
            .await?;
        let version = resp
            .headers()
            .get("Delta-Table-Version")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse::<i64>().ok());
        let text = resp.text().await?;
        Ok((parse_ndjson(&text)?, version))
    }

    async fn fetch_and_decode_resolved_file(
        &self,
        file: &opensharing_proto::ResolvedTableFile,
        table_location: Option<&str>,
        schema_string: &str,
        col_mapping: Option<&str>,
        columns: Option<&[String]>,
    ) -> Result<Vec<RecordBatch>, ClientError> {
        let dv_treemap = match file.deletion_vector {
            Some(ref dv) => match dv.storage_type.as_str() {
                "i" => Some(decode_inline_dv(&dv.path_or_inline_dv)?),
                "p" | "u" => {
                    let dv_loc = resolve_external_dv_location(dv, table_location)?;
                    if dv_loc.starts_with("http://") || dv_loc.starts_with("https://") {
                        let dv_bytes = self.fetch_signed_url(&dv_loc).await?;
                        let size = usize::try_from(dv.size_in_bytes).unwrap_or(0);
                        Some(decode_external_dv_slice(
                            &dv_bytes,
                            dv.offset.unwrap_or(0).max(0) as u64,
                            size,
                        )?)
                    } else {
                        return Err(ClientError::Other(format!(
                            "external deletion vector '{dv_loc}' requires HTTPS URL or dir credentials"
                        )));
                    }
                }
                other => {
                    return Err(ClientError::Other(format!(
                        "unsupported deletionVector storageType '{other}'"
                    )));
                }
            },
            None => None,
        };

        let parquet_bytes = Bytes::from(self.fetch_signed_url(&file.url).await?);
        read_parquet_with_options(
            parquet_bytes,
            dv_treemap.as_ref(),
            schema_string,
            col_mapping,
            &file.partition_values,
            columns,
        )
    }

    fn finalize_batches(
        mut decoded_by_idx: Vec<(usize, Vec<RecordBatch>)>,
        limit: Option<usize>,
    ) -> (Option<SchemaRef>, Vec<RecordBatch>) {
        decoded_by_idx.sort_by_key(|(idx, _)| *idx);
        let mut batches = Vec::new();
        let mut remaining = limit;
        for (_, file_batches) in decoded_by_idx {
            for batch in file_batches {
                if let Some(rem) = remaining {
                    if rem == 0 {
                        break;
                    }
                    if batch.num_rows() > rem {
                        batches.push(batch.slice(0, rem));
                        remaining = Some(0);
                        break;
                    }
                    remaining = Some(rem - batch.num_rows());
                }
                batches.push(batch);
            }
            if remaining == Some(0) {
                break;
            }
        }
        let schema = batches.first().map(|b| b.schema());
        (schema, batches)
    }

    /// Reads and decodes table files concurrently into Arrow [`RecordBatch`]es without converting
    /// to intermediate JSON objects.
    pub async fn read_table_batches(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableQueryRequest,
        mode: ResponseFormatMode,
        options: &TableReadOptions,
    ) -> Result<TableBatchesResult, ClientError> {
        let (query, version) = self
            .query_table_with_mode(share, schema, table, request, mode)
            .await?;
        let schema_string = query.effective_schema_string().to_string();
        let col_mapping = query.column_mapping_mode().map(str::to_string);
        let table_location = query.metadata.location.clone();
        let resolved: Vec<_> = query
            .resolved_files()
            .into_iter()
            .filter(|f| f.change_type != TableChangeType::Remove)
            .collect();
        let file_count = resolved.len();
        let concurrency = options.concurrency.max(1);
        let cols = options.columns.as_deref();
        let strip_internal = options.strip_internal_columns;

        let results: Vec<Result<(usize, Vec<RecordBatch>), ClientError>> =
            stream::iter(resolved.into_iter().enumerate())
                .map(|(idx, file)| {
                    let schema_str = &schema_string;
                    let col_map = col_mapping.as_deref();
                    let tbl_loc = table_location.as_deref();
                    async move {
                        let mut batches = self
                            .fetch_and_decode_resolved_file(
                                &file, tbl_loc, schema_str, col_map, cols,
                            )
                            .await?;
                        if strip_internal {
                            batches = batches
                                .into_iter()
                                .map(|b| strip_internal_delta_columns_from_batch(b, schema_str))
                                .collect::<Result<Vec<_>, _>>()?;
                        }
                        Ok((idx, batches))
                    }
                })
                .buffer_unordered(concurrency)
                .collect()
                .await;

        let mut indexed = Vec::with_capacity(results.len());
        for res in results {
            indexed.push(res?);
        }
        let effective_limit = options
            .limit
            .or_else(|| request.limit_hint.map(|h| h as usize));
        let (arrow_schema, batches) = Self::finalize_batches(indexed, effective_limit);

        Ok(TableBatchesResult {
            version,
            response_format: match mode {
                ResponseFormatMode::Delta => "delta".to_string(),
                ResponseFormatMode::Parquet => "parquet".to_string(),
            },
            access_mode: "url".to_string(),
            file_count,
            schema: arrow_schema,
            batches,
        })
    }

    /// Reads and decodes table rows with custom read options (`columns`, `concurrency`, `limit`).
    pub async fn read_table_rows_with_options(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableQueryRequest,
        mode: ResponseFormatMode,
        options: &TableReadOptions,
    ) -> Result<TableReadResult, ClientError> {
        let batch_res = self
            .read_table_batches(share, schema, table, request, mode, options)
            .await?;
        let rows = batches_to_json_rows(&batch_res.batches)?;
        Ok(TableReadResult {
            version: batch_res.version,
            response_format: batch_res.response_format,
            access_mode: batch_res.access_mode,
            file_count: batch_res.file_count,
            rows,
        })
    }

    /// Reads and decodes table rows (Parquet + Deletion Vectors + Column Mapping) into JSON objects.
    pub async fn read_table_rows(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableQueryRequest,
        mode: ResponseFormatMode,
    ) -> Result<TableReadResult, ClientError> {
        self.read_table_rows_with_options(
            share,
            schema,
            table,
            request,
            mode,
            &TableReadOptions {
                strip_internal_columns: false,
                ..TableReadOptions::default()
            },
        )
        .await
    }

    /// Reads and decodes a table's Change Data Feed (`GET .../changes`) into Arrow [`RecordBatch`]es,
    /// attaching `_change_type`, `_commit_version`, and `_commit_timestamp`.
    pub async fn read_table_changes_batches(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableChangesRequest,
        mode: ResponseFormatMode,
        options: &TableReadOptions,
    ) -> Result<TableBatchesResult, ClientError> {
        let (query, version) = self
            .query_table_changes_with_mode(share, schema, table, request, mode)
            .await?;
        let schema_string = query.effective_schema_string().to_string();
        let col_mapping = query.column_mapping_mode().map(str::to_string);
        let table_location = query.metadata.location.clone();
        let resolved = query.resolved_files();
        let file_count = resolved.len();
        let concurrency = options.concurrency.max(1);
        let req_cols = options.columns.as_deref();
        let strip_internal = options.strip_internal_columns;

        let results: Vec<Result<(usize, Vec<RecordBatch>), ClientError>> =
            stream::iter(resolved.into_iter().enumerate())
                .map(|(idx, file)| {
                    let schema_str = &schema_string;
                    let col_map = col_mapping.as_deref();
                    let tbl_loc = table_location.as_deref();
                    async move {
                        let raw_batches = self
                            .fetch_and_decode_resolved_file(
                                &file, tbl_loc, schema_str, col_map, None,
                            )
                            .await?;
                        let default_ct = match file.change_type {
                            TableChangeType::Add => "insert",
                            TableChangeType::Remove => "delete",
                            TableChangeType::Cdf => "insert",
                        };
                        let mut out = Vec::with_capacity(raw_batches.len());
                        for mut batch in raw_batches {
                            if strip_internal {
                                batch = strip_internal_delta_columns_from_batch(batch, schema_str)?;
                            }
                            let mut cdf_batch = append_cdf_metadata_columns(
                                &batch,
                                default_ct,
                                file.version,
                                file.timestamp,
                            )?;
                            if let Some(cols) = req_cols {
                                let cdf_schema = cdf_batch.schema();
                                let mut indices = Vec::with_capacity(cols.len());
                                for col in cols {
                                    let Some(pos) =
                                        cdf_schema.fields().iter().position(|f| f.name() == col)
                                    else {
                                        let available: Vec<&str> = cdf_schema
                                            .fields()
                                            .iter()
                                            .map(|f| f.name().as_str())
                                            .collect();
                                        return Err(ClientError::Other(format!(
                                            "requested column '{col}' not found (available: {})",
                                            available.join(", ")
                                        )));
                                    };
                                    indices.push(pos);
                                }
                                cdf_batch = cdf_batch.project(&indices).map_err(|err| {
                                    ClientError::Other(format!("column projection error: {err}"))
                                })?;
                            }
                            out.push(cdf_batch);
                        }
                        Ok((idx, out))
                    }
                })
                .buffer_unordered(concurrency)
                .collect()
                .await;

        let mut indexed = Vec::with_capacity(results.len());
        for res in results {
            indexed.push(res?);
        }
        let (arrow_schema, batches) = Self::finalize_batches(indexed, options.limit);

        Ok(TableBatchesResult {
            version,
            response_format: match mode {
                ResponseFormatMode::Delta => "delta".to_string(),
                ResponseFormatMode::Parquet => "parquet".to_string(),
            },
            access_mode: "url".to_string(),
            file_count,
            schema: arrow_schema,
            batches,
        })
    }

    /// Reads and decodes a table's Change Data Feed (`GET .../changes`) into JSON row objects.
    pub async fn read_table_changes_rows(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TableChangesRequest,
        mode: ResponseFormatMode,
        options: &TableReadOptions,
    ) -> Result<TableReadResult, ClientError> {
        let batch_res = self
            .read_table_changes_batches(share, schema, table, request, mode, options)
            .await?;
        let rows = batches_to_json_rows(&batch_res.batches)?;
        Ok(TableReadResult {
            version: batch_res.version,
            response_format: batch_res.response_format,
            access_mode: batch_res.access_mode,
            file_count: batch_res.file_count,
            rows,
        })
    }

    /// Discovers which asset endpoints (`tables`, `volumes`, `models`, `skills`) a provider
    /// supports, treating `404` / `ENDPOINT_NOT_FOUND` on optional AI assets as `false`.
    pub async fn discover_capabilities(
        &self,
        share: &str,
        schema: &str,
    ) -> Result<ProviderCapabilities, ClientError> {
        let tables = probe_optional_list(self.list_tables(share, schema, Some(1), None).await)?;
        let volumes = probe_optional_list(self.list_volumes(share, schema, Some(1), None).await)?;
        let models = probe_optional_list(self.list_models(share, schema, Some(1), None).await)?;
        let skills = probe_optional_list(self.list_skills(share, schema, Some(1), None).await)?;
        Ok(ProviderCapabilities {
            tables,
            volumes,
            models,
            skills,
        })
    }

    /// Vends temporary credentials for a table (cached until expiry buffer).
    pub async fn vend_table_credentials(
        &self,
        share: &str,
        schema: &str,
        table: &str,
        request: &TemporaryCredentialsRequest,
    ) -> Result<TemporaryCredentials, ClientError> {
        let (share_enc, schema_enc, table_enc) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(table),
        );
        self.vend_cached_credentials(
            &format!(
                "table:{}:{}:{}",
                share.to_ascii_lowercase(),
                schema.to_ascii_lowercase(),
                table.to_ascii_lowercase()
            ),
            &format!(
                "shares/{share_enc}/schemas/{schema_enc}/tables/{table_enc}/temporary-table-credentials"
            ),
            request,
        )
        .await
    }

    /// Lists volumes in a schema (single page).
    pub async fn list_volumes(
        &self,
        share: &str,
        schema: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<Volume>, ClientError> {
        let (share, schema) = (encode_segment(share), encode_segment(schema));
        self.get_paginated(
            &format!("shares/{share}/schemas/{schema}/volumes"),
            max_results,
            page_token,
        )
        .await
    }

    /// Lists all volumes in a schema across pages.
    pub async fn list_all_volumes(
        &self,
        share: &str,
        schema: &str,
    ) -> Result<Vec<Volume>, ClientError> {
        self.collect_all_pages(|tok| async move {
            self.list_volumes(share, schema, None, tok.as_deref()).await
        })
        .await
    }

    /// Fetches a volume's metadata.
    pub async fn get_volume(
        &self,
        share: &str,
        schema: &str,
        volume: &str,
    ) -> Result<Volume, ClientError> {
        let (share, schema, volume) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(volume),
        );
        self.get_json(&format!("shares/{share}/schemas/{schema}/volumes/{volume}"))
            .await
    }

    /// Vends temporary credentials for a volume (cached until expiry buffer).
    pub async fn vend_volume_credentials(
        &self,
        share: &str,
        schema: &str,
        volume: &str,
        request: &TemporaryCredentialsRequest,
    ) -> Result<TemporaryCredentials, ClientError> {
        let (share_enc, schema_enc, volume_enc) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(volume),
        );
        self.vend_cached_credentials(
            &format!(
                "volume:{}:{}:{}",
                share.to_ascii_lowercase(),
                schema.to_ascii_lowercase(),
                volume.to_ascii_lowercase()
            ),
            &format!(
                "shares/{share_enc}/schemas/{schema_enc}/volumes/{volume_enc}/temporary-volume-credentials"
            ),
            request,
        )
        .await
    }

    /// Lists ML models in a schema (single page).
    pub async fn list_models(
        &self,
        share: &str,
        schema: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<Model>, ClientError> {
        let (share, schema) = (encode_segment(share), encode_segment(schema));
        self.get_paginated(
            &format!("shares/{share}/schemas/{schema}/models"),
            max_results,
            page_token,
        )
        .await
    }

    /// Lists all ML models in a schema across pages.
    pub async fn list_all_models(
        &self,
        share: &str,
        schema: &str,
    ) -> Result<Vec<Model>, ClientError> {
        self.collect_all_pages(|tok| async move {
            self.list_models(share, schema, None, tok.as_deref()).await
        })
        .await
    }

    /// Fetches metadata for a single ML model.
    pub async fn get_model(
        &self,
        share: &str,
        schema: &str,
        model: &str,
    ) -> Result<Model, ClientError> {
        let (share, schema, model) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(model),
        );
        self.get_json(&format!("shares/{share}/schemas/{schema}/models/{model}"))
            .await
    }

    /// Lists versions of an ML model (single page).
    pub async fn list_model_versions(
        &self,
        share: &str,
        schema: &str,
        model: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<ModelVersion>, ClientError> {
        let (share, schema, model) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(model),
        );
        self.get_paginated(
            &format!("shares/{share}/schemas/{schema}/models/{model}/versions"),
            max_results,
            page_token,
        )
        .await
    }

    /// Fetches metadata for a specific ML model version.
    pub async fn get_model_version(
        &self,
        share: &str,
        schema: &str,
        model: &str,
        version: u64,
    ) -> Result<ModelVersion, ClientError> {
        let (share, schema, model) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(model),
        );
        self.get_json(&format!(
            "shares/{share}/schemas/{schema}/models/{model}/versions/{version}"
        ))
        .await
    }

    /// Vends temporary credentials for a specific `READY` model version (cached until expiry buffer).
    pub async fn vend_model_credentials(
        &self,
        share: &str,
        schema: &str,
        model: &str,
        version: u64,
        request: &TemporaryCredentialsRequest,
    ) -> Result<TemporaryCredentials, ClientError> {
        let (share_enc, schema_enc, model_enc) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(model),
        );
        self.vend_cached_credentials(
            &format!(
                "model:{}:{}:{}:v{version}",
                share.to_ascii_lowercase(),
                schema.to_ascii_lowercase(),
                model.to_ascii_lowercase()
            ),
            &format!(
                "shares/{share_enc}/schemas/{schema_enc}/models/{model_enc}/versions/{version}/temporary-model-credentials"
            ),
            request,
        )
        .await
    }

    /// Lists AgentSkills in a schema (single page).
    pub async fn list_skills(
        &self,
        share: &str,
        schema: &str,
        max_results: Option<usize>,
        page_token: Option<&str>,
    ) -> Result<ListResponse<AgentSkill>, ClientError> {
        let (share, schema) = (encode_segment(share), encode_segment(schema));
        self.get_paginated(
            &format!("shares/{share}/schemas/{schema}/skills"),
            max_results,
            page_token,
        )
        .await
    }

    /// Lists all AgentSkills in a schema across pages.
    pub async fn list_all_skills(
        &self,
        share: &str,
        schema: &str,
    ) -> Result<Vec<AgentSkill>, ClientError> {
        self.collect_all_pages(|tok| async move {
            self.list_skills(share, schema, None, tok.as_deref()).await
        })
        .await
    }

    /// Fetches metadata for a single AgentSkill.
    pub async fn get_skill(
        &self,
        share: &str,
        schema: &str,
        skill: &str,
    ) -> Result<AgentSkill, ClientError> {
        let (share, schema, skill) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(skill),
        );
        let fetched: AgentSkill = self
            .get_json(&format!("shares/{share}/schemas/{schema}/skills/{skill}"))
            .await?;
        fetched.validate()?;
        Ok(fetched)
    }

    /// Vends temporary credentials for an AgentSkill (cached until expiry buffer).
    pub async fn vend_skill_credentials(
        &self,
        share: &str,
        schema: &str,
        skill: &str,
        request: &TemporaryCredentialsRequest,
    ) -> Result<TemporaryCredentials, ClientError> {
        let (share_enc, schema_enc, skill_enc) = (
            encode_segment(share),
            encode_segment(schema),
            encode_segment(skill),
        );
        self.vend_cached_credentials(
            &format!(
                "skill:{}:{}:{}",
                share.to_ascii_lowercase(),
                schema.to_ascii_lowercase(),
                skill.to_ascii_lowercase()
            ),
            &format!(
                "shares/{share_enc}/schemas/{schema_enc}/skills/{skill_enc}/temporary-skill-credentials"
            ),
            request,
        )
        .await
    }

    async fn vend_cached_credentials(
        &self,
        cache_key: &str,
        api_path: &str,
        request: &TemporaryCredentialsRequest,
    ) -> Result<TemporaryCredentials, ClientError> {
        let full_key = match request.preferred_region {
            Some(ref r) => format!("{cache_key}:region:{}", r.to_ascii_lowercase()),
            None => cache_key.to_string(),
        };
        let now_ms = Utc::now().timestamp_millis();
        if let Some(cached) = self.cred_cache.get_valid(&full_key, now_ms) {
            return Ok(cached);
        }

        let url = self.api_url(api_path)?;
        let body = serde_json::to_value(request)?;
        let resp = self.send_authed(Method::POST, url, Some(body)).await?;
        let creds: TemporaryCredentials = resp.json().await?;
        creds.validate()?;
        self.cred_cache.put(full_key, creds.clone());
        Ok(creds)
    }

    /// Lists objects inside a vended scoped storage location (local HTTP or cloud `object_store`).
    pub async fn list_storage_objects(
        &self,
        creds: &TemporaryCredentials,
    ) -> Result<ScopedObjectList, ClientError> {
        self.list_storage_objects_with_location(None, creds).await
    }

    /// Lists objects inside a vended scoped storage location using an explicit `storage_location`
    /// fallback when temporary cloud credentials omit `url`.
    pub async fn list_storage_objects_with_location(
        &self,
        storage_location: Option<&str>,
        creds: &TemporaryCredentials,
    ) -> Result<ScopedObjectList, ClientError> {
        if let Some(ref local) = creds.local_credentials {
            let url = format!("{}/objects", local.endpoint.trim_end_matches('/'));
            let resp = self
                .http
                .get(url)
                .header(AUTHORIZATION, format!("Bearer {}", local.access_token))
                .send()
                .await?;
            let resp = check_api_status(resp).await?;
            return Ok(resp.json::<ScopedObjectList>().await?);
        }

        let location = storage_location.or(creds.url.as_deref()).ok_or_else(|| {
            ClientError::UnsupportedCredentials(
                "cloud credentials require an asset storageLocation or url".to_string(),
            )
        })?;
        let store = build_scoped_cloud_store(location, creds)?;
        list_cloud_objects(store.as_ref(), location).await
    }

    /// Downloads a single file from a vended scoped storage location (local HTTP or cloud `object_store`).
    pub async fn fetch_storage_object(
        &self,
        creds: &TemporaryCredentials,
        rel_path: &str,
    ) -> Result<Vec<u8>, ClientError> {
        self.fetch_storage_object_with_location(None, creds, rel_path)
            .await
    }

    /// Downloads a single file from a vended scoped storage location using an explicit
    /// `storage_location` fallback when temporary cloud credentials omit `url`.
    pub async fn fetch_storage_object_with_location(
        &self,
        storage_location: Option<&str>,
        creds: &TemporaryCredentials,
        rel_path: &str,
    ) -> Result<Vec<u8>, ClientError> {
        validate_relative_path(rel_path)?;
        if let Some(ref local) = creds.local_credentials {
            let encoded_rel = encode_rel_path(rel_path);
            let url = format!(
                "{}/objects/{encoded_rel}",
                local.endpoint.trim_end_matches('/')
            );
            let resp = self
                .http
                .get(url)
                .header(AUTHORIZATION, format!("Bearer {}", local.access_token))
                .send()
                .await?;
            let resp = check_api_status(resp).await?;
            return Ok(resp.bytes().await?.to_vec());
        }

        let location = storage_location.or(creds.url.as_deref()).ok_or_else(|| {
            ClientError::UnsupportedCredentials(
                "cloud credentials require an asset storageLocation or url".to_string(),
            )
        })?;
        let store = build_scoped_cloud_store(location, creds)?;
        fetch_cloud_object(store.as_ref(), rel_path).await
    }

    /// Downloads bytes directly from a pre-signed URL (e.g., from a Table NDJSON `file` action).
    pub async fn fetch_signed_url(&self, url: &str) -> Result<Vec<u8>, ClientError> {
        let resp = self.http.get(url).send().await?;
        let resp = check_api_status(resp).await?;
        Ok(resp.bytes().await?.to_vec())
    }

    /// Downloads any supported asset (`Table`, `Volume`, `Model`, or `AgentSkill`) into `out_dir`.
    pub async fn pull_asset(
        &self,
        share: &str,
        schema: &str,
        asset: &str,
        kind: Option<AssetKind>,
        version: Option<u64>,
        out_dir: &Path,
    ) -> Result<PullReport, ClientError> {
        let resolved_kind = match kind {
            Some(k) => k,
            None => self.detect_asset_kind(share, schema, asset).await?,
        };

        if resolved_kind == AssetKind::Table {
            let mut loc = None;
            if let Ok(tables) = self.list_all_tables_in_schema(share, schema).await {
                loc = tables
                    .into_iter()
                    .find(|t| t.name.eq_ignore_ascii_case(asset))
                    .and_then(|t| t.storage_location);
            }
            let dir_req = TemporaryCredentialsRequest {
                access_modes: Some(vec!["dir".to_string()]),
                ..Default::default()
            };
            match self
                .vend_table_credentials(share, schema, asset, &dir_req)
                .await
            {
                Ok(creds) => {
                    if let Ok(list) = self
                        .list_storage_objects_with_location(loc.as_deref(), &creds)
                        .await
                    {
                        let dest_root = out_dir.join(asset);
                        fs::create_dir_all(&dest_root)?;
                        let mut total_bytes = 0u64;
                        for obj in &list.objects {
                            let bytes = self
                                .fetch_storage_object_with_location(
                                    loc.as_deref(),
                                    &creds,
                                    &obj.path,
                                )
                                .await?;
                            let clean = validate_relative_path(&obj.path)?;
                            let dest = dest_root.join(clean);
                            if let Some(parent) = dest.parent() {
                                fs::create_dir_all(parent)?;
                            }
                            atomic_write_bytes(&dest, &bytes)?;
                            total_bytes += bytes.len() as u64;
                        }
                        return Ok(PullReport {
                            kind: resolved_kind,
                            share: share.to_string(),
                            schema: schema.to_string(),
                            asset: asset.to_string(),
                            output_dir: dest_root.display().to_string(),
                            files_downloaded: list.objects.len(),
                            total_bytes,
                            access_mode: Some("dir".to_string()),
                        });
                    }
                }
                Err(err) if is_credential_fallback_err(&err) => {}
                Err(err) => return Err(err),
            }

            // Fallback to pre-signed URL query mode when temporary credentials are unsupported (e.g., 501)
            let query = self
                .query_table(share, schema, asset, &TableQueryRequest::default())
                .await?;
            let files = query.resolved_files();
            let dest_root = out_dir.join(asset);
            fs::create_dir_all(&dest_root)?;
            let mut total_bytes = 0u64;
            for (idx, file) in files.iter().enumerate() {
                if file.change_type == TableChangeType::Remove {
                    continue;
                }
                let bytes = self.fetch_signed_url(&file.url).await?;
                let fallback_name = format!("part-{idx:05}.parquet");
                let filename = Url::parse(&file.url)
                    .ok()
                    .and_then(|u| {
                        u.path_segments()
                            .and_then(|mut s| s.next_back())
                            .map(str::to_string)
                    })
                    .filter(|s| !s.is_empty() && validate_relative_path(s).is_ok())
                    .unwrap_or(fallback_name);
                let clean = validate_relative_path(&filename)?;
                atomic_write_bytes(&dest_root.join(clean), &bytes)?;
                total_bytes += bytes.len() as u64;
            }
            return Ok(PullReport {
                kind: resolved_kind,
                share: share.to_string(),
                schema: schema.to_string(),
                asset: asset.to_string(),
                output_dir: dest_root.display().to_string(),
                files_downloaded: files.len(),
                total_bytes,
                access_mode: Some("url".to_string()),
            });
        }

        let (storage_loc, creds) = match resolved_kind {
            AssetKind::Table => unreachable!(),
            AssetKind::Volume => {
                let vol = self.get_volume(share, schema, asset).await?;
                let creds = self
                    .vend_volume_credentials(
                        share,
                        schema,
                        asset,
                        &TemporaryCredentialsRequest::default(),
                    )
                    .await?;
                (Some(vol.storage_location), creds)
            }
            AssetKind::Model => {
                let target_ver = match version {
                    Some(v) => v,
                    None => {
                        let page = self
                            .list_model_versions(share, schema, asset, None, None)
                            .await?;
                        page.items.iter().map(|v| v.version).max().ok_or_else(|| {
                            ClientError::AssetNotFound(format!(
                                "{share}.{schema}.{asset} has no versions"
                            ))
                        })?
                    }
                };
                let mv = self
                    .get_model_version(share, schema, asset, target_ver)
                    .await?;
                let creds = self
                    .vend_model_credentials(
                        share,
                        schema,
                        asset,
                        target_ver,
                        &TemporaryCredentialsRequest::default(),
                    )
                    .await?;
                (Some(mv.storage_location), creds)
            }
            AssetKind::Skill => {
                let sk = self.get_skill(share, schema, asset).await?;
                let creds = self
                    .vend_skill_credentials(
                        share,
                        schema,
                        asset,
                        &TemporaryCredentialsRequest::default(),
                    )
                    .await?;
                (Some(sk.storage_location), creds)
            }
        };

        let list = self
            .list_storage_objects_with_location(storage_loc.as_deref(), &creds)
            .await?;
        for obj in &list.objects {
            validate_relative_path(&obj.path)?;
        }

        let dest_root = out_dir.join(asset);
        fs::create_dir_all(&dest_root)?;

        let mut total_bytes = 0u64;
        for obj in &list.objects {
            let bytes = self
                .fetch_storage_object_with_location(storage_loc.as_deref(), &creds, &obj.path)
                .await?;
            let clean = validate_relative_path(&obj.path)?;
            let dest = dest_root.join(clean);
            if let Some(parent) = dest.parent() {
                fs::create_dir_all(parent)?;
            }
            atomic_write_bytes(&dest, &bytes)?;
            total_bytes += bytes.len() as u64;
        }

        Ok(PullReport {
            kind: resolved_kind,
            share: share.to_string(),
            schema: schema.to_string(),
            asset: asset.to_string(),
            output_dir: dest_root.display().to_string(),
            files_downloaded: list.objects.len(),
            total_bytes,
            access_mode: Some("dir".to_string()),
        })
    }

    async fn detect_asset_kind(
        &self,
        share: &str,
        schema: &str,
        asset: &str,
    ) -> Result<AssetKind, ClientError> {
        if self.get_skill(share, schema, asset).await.is_ok() {
            return Ok(AssetKind::Skill);
        }
        if self.get_volume(share, schema, asset).await.is_ok() {
            return Ok(AssetKind::Volume);
        }
        if self.get_model(share, schema, asset).await.is_ok() {
            return Ok(AssetKind::Model);
        }
        if self.get_table_version(share, schema, asset).await.is_ok() {
            return Ok(AssetKind::Table);
        }
        Err(ClientError::AssetNotFound(format!(
            "{share}.{schema}.{asset}"
        )))
    }

    /// Downloads a governed `AgentSkill` bundle, verifies `SKILL.md` frontmatter and
    /// `opensharing.lock` SHA-256 hashes, materializes read-only files atomically into
    /// `target_dir/<skill>`, and updates `lockfile_path`.
    pub async fn mount_skill(
        &self,
        share: &str,
        schema: &str,
        skill: &str,
        target_dir: &Path,
        lockfile_path: &Path,
    ) -> Result<MountReport, ClientError> {
        self.mount_skill_with_options(
            share,
            schema,
            skill,
            target_dir,
            lockfile_path,
            MountOptions::default(),
        )
        .await
    }

    /// Like [`OpenSharingClient::mount_skill`], with [`MountOptions`] (e.g. `update_lock`).
    pub async fn mount_skill_with_options(
        &self,
        share: &str,
        schema: &str,
        skill: &str,
        target_dir: &Path,
        lockfile_path: &Path,
        options: MountOptions,
    ) -> Result<MountReport, ClientError> {
        let skill_meta = self.get_skill(share, schema, skill).await?;
        let creds = self
            .vend_skill_credentials(
                &skill_meta.share,
                &skill_meta.schema,
                &skill_meta.name,
                &TemporaryCredentialsRequest::default(),
            )
            .await?;

        let object_list = self
            .list_storage_objects_with_location(Some(&skill_meta.storage_location), &creds)
            .await?;
        for obj in &object_list.objects {
            validate_relative_path(&obj.path)?;
        }

        fs::create_dir_all(target_dir)?;
        let staging_parent = TempDir::new_in(target_dir)?;
        let staged_skill_dir = staging_parent.path().join(&skill_meta.name);
        fs::create_dir_all(&staged_skill_dir)?;

        let mut file_hashes = BTreeMap::new();
        let mut skill_md_bytes: Option<Vec<u8>> = None;
        for obj in &object_list.objects {
            let clean_rel = validate_relative_path(&obj.path)?;
            let bytes = self
                .fetch_storage_object_with_location(
                    Some(&skill_meta.storage_location),
                    &creds,
                    &obj.path,
                )
                .await?;
            let actual_sha = hex::encode(Sha256::digest(&bytes));
            if !obj.sha256.is_empty() && !obj.sha256.eq_ignore_ascii_case(&actual_sha) {
                return Err(ClientError::IntegrityMismatch {
                    skill: skill_meta.name.clone(),
                    details: format!(
                        "remote digest mismatch for '{}': expected {}, got {actual_sha}",
                        obj.path, obj.sha256
                    ),
                });
            }
            if obj.path == "SKILL.md" {
                skill_md_bytes = Some(bytes.clone());
            }
            let staged_file = staged_skill_dir.join(&clean_rel);
            if let Some(parent) = staged_file.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::write(&staged_file, &bytes)?;
            file_hashes.insert(obj.path.clone(), actual_sha);
        }

        let skill_md_raw = skill_md_bytes.ok_or_else(|| {
            ClientError::Validation(ValidationError::InvalidFrontmatter(
                "skill bundle missing required SKILL.md".to_string(),
            ))
        })?;
        let skill_md_str = std::str::from_utf8(&skill_md_raw).map_err(|err| {
            ClientError::Validation(ValidationError::InvalidFrontmatter(format!(
                "SKILL.md is not valid UTF-8: {err}"
            )))
        })?;
        let frontmatter = parse_skill_frontmatter(skill_md_str)?;
        if !frontmatter.name.eq_ignore_ascii_case(&skill_meta.name) {
            return Err(ClientError::Validation(
                ValidationError::InvalidFrontmatter(format!(
                    "SKILL.md frontmatter name '{}' does not match skill '{}'",
                    frontmatter.name, skill_meta.name
                )),
            ));
        }

        let bundle_sha256 = compute_bundle_sha256(&file_hashes);

        let mut lockfile = if lockfile_path.exists() {
            let raw = fs::read_to_string(lockfile_path)?;
            serde_json::from_str::<Lockfile>(&raw)?
        } else {
            Lockfile::default()
        };

        let lock_key = Lockfile::skill_key(&skill_meta.share, &skill_meta.schema, &skill_meta.name);
        let mut lock_verified = false;
        if let Some(existing) = lockfile.skills.get(&lock_key) {
            let matches = existing.bundle_sha256 == bundle_sha256 && existing.files == file_hashes;
            if !matches && !options.update_lock {
                return Err(ClientError::IntegrityMismatch {
                    skill: lock_key,
                    details: format!(
                        "lockfile SHA-256 mismatch (locked={}, downloaded={bundle_sha256})",
                        existing.bundle_sha256
                    ),
                });
            }
            lock_verified = matches;
        }

        set_files_readonly(&staged_skill_dir)?;

        let final_dir = target_dir.join(&skill_meta.name);
        let backup_dir = staging_parent.path().join("backup_existing");
        let had_existing = final_dir.exists();
        if had_existing {
            fs::rename(&final_dir, &backup_dir)?;
        }
        if let Err(err) = fs::rename(&staged_skill_dir, &final_dir) {
            if had_existing {
                let _ = fs::rename(&backup_dir, &final_dir);
            }
            return Err(err.into());
        }
        if had_existing {
            let _ = make_tree_writable(&backup_dir);
        }

        let mounted_at = Utc::now().to_rfc3339();
        lockfile.skills.insert(
            lock_key,
            LockedSkill {
                share: skill_meta.share.clone(),
                schema: skill_meta.schema.clone(),
                name: skill_meta.name.clone(),
                id: skill_meta.id.clone(),
                target_dir: final_dir.display().to_string(),
                mounted_at,
                bundle_sha256: bundle_sha256.clone(),
                files: file_hashes.clone(),
            },
        );
        let lock_json = serde_json::to_string_pretty(&lockfile)?;
        atomic_write_bytes(lockfile_path, lock_json.as_bytes())?;

        Ok(MountReport {
            skill: skill_meta,
            mounted_dir: final_dir.display().to_string(),
            lockfile_path: lockfile_path.display().to_string(),
            bundle_sha256,
            files: file_hashes,
            lock_verified,
        })
    }

    /// Captures live OpenSharing v2 protocol responses across all 4 asset types in a
    /// fault-tolerant single pass, runs `opensharing-proto` schema checks on each response,
    /// and writes a scrubbed VCR conformance cassette to `out_path`.
    pub async fn capture_conformance_cassette(
        &self,
        share: Option<&str>,
        schema: Option<&str>,
        out_path: &Path,
    ) -> Result<CaptureReport, ClientError> {
        let mut interactions = Vec::new();
        let mut proto_checks = Vec::new();

        let shares_ix = self
            .record_raw("list_shares", Method::GET, "shares", None, None, None)
            .await?;
        let selected_share = share.map(str::to_string).or_else(|| {
            shares_ix.response.body["items"]
                .as_array()
                .and_then(|arr| arr.first())
                .and_then(|item| item["name"].as_str())
                .map(str::to_string)
        });
        push_checked_interaction(&mut interactions, &mut proto_checks, shares_ix);

        if let Some(selected_share) = selected_share {
            let share_enc = encode_segment(&selected_share);

            for (name, path) in [
                ("get_share", format!("shares/{share_enc}")),
                ("list_all_tables", format!("shares/{share_enc}/all-tables")),
            ] {
                let ix = self
                    .record_raw(name, Method::GET, &path, None, None, None)
                    .await?;
                push_checked_interaction(&mut interactions, &mut proto_checks, ix);
            }

            let schemas_ix = self
                .record_raw(
                    "list_schemas",
                    Method::GET,
                    &format!("shares/{share_enc}/schemas"),
                    None,
                    None,
                    None,
                )
                .await?;
            let selected_schema = schema.map(str::to_string).or_else(|| {
                schemas_ix.response.body["items"]
                    .as_array()
                    .and_then(|arr| arr.first())
                    .and_then(|item| item["name"].as_str())
                    .map(str::to_string)
            });
            push_checked_interaction(&mut interactions, &mut proto_checks, schemas_ix);

            if let Some(selected_schema) = selected_schema {
                let schema_enc = encode_segment(&selected_schema);

                // Tables (capture up to 3 tables, including Parquet + Delta capability modes and CDF)
                let tables_ix = self
                    .record_raw(
                        "list_tables",
                        Method::GET,
                        &format!("shares/{share_enc}/schemas/{schema_enc}/tables"),
                        None,
                        None,
                        None,
                    )
                    .await?;
                let table_names: Vec<String> = tables_ix.response.body["items"]
                    .as_array()
                    .map(|arr| {
                        arr.iter()
                            .filter_map(|item| item["name"].as_str().map(str::to_string))
                            .take(3)
                            .collect()
                    })
                    .unwrap_or_default();
                push_checked_interaction(&mut interactions, &mut proto_checks, tables_ix);

                for (idx, tbl) in table_names.into_iter().enumerate() {
                    let suffix = if idx == 0 {
                        String::new()
                    } else {
                        format!(":{tbl}")
                    };
                    let tbl_enc = encode_segment(&tbl);

                    let ver_ix = self
                        .record_raw(
                            &format!("get_table_version{suffix}"),
                            Method::GET,
                            &format!(
                                "shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/version"
                            ),
                            None,
                            None,
                            None,
                        )
                        .await?;
                    push_checked_interaction(&mut interactions, &mut proto_checks, ver_ix);

                    for (ix_name, method, path, body, caps) in [
                        (
                            format!("get_table_metadata{suffix}"),
                            Method::GET,
                            format!("shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/metadata"),
                            None,
                            Some(PARQUET_CAPABILITIES),
                        ),
                        (
                            format!("get_table_metadata_delta{suffix}"),
                            Method::GET,
                            format!("shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/metadata"),
                            None,
                            Some(DEFAULT_DELTA_CAPABILITIES),
                        ),
                        (
                            format!("query_table{suffix}"),
                            Method::POST,
                            format!("shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/query"),
                            Some(serde_json::json!({})),
                            Some(PARQUET_CAPABILITIES),
                        ),
                        (
                            format!("query_table_delta{suffix}"),
                            Method::POST,
                            format!("shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/query"),
                            Some(serde_json::json!({})),
                            Some(DEFAULT_DELTA_CAPABILITIES),
                        ),
                        (
                            format!("query_table_changes{suffix}"),
                            Method::GET,
                            format!("shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/changes?startingVersion=0"),
                            None,
                            Some(DEFAULT_DELTA_CAPABILITIES),
                        ),
                        (
                            format!("vend_table_credentials{suffix}"),
                            Method::POST,
                            format!(
                                "shares/{share_enc}/schemas/{schema_enc}/tables/{tbl_enc}/temporary-table-credentials"
                            ),
                            Some(serde_json::json!({ "accessModes": ["dir"] })),
                            None,
                        ),
                    ] {
                        let ix = self
                            .record_raw(&ix_name, method, &path, body, None, caps)
                            .await?;
                        push_checked_interaction(&mut interactions, &mut proto_checks, ix);
                    }
                }

                // Volumes
                let volumes_ix = self
                    .record_raw(
                        "list_volumes",
                        Method::GET,
                        &format!("shares/{share_enc}/schemas/{schema_enc}/volumes"),
                        None,
                        None,
                        None,
                    )
                    .await?;
                let first_volume = first_item_str(&volumes_ix, "name");
                push_checked_interaction(&mut interactions, &mut proto_checks, volumes_ix);
                if let Some(vol) = first_volume {
                    let vol_enc = encode_segment(&vol);
                    let vol_ix = self
                        .record_raw(
                            "get_volume",
                            Method::GET,
                            &format!("shares/{share_enc}/schemas/{schema_enc}/volumes/{vol_enc}"),
                            None,
                            None,
                            None,
                        )
                        .await?;
                    push_checked_interaction(&mut interactions, &mut proto_checks, vol_ix);
                    let creds_ix = self
                        .record_raw(
                            "vend_volume_credentials",
                            Method::POST,
                            &format!(
                                "shares/{share_enc}/schemas/{schema_enc}/volumes/{vol_enc}/temporary-volume-credentials"
                            ),
                            Some(serde_json::json!({})),
                            None,
                            None,
                        )
                        .await?;
                    push_checked_interaction(&mut interactions, &mut proto_checks, creds_ix);
                }

                // Models & ModelVersions
                let models_ix = self
                    .record_raw(
                        "list_models",
                        Method::GET,
                        &format!("shares/{share_enc}/schemas/{schema_enc}/models"),
                        None,
                        None,
                        None,
                    )
                    .await?;
                let first_model = first_item_str(&models_ix, "name");
                push_checked_interaction(&mut interactions, &mut proto_checks, models_ix);
                if let Some(mdl) = first_model {
                    let mdl_enc = encode_segment(&mdl);
                    let mdl_ix = self
                        .record_raw(
                            "get_model",
                            Method::GET,
                            &format!("shares/{share_enc}/schemas/{schema_enc}/models/{mdl_enc}"),
                            None,
                            None,
                            None,
                        )
                        .await?;
                    push_checked_interaction(&mut interactions, &mut proto_checks, mdl_ix);

                    let vers_ix = self
                        .record_raw(
                            "list_model_versions",
                            Method::GET,
                            &format!(
                                "shares/{share_enc}/schemas/{schema_enc}/models/{mdl_enc}/versions"
                            ),
                            None,
                            None,
                            None,
                        )
                        .await?;
                    let first_ver = vers_ix.response.body["items"]
                        .as_array()
                        .and_then(|arr| arr.first())
                        .and_then(|item| {
                            item["version"]
                                .as_u64()
                                .map(|n| n.to_string())
                                .or_else(|| item["version"].as_str().map(str::to_string))
                        });
                    push_checked_interaction(&mut interactions, &mut proto_checks, vers_ix);

                    if let Some(ver) = first_ver {
                        let ver_ix = self
                            .record_raw(
                                "get_model_version",
                                Method::GET,
                                &format!(
                                    "shares/{share_enc}/schemas/{schema_enc}/models/{mdl_enc}/versions/{ver}"
                                ),
                                None,
                                None,
                                None,
                            )
                            .await?;
                        push_checked_interaction(&mut interactions, &mut proto_checks, ver_ix);
                        let creds_ix = self
                            .record_raw(
                                "vend_model_credentials",
                                Method::POST,
                                &format!(
                                    "shares/{share_enc}/schemas/{schema_enc}/models/{mdl_enc}/versions/{ver}/temporary-model-credentials"
                                ),
                                Some(serde_json::json!({})),
                                None,
                                None,
                            )
                            .await?;
                        push_checked_interaction(&mut interactions, &mut proto_checks, creds_ix);
                    }
                }

                // AgentSkills
                let skills_ix = self
                    .record_raw(
                        "list_skills",
                        Method::GET,
                        &format!("shares/{share_enc}/schemas/{schema_enc}/skills"),
                        None,
                        None,
                        None,
                    )
                    .await?;
                let first_skill = first_item_str(&skills_ix, "name");
                push_checked_interaction(&mut interactions, &mut proto_checks, skills_ix);
                if let Some(sk) = first_skill {
                    let sk_enc = encode_segment(&sk);
                    let sk_ix = self
                        .record_raw(
                            "get_skill",
                            Method::GET,
                            &format!("shares/{share_enc}/schemas/{schema_enc}/skills/{sk_enc}"),
                            None,
                            None,
                            None,
                        )
                        .await?;
                    push_checked_interaction(&mut interactions, &mut proto_checks, sk_ix);
                    let creds_ix = self
                        .record_raw(
                            "vend_skill_credentials",
                            Method::POST,
                            &format!(
                                "shares/{share_enc}/schemas/{schema_enc}/skills/{sk_enc}/temporary-skill-credentials"
                            ),
                            Some(serde_json::json!({})),
                            None,
                            None,
                        )
                        .await?;
                    push_checked_interaction(&mut interactions, &mut proto_checks, creds_ix);
                }
            }
        }

        // Capture error envelope shapes (401 + 404/403)
        let err_401 = self
            .record_raw(
                "error_401",
                Method::GET,
                "shares",
                None,
                Some("invalid-opensharing-probe-token"),
                None,
            )
            .await?;
        push_checked_interaction(&mut interactions, &mut proto_checks, err_401);

        let err_404 = self
            .record_raw(
                "error_404",
                Method::GET,
                "shares/__opensharing_nonexistent_probe__",
                None,
                None,
                None,
            )
            .await?;
        push_checked_interaction(&mut interactions, &mut proto_checks, err_404);

        let cassette = scrub_cassette(&VcrCassette {
            protocol_version: "2.0".to_string(),
            provider: self.profile.normalized_endpoint(),
            recorded_at: Utc::now().to_rfc3339(),
            interactions,
        });
        let json = serde_json::to_string_pretty(&cassette)?;
        atomic_write_bytes(out_path, json.as_bytes())?;
        Ok(CaptureReport {
            out_path: out_path.display().to_string(),
            cassette,
            proto_checks,
        })
    }

    async fn record_raw(
        &self,
        name: &str,
        method: Method,
        api_path: &str,
        body: Option<serde_json::Value>,
        bearer_override: Option<&str>,
        capabilities: Option<&str>,
    ) -> Result<VcrInteraction, ClientError> {
        let url = self.api_url(api_path)?;
        let req_path = url.path().to_string();
        let token = bearer_override.unwrap_or(&self.profile.bearer_token);
        let mut req = self
            .http
            .request(method.clone(), url)
            .header(AUTHORIZATION, format!("Bearer {token}"));
        if let Some(caps) = capabilities {
            req = req.header("delta-sharing-capabilities", caps);
        }
        if let Some(ref json_body) = body {
            req = req.json(json_body);
        }
        let resp = req.send().await?;
        let status = resp.status().as_u16();
        let headers = extract_headers(resp.headers());
        let text = resp.text().await.unwrap_or_default();
        let body_val = if text.trim().is_empty() {
            serde_json::Value::Null
        } else if let Ok(v) = serde_json::from_str(&text) {
            v
        } else {
            serde_json::Value::String(text)
        };
        let mut req_headers =
            BTreeMap::from([("authorization".to_string(), format!("Bearer {token}"))]);
        if let Some(caps) = capabilities {
            req_headers.insert("delta-sharing-capabilities".to_string(), caps.to_string());
        }
        Ok(VcrInteraction {
            name: name.to_string(),
            request: VcrRequest {
                method: method.to_string(),
                path: req_path,
                headers: req_headers,
                body,
            },
            response: VcrResponse {
                status,
                headers,
                body: body_val,
            },
        })
    }

    /// Streams a benchmark/eval dataset (`Table` or `Volume`) strictly in memory with zero
    /// persistent disk cache and appends a structured JSONL audit log entry.
    pub async fn eval_fetch(
        &self,
        share: &str,
        schema: &str,
        dataset: &str,
        kind: Option<AssetKind>,
        audit_log_path: &Path,
    ) -> Result<EvalAuditEntry, ClientError> {
        let resolved_kind = match kind {
            Some(k) => k,
            None => {
                if self.get_table_version(share, schema, dataset).await.is_ok() {
                    AssetKind::Table
                } else if self.get_volume(share, schema, dataset).await.is_ok() {
                    AssetKind::Volume
                } else {
                    return Err(ClientError::AssetNotFound(format!(
                        "{share}.{schema}.{dataset}"
                    )));
                }
            }
        };

        let mut chunks: Vec<(String, Vec<u8>)> = Vec::new();
        let access_mode;
        match resolved_kind {
            AssetKind::Table => {
                let query = self
                    .query_table(share, schema, dataset, &TableQueryRequest::default())
                    .await?;
                access_mode = Some("url".to_string());
                for (idx, file) in query.resolved_files().into_iter().enumerate() {
                    if file.change_type == TableChangeType::Remove {
                        continue;
                    }
                    let data = self.fetch_signed_url(&file.url).await?;
                    let key = if file.id.is_empty() {
                        format!("part-{idx:05}")
                    } else {
                        file.id
                    };
                    chunks.push((key, data));
                }
            }
            AssetKind::Volume => {
                access_mode = Some("dir".to_string());
                let vol = self.get_volume(share, schema, dataset).await?;
                let creds = self
                    .vend_volume_credentials(
                        share,
                        schema,
                        dataset,
                        &TemporaryCredentialsRequest::default(),
                    )
                    .await?;
                let list = self
                    .list_storage_objects_with_location(Some(&vol.storage_location), &creds)
                    .await?;
                for obj in list.objects {
                    let data = self
                        .fetch_storage_object_with_location(
                            Some(&vol.storage_location),
                            &creds,
                            &obj.path,
                        )
                        .await?;
                    chunks.push((obj.path, data));
                }
            }
            other => {
                return Err(ClientError::UnsupportedCredentials(format!(
                    "eval-fetch supports table or volume datasets, got {other:?}"
                )));
            }
        }

        chunks.sort_by(|a, b| a.0.cmp(&b.0));
        let mut hasher = Sha256::new();
        let mut total_bytes = 0u64;
        for (name, bytes) in &chunks {
            hasher.update(name.as_bytes());
            hasher.update(b":");
            hasher.update(bytes);
            total_bytes += bytes.len() as u64;
        }

        let entry = EvalAuditEntry {
            timestamp: Utc::now().to_rfc3339(),
            endpoint: self.profile.normalized_endpoint(),
            share: share.to_string(),
            schema: schema.to_string(),
            dataset: dataset.to_string(),
            kind: resolved_kind,
            file_count: chunks.len(),
            total_bytes,
            sha256: hex::encode(hasher.finalize()),
            persistent_cache: false,
            access_mode,
        };

        if let Some(parent) = audit_log_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
        {
            fs::create_dir_all(parent)?;
        }
        let mut file = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(audit_log_path)?;
        let line = serde_json::to_string(&entry)?;
        writeln!(file, "{line}")?;
        file.flush()?;

        Ok(entry)
    }
}

async fn check_api_status(resp: Response) -> Result<Response, ClientError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.unwrap_or_default();
    if let Ok(err) = serde_json::from_str::<ProtocolErrorResponse>(&body) {
        let hint = err.remediation_hint();
        let code = if err.ds_error_code() != err.error_code {
            format!("{} ({})", err.error_code, err.ds_error_code())
        } else {
            err.error_code
        };
        return Err(ClientError::Api {
            status: status.as_u16(),
            error_code: code,
            message: err.message,
            hint,
        });
    }
    Err(ClientError::Api {
        status: status.as_u16(),
        error_code: "HTTP_ERROR".to_string(),
        message: body,
        hint: None,
    })
}

fn is_credential_fallback_err(err: &ClientError) -> bool {
    match err {
        ClientError::Api {
            status,
            error_code,
            message,
            ..
        } => {
            *status == 501
                || *status == 400
                || error_code.contains("UNSUPPORTED")
                || error_code.contains("NOT_IMPLEMENTED")
                || message.contains("DS_UNSUPPORTED_OPERATION")
        }
        ClientError::UnsupportedCredentials(_) => true,
        _ => false,
    }
}

fn probe_optional_list<T>(res: Result<ListResponse<T>, ClientError>) -> Result<bool, ClientError> {
    match res {
        Ok(_) => Ok(true),
        Err(ClientError::Api {
            status, error_code, ..
        }) if status == 404
            || status == 501
            || error_code.contains("ENDPOINT_NOT_FOUND")
            || error_code.contains("METASTORE_DOES_NOT_EXIST") =>
        {
            Ok(false)
        }
        Err(other) => Err(other),
    }
}

fn atomic_write_bytes(dest: &Path, bytes: &[u8]) -> Result<(), ClientError> {
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;
    let mut tmp = NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.flush()?;
    tmp.persist(dest).map_err(|err| err.error)?;
    Ok(())
}

#[cfg(unix)]
fn set_files_readonly(root: &Path) -> Result<(), ClientError> {
    use std::os::unix::fs::PermissionsExt;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            set_files_readonly(&path)?;
        } else {
            let mut perms = fs::metadata(&path)?.permissions();
            perms.set_mode(0o444);
            fs::set_permissions(&path, perms)?;
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn set_files_readonly(root: &Path) -> Result<(), ClientError> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            set_files_readonly(&path)?;
        } else {
            let mut perms = fs::metadata(&path)?.permissions();
            perms.set_readonly(true);
            fs::set_permissions(&path, perms)?;
        }
    }
    Ok(())
}

#[cfg(unix)]
fn make_tree_writable(root: &Path) -> Result<(), ClientError> {
    use std::os::unix::fs::PermissionsExt;
    let mut dir_perms = fs::metadata(root)?.permissions();
    dir_perms.set_mode(0o755);
    fs::set_permissions(root, dir_perms)?;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            make_tree_writable(&path)?;
        } else {
            let mut perms = fs::metadata(&path)?.permissions();
            perms.set_mode(0o644);
            fs::set_permissions(&path, perms)?;
        }
    }
    Ok(())
}

#[cfg(not(unix))]
fn make_tree_writable(root: &Path) -> Result<(), ClientError> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            make_tree_writable(&path)?;
        } else {
            let mut perms = fs::metadata(&path)?.permissions();
            #[allow(clippy::permissions_set_readonly_false)]
            perms.set_readonly(false);
            fs::set_permissions(&path, perms)?;
        }
    }
    Ok(())
}

/// Parses `<share>.<schema>.<asset>` identifiers used across CLI commands.
pub fn parse_three_part_name(spec: &str) -> Result<(String, String, String), ClientError> {
    let parts: Vec<&str> = spec.split('.').collect();
    if parts.len() != 3 || parts.iter().any(|p| p.trim().is_empty()) {
        return Err(ClientError::Api {
            status: 400,
            error_code: "INVALID_ASSET_NAME".to_string(),
            message: format!("expected '<share>.<schema>.<asset>', got '{spec}'"),
            hint: None,
        });
    }
    Ok((
        parts[0].trim().to_string(),
        parts[1].trim().to_string(),
        parts[2].trim().to_string(),
    ))
}

/// Parses optional `[share[.schema]]` target for `opensharing ls`.
pub fn parse_ls_target(
    target: Option<&str>,
) -> Result<(Option<String>, Option<String>), ClientError> {
    let Some(raw) = target.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok((None, None));
    };
    let parts: Vec<&str> = raw.split('.').collect();
    match parts.as_slice() {
        [share] if !share.trim().is_empty() => Ok((Some(share.trim().to_string()), None)),
        [share, schema] if !share.trim().is_empty() && !schema.trim().is_empty() => Ok((
            Some(share.trim().to_string()),
            Some(schema.trim().to_string()),
        )),
        _ => Err(ClientError::Api {
            status: 400,
            error_code: "INVALID_LS_TARGET".to_string(),
            message: format!("expected '[share[.schema]]', got '{raw}'"),
            hint: None,
        }),
    }
}

/// Helper to keep unused PathBuf import out of clippy warnings if needed.
#[allow(dead_code)]
fn _ensure_pathbuf(_p: PathBuf) {}

fn extract_headers(map: &reqwest::header::HeaderMap) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    for (k, v) in map {
        if let Ok(val) = v.to_str() {
            out.insert(k.as_str().to_string(), val.to_string());
        }
    }
    out
}

fn first_item_str(ix: &VcrInteraction, field: &str) -> Option<String> {
    ix.response.body["items"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|item| item[field].as_str())
        .map(str::to_string)
}

fn push_checked_interaction(
    interactions: &mut Vec<VcrInteraction>,
    checks: &mut Vec<ProtoCheckResult>,
    ix: VcrInteraction,
) {
    let check = check_interaction_proto(&ix);
    checks.push(check);
    interactions.push(ix);
}

fn check_interaction_proto(ix: &VcrInteraction) -> ProtoCheckResult {
    let status = ix.response.status;
    let body = &ix.response.body;

    if status >= 400 {
        let res = serde_json::from_value::<ProtocolErrorResponse>(body.clone());
        return ProtoCheckResult {
            interaction: ix.name.clone(),
            status,
            proto_ok: res.is_ok(),
            note: res.err().map(|e| e.to_string()),
        };
    }

    let base_name = ix.name.split(':').next().unwrap_or(&ix.name);
    let check: Result<(), String> = match base_name {
        "list_shares" => serde_json::from_value::<ListResponse<Share>>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "get_share" => serde_json::from_value::<GetShareResponse>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "list_schemas" => serde_json::from_value::<ListResponse<Schema>>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "list_all_tables" | "list_tables" => {
            serde_json::from_value::<ListResponse<Table>>(body.clone())
                .map(|_| ())
                .map_err(|e| e.to_string())
        }
        "head_table_version" | "get_table_version" => {
            if ix
                .response
                .headers
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case("delta-table-version"))
            {
                Ok(())
            } else {
                Err("missing Delta-Table-Version header".to_string())
            }
        }
        "get_table_metadata"
        | "get_table_metadata_delta"
        | "query_table"
        | "query_table_delta"
        | "query_table_changes" => body
            .as_str()
            .ok_or_else(|| "expected NDJSON string body".to_string())
            .and_then(|s| parse_ndjson(s).map(|_| ()).map_err(|e| e.to_string())),
        "list_volumes" => serde_json::from_value::<ListResponse<Volume>>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "get_volume" => serde_json::from_value::<Volume>(body.clone())
            .map_err(|e| e.to_string())
            .and_then(|v| v.validate().map_err(|e| e.to_string())),
        "list_models" => serde_json::from_value::<ListResponse<Model>>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "get_model" => serde_json::from_value::<Model>(body.clone())
            .map_err(|e| e.to_string())
            .and_then(|m| m.validate().map_err(|e| e.to_string())),
        "list_model_versions" => serde_json::from_value::<ListResponse<ModelVersion>>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "get_model_version" => serde_json::from_value::<ModelVersion>(body.clone())
            .map_err(|e| e.to_string())
            .and_then(|mv| mv.validate().map_err(|e| e.to_string())),
        "list_skills" => serde_json::from_value::<ListResponse<AgentSkill>>(body.clone())
            .map(|_| ())
            .map_err(|e| e.to_string()),
        "get_skill" => serde_json::from_value::<AgentSkill>(body.clone())
            .map_err(|e| e.to_string())
            .and_then(|sk| sk.validate().map_err(|e| e.to_string())),
        "vend_table_credentials"
        | "vend_volume_credentials"
        | "vend_model_credentials"
        | "vend_skill_credentials" => serde_json::from_value::<TemporaryCredentials>(body.clone())
            .map_err(|e| e.to_string())
            .and_then(|c| c.validate().map_err(|e| e.to_string())),
        _ => Ok(()),
    };

    ProtoCheckResult {
        interaction: ix.name.clone(),
        status,
        proto_ok: check.is_ok(),
        note: check.err(),
    }
}

/// Verifies every mounted `AgentSkill` recorded in `lockfile_path` against files on disk
/// without making network calls.
pub fn verify_lockfile(lockfile_path: &Path) -> Result<VerifyReport, ClientError> {
    let raw = fs::read_to_string(lockfile_path)?;
    let lockfile: Lockfile = serde_json::from_str(&raw)?;
    let mut verified_files = 0usize;

    for (key, locked) in &lockfile.skills {
        let target_dir = Path::new(&locked.target_dir);
        if !target_dir.is_dir() {
            return Err(ClientError::IntegrityMismatch {
                skill: key.clone(),
                details: format!(
                    "mounted directory '{}' does not exist",
                    target_dir.display()
                ),
            });
        }
        let mut actual_files = BTreeMap::new();
        collect_disk_hashes(target_dir, target_dir, &mut actual_files)?;

        if actual_files != locked.files {
            return Err(ClientError::IntegrityMismatch {
                skill: key.clone(),
                details: "mounted files on disk do not match opensharing.lock entries".to_string(),
            });
        }
        let actual_bundle = compute_bundle_sha256(&actual_files);
        if actual_bundle != locked.bundle_sha256 {
            return Err(ClientError::IntegrityMismatch {
                skill: key.clone(),
                details: format!(
                    "bundle SHA-256 mismatch (locked={}, disk={actual_bundle})",
                    locked.bundle_sha256
                ),
            });
        }
        verified_files += actual_files.len();
    }

    Ok(VerifyReport {
        lockfile_path: lockfile_path.display().to_string(),
        verified_skills: lockfile.skills.len(),
        verified_files,
    })
}

fn collect_disk_hashes(
    root: &Path,
    dir: &Path,
    out: &mut BTreeMap<String, String>,
) -> Result<(), ClientError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if meta.file_type().is_symlink() {
            return Err(ClientError::IntegrityMismatch {
                skill: root.display().to_string(),
                details: format!(
                    "unexpected symlink '{}' inside mounted skill",
                    path.display()
                ),
            });
        }
        if meta.is_dir() {
            collect_disk_hashes(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|err| std::io::Error::other(err.to_string()))?;
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            validate_relative_path(&rel_str)?;
            let bytes = fs::read(&path)?;
            out.insert(rel_str, hex::encode(Sha256::digest(&bytes)));
        }
    }
    Ok(())
}
