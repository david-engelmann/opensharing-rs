use crate::delta_log::{
    load_delta_log_changes, load_delta_log_snapshot, DeltaLogChangeEntry, DeltaLogError,
    DeltaLogSnapshot,
};
use crate::signing::{mint_token, verify_token, ScopedTokenClaims, TokenError};
use crate::state::{
    AppState, HashedRecipient, ModelRecord, ModelVersionRecord, SchemaRecord, ShareRecord,
    SkillRecord, TableRecord, VolumeRecord,
};
use crate::storage::{AssetStorage, StorageReadError};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::header::{AUTHORIZATION, CONTENT_TYPE, HOST};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use opensharing_proto::{
    paginate, AgentSkill, DeltaAddAction, DeltaCdfAction, DeltaMetadata, DeltaProtocol,
    DeltaRemoveAction, DeltaSharingCapabilities, DeltaSingleAction, EndStreamAction,
    GetShareResponse, GlobalDistribution, ListResponse, LocalScopedCredentials, Model,
    ModelVersion, ModelVersionStatus, NdjsonAction, PageParams, ProtocolErrorResponse, Schema,
    ScopedObjectList, Share, Table, TableChangesRequest, TableFormatSpec, TableMetadata,
    TableProtocol, TableQueryRequest, TemporaryCredentials, TemporaryCredentialsRequest, Volume,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use subtle::ConstantTimeEq;
use uuid::Uuid;

const MAX_REQUEST_BODY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Deserialize)]
struct TokenQuery {
    token: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct VersionQuery {
    starting_timestamp: Option<String>,
}

type ApiError = (StatusCode, Json<ProtocolErrorResponse>);

fn api_error(status: StatusCode, code: &str, message: impl Into<String>) -> ApiError {
    (status, Json(ProtocolErrorResponse::new(code, message)))
}

/// Constructs the Axum `Router` serving OpenSharing v2 endpoints and isolated storage routes.
pub fn build_router(state: Arc<AppState>) -> Router {
    let api_routes = Router::new()
        .route("/shares", get(list_shares))
        .route("/shares/{share}", get(get_share))
        .route("/shares/{share}/schemas", get(list_schemas))
        .route("/shares/{share}/all-tables", get(list_all_tables))
        .route("/shares/{share}/schemas/{schema}/tables", get(list_tables))
        .route(
            "/shares/{share}/schemas/{schema}/tables/{table}/version",
            get(get_table_version).head(get_table_version),
        )
        .route(
            "/shares/{share}/schemas/{schema}/tables/{table}/metadata",
            get(get_table_metadata),
        )
        .route(
            "/shares/{share}/schemas/{schema}/tables/{table}/query",
            post(query_table),
        )
        .route(
            "/shares/{share}/schemas/{schema}/tables/{table}/changes",
            get(query_table_changes),
        )
        .route(
            "/shares/{share}/schemas/{schema}/tables/{table}/temporary-table-credentials",
            post(vend_table_credentials),
        )
        .route(
            "/shares/{share}/schemas/{schema}/volumes",
            get(list_volumes),
        )
        .route(
            "/shares/{share}/schemas/{schema}/volumes/{volume}",
            get(get_volume),
        )
        .route(
            "/shares/{share}/schemas/{schema}/volumes/{volume}/temporary-volume-credentials",
            post(vend_volume_credentials),
        )
        .route("/shares/{share}/schemas/{schema}/models", get(list_models))
        .route(
            "/shares/{share}/schemas/{schema}/models/{model}",
            get(get_model),
        )
        .route(
            "/shares/{share}/schemas/{schema}/models/{model}/versions",
            get(list_model_versions),
        )
        .route(
            "/shares/{share}/schemas/{schema}/models/{model}/versions/{version}",
            get(get_model_version),
        )
        .route(
            "/shares/{share}/schemas/{schema}/models/{model}/versions/{version}/temporary-model-credentials",
            post(vend_model_credentials),
        )
        .route("/shares/{share}/schemas/{schema}/skills", get(list_skills))
        .route(
            "/shares/{share}/schemas/{schema}/skills/{skill}",
            get(get_skill),
        )
        .route(
            "/shares/{share}/schemas/{schema}/skills/{skill}/temporary-skill-credentials",
            post(vend_skill_credentials),
        );

    let base_router = if state.prefix == "/" {
        api_routes
    } else {
        Router::new().nest(&state.prefix, api_routes)
    };

    base_router
        .route("/healthz", get(healthz))
        .route("/metrics", get(metrics))
        .route(
            "/_opensharing_storage/{scope_id}/objects",
            get(list_scoped_objects),
        )
        .route(
            "/_opensharing_storage/{scope_id}/objects/{*path}",
            get(get_scoped_object),
        )
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .with_state(state)
}

async fn healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn metrics(State(state): State<Arc<AppState>>) -> Response {
    let mut resp = (StatusCode::OK, state.metrics.render_prometheus()).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"),
    );
    resp
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<&str> {
    let raw = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let mut parts = raw.splitn(2, ' ');
    let scheme = parts.next()?;
    let token = parts.next()?.trim();
    if scheme.eq_ignore_ascii_case("bearer") && !token.is_empty() {
        Some(token)
    } else {
        None
    }
}

fn authenticate_recipient<'a>(
    state: &'a AppState,
    headers: &HeaderMap,
) -> Result<&'a HashedRecipient, ApiError> {
    let Some(token) = extract_bearer_token(headers) else {
        state
            .metrics
            .auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
        return Err(api_error(
            StatusCode::UNAUTHORIZED,
            "UNAUTHENTICATED",
            "missing or malformed bearer token",
        ));
    };
    let incoming_digest: [u8; 32] = Sha256::digest(token.as_bytes()).into();
    let mut matched: Option<&'a HashedRecipient> = None;
    for recipient in &state.recipients {
        if bool::from(recipient.token_sha256.ct_eq(&incoming_digest)) {
            matched = Some(recipient);
        }
    }
    match matched {
        Some(r) => {
            state.metrics.requests_total.fetch_add(1, Ordering::Relaxed);
            Ok(r)
        }
        None => {
            state
                .metrics
                .auth_failures_total
                .fetch_add(1, Ordering::Relaxed);
            Err(api_error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHENTICATED",
                "invalid bearer token",
            ))
        }
    }
}

fn authorize_share<'a>(
    state: &'a AppState,
    headers: &HeaderMap,
    share_name: &str,
) -> Result<&'a ShareRecord, ApiError> {
    let recipient = authenticate_recipient(state, headers)?;
    let allowed = recipient
        .allowed_shares
        .iter()
        .any(|s| s.eq_ignore_ascii_case(share_name));
    if !allowed {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "PERMISSION_DENIED",
            format!(
                "recipient '{}' is not authorized for share '{share_name}'",
                recipient.name
            ),
        ));
    }
    state.find_share(share_name).ok_or_else(|| {
        api_error(
            StatusCode::NOT_FOUND,
            "SHARE_NOT_FOUND",
            format!("share '{share_name}' not found"),
        )
    })
}

fn authorize_schema<'a>(
    state: &'a AppState,
    headers: &HeaderMap,
    share_name: &str,
    schema_name: &str,
) -> Result<(&'a ShareRecord, &'a SchemaRecord), ApiError> {
    let share_rec = authorize_share(state, headers, share_name)?;
    let idx = share_rec
        .schema_index
        .get(&schema_name.to_ascii_lowercase())
        .copied()
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "SCHEMA_NOT_FOUND",
                format!("schema '{schema_name}' not found in share '{share_name}'"),
            )
        })?;
    Ok((share_rec, &share_rec.schemas[idx]))
}

fn find_table<'a>(schema: &'a SchemaRecord, table_name: &str) -> Result<&'a TableRecord, ApiError> {
    let idx = schema
        .table_index
        .get(&table_name.to_ascii_lowercase())
        .copied()
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "TABLE_NOT_FOUND",
                format!("table '{table_name}' not found"),
            )
        })?;
    Ok(&schema.tables[idx])
}

fn find_volume<'a>(
    schema: &'a SchemaRecord,
    volume_name: &str,
) -> Result<&'a VolumeRecord, ApiError> {
    let idx = schema
        .volume_index
        .get(&volume_name.to_ascii_lowercase())
        .copied()
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "VOLUME_NOT_FOUND",
                format!("volume '{volume_name}' not found"),
            )
        })?;
    Ok(&schema.volumes[idx])
}

fn find_model<'a>(schema: &'a SchemaRecord, model_name: &str) -> Result<&'a ModelRecord, ApiError> {
    let idx = schema
        .model_index
        .get(&model_name.to_ascii_lowercase())
        .copied()
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "MODEL_NOT_FOUND",
                format!("model '{model_name}' not found"),
            )
        })?;
    Ok(&schema.models[idx])
}

fn find_model_version(model: &ModelRecord, version: u64) -> Result<&ModelVersionRecord, ApiError> {
    let idx = model.version_index.get(&version).copied().ok_or_else(|| {
        api_error(
            StatusCode::NOT_FOUND,
            "MODEL_VERSION_NOT_FOUND",
            format!("model version '{version}' not found"),
        )
    })?;
    Ok(&model.versions[idx])
}

fn find_skill<'a>(schema: &'a SchemaRecord, skill_name: &str) -> Result<&'a SkillRecord, ApiError> {
    let idx = schema
        .skill_index
        .get(&skill_name.to_ascii_lowercase())
        .copied()
        .ok_or_else(|| {
            api_error(
                StatusCode::NOT_FOUND,
                "SKILL_NOT_FOUND",
                format!("skill '{skill_name}' not found"),
            )
        })?;
    Ok(&schema.skills[idx])
}

fn resolve_base_url(state: &AppState, headers: &HeaderMap) -> String {
    if let Ok(guard) = state.public_base_url.read() {
        if let Some(ref url) = *guard {
            return url.clone();
        }
    }
    if let Some(host) = headers.get(HOST).and_then(|v| v.to_str().ok()) {
        return format!("http://{host}");
    }
    format!("http://127.0.0.1:{}", 8088)
}

fn parse_optional_json<T: Default + serde::de::DeserializeOwned>(
    bytes: &Bytes,
) -> Result<T, ApiError> {
    if bytes.is_empty() {
        return Ok(T::default());
    }
    serde_json::from_slice(bytes)
        .map_err(|err| api_error(StatusCode::BAD_REQUEST, "INVALID_REQUEST", err.to_string()))
}

fn paginate_or_err<T: Clone>(
    items: &[T],
    params: &PageParams,
) -> Result<ListResponse<T>, ApiError> {
    paginate(items, params.max_results, params.page_token.as_deref())
        .map_err(|msg| api_error(StatusCode::BAD_REQUEST, "INVALID_PAGINATION", msg))
}

async fn list_shares(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<Share>>, ApiError> {
    let recipient = authenticate_recipient(&state, &headers)?;
    let visible: Vec<Share> = state
        .shares
        .iter()
        .filter(|s| {
            recipient
                .allowed_shares
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(&s.proto.name))
        })
        .map(|s| s.proto.clone())
        .collect();
    Ok(Json(paginate_or_err(&visible, &page)?))
}

async fn get_share(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(share): Path<String>,
) -> Result<Json<GetShareResponse>, ApiError> {
    let share_rec = authorize_share(&state, &headers, &share)?;
    Ok(Json(GetShareResponse {
        share: share_rec.proto.clone(),
    }))
}

async fn list_schemas(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(share): Path<String>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<Schema>>, ApiError> {
    let share_rec = authorize_share(&state, &headers, &share)?;
    let schemas: Vec<Schema> = share_rec.schemas.iter().map(|s| s.proto.clone()).collect();
    Ok(Json(paginate_or_err(&schemas, &page)?))
}

async fn list_all_tables(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(share): Path<String>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<Table>>, ApiError> {
    let share_rec = authorize_share(&state, &headers, &share)?;
    let tables: Vec<Table> = share_rec
        .schemas
        .iter()
        .flat_map(|s| s.tables.iter().map(|t| t.proto.clone()))
        .collect();
    Ok(Json(paginate_or_err(&tables, &page)?))
}

async fn list_tables(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema)): Path<(String, String)>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<Table>>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let tables: Vec<Table> = schema_rec.tables.iter().map(|t| t.proto.clone()).collect();
    Ok(Json(paginate_or_err(&tables, &page)?))
}

async fn get_table_version(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, table)): Path<(String, String, String)>,
    Query(query): Query<VersionQuery>,
) -> Result<Response, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let table_rec = find_table(schema_rec, &table)?;
    let storage = state
        .storage_scopes
        .get(&table_rec.scope_id)
        .ok_or_else(|| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STORAGE_NOT_FOUND",
                "missing table storage",
            )
        })?;
    let delta_snap = if storage.is_local() {
        load_delta_log_snapshot(storage, None, query.starting_timestamp.as_deref(), false)
            .await
            .map_err(map_delta_log_err)?
    } else {
        None
    };

    let version = if let Some(snap) = delta_snap {
        snap.version
    } else if let Some(ref ts) = query.starting_timestamp {
        resolve_version_by_timestamp(table_rec, ts, false)?
    } else {
        table_rec.version
    };
    let mut resp = StatusCode::OK.into_response();
    if let Ok(val) = HeaderValue::from_str(&version.to_string()) {
        resp.headers_mut().insert("Delta-Table-Version", val);
    }
    Ok(resp)
}

async fn get_table_metadata(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, table)): Path<(String, String, String)>,
) -> Result<Response, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let table_rec = find_table(schema_rec, &table)?;
    let storage = state
        .storage_scopes
        .get(&table_rec.scope_id)
        .ok_or_else(|| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STORAGE_NOT_FOUND",
                "missing table storage",
            )
        })?;
    let wants_delta = headers_want_delta(&headers);
    if storage.is_local() {
        if let Some(snap) = load_delta_log_snapshot(storage, None, None, false)
            .await
            .map_err(map_delta_log_err)?
        {
            let total_size: i64 = snap.files.iter().map(|f| f.size as i64).sum();
            let (protocol, metadata) = build_delta_log_protocol_and_metadata(
                table_rec,
                &snap,
                total_size,
                snap.files.len() as i64,
                wants_delta,
            );
            let actions = vec![
                NdjsonAction::Protocol(protocol),
                NdjsonAction::MetaData(metadata),
            ];
            return ndjson_response(&actions, snap.version, &headers, wants_delta);
        }
    }

    let objects = if storage.is_local() {
        storage.list_objects().await.map_err(|err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STORAGE_ERROR",
                format!("{err:?}"),
            )
        })?
    } else {
        Vec::new()
    };

    let total_size: i64 = objects.iter().map(|o| o.size as i64).sum();
    let (protocol, metadata) = build_table_protocol_and_metadata(
        table_rec,
        table_rec.version,
        total_size,
        objects.len() as i64,
        wants_delta,
    );
    let actions = vec![
        NdjsonAction::Protocol(protocol),
        NdjsonAction::MetaData(metadata),
    ];
    ndjson_response(&actions, table_rec.version, &headers, wants_delta)
}

async fn query_table(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, table)): Path<(String, String, String)>,
    body: Bytes,
) -> Result<Response, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let table_rec = find_table(schema_rec, &table)?;
    state
        .metrics
        .table_queries_total
        .fetch_add(1, Ordering::Relaxed);
    let req: TableQueryRequest = parse_optional_json(&body)?;

    let wants_delta = headers_want_delta(&headers)
        || req
            .response_format
            .as_deref()
            .is_some_and(|f| f.eq_ignore_ascii_case("delta"));
    let base_url = resolve_base_url(&state, &headers);
    let exp_ms = Utc::now().timestamp_millis() + (state.credential_ttl_secs as i64 * 1000);
    let ttl = Duration::from_secs(state.credential_ttl_secs);

    let primary_storage = state
        .storage_scopes
        .get(&table_rec.scope_id)
        .ok_or_else(|| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STORAGE_NOT_FOUND",
                "missing table storage",
            )
        })?;

    if primary_storage.is_local() {
        if let Some(snap) =
            load_delta_log_snapshot(primary_storage, req.version, req.timestamp.as_deref(), true)
                .await
                .map_err(map_delta_log_err)?
        {
            let mut filtered_files = snap.files.clone();
            if let Some(ref hints) = req.json_predicate_hints {
                filtered_files.retain(|f| {
                    let mut merged =
                        partition_values_from_path(&f.path, &snap.metadata.partition_columns);
                    for (k, v) in &f.partition_values {
                        merged.insert(k.clone(), v.clone());
                    }
                    matches_json_predicate_hints(hints, &merged)
                });
            }

            let total_size: i64 = filtered_files.iter().map(|f| f.size as i64).sum();
            let num_files = filtered_files.len() as i64;
            let paged = paginate(&filtered_files, req.max_files, req.page_token.as_deref())
                .map_err(|msg| api_error(StatusCode::BAD_REQUEST, "INVALID_PAGINATION", msg))?;

            let claims = ScopedTokenClaims {
                scope_id: table_rec.scope_id.clone(),
                share: table_rec.proto.share.clone(),
                schema: table_rec.proto.schema.clone(),
                asset: table_rec.proto.name.clone(),
                kind: "table".to_string(),
                exp_ms,
                nonce: Uuid::new_v4().to_string(),
            };
            let signed_token = mint_token(&state.signing_secret, &claims).map_err(|err| {
                api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "SIGNING_ERROR",
                    err.to_string(),
                )
            })?;

            let (protocol, metadata) = build_delta_log_protocol_and_metadata(
                table_rec,
                &snap,
                total_size,
                num_files,
                wants_delta,
            );
            let mut actions = vec![
                NdjsonAction::Protocol(protocol),
                NdjsonAction::MetaData(metadata),
            ];

            for f in &paged.items {
                let file_url = if let Some(presigned) =
                    primary_storage.presign_object_url(&f.path, ttl).await
                {
                    presigned
                } else {
                    format!(
                        "{base_url}/_opensharing_storage/{}/objects/{}?token={signed_token}",
                        table_rec.scope_id, f.path
                    )
                };
                let file_id = hex::encode(Sha256::digest(
                    format!("{}:{:?}", f.path, f.deletion_vector).as_bytes(),
                ));
                if wants_delta {
                    actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                        url: String::new(),
                        id: file_id,
                        partition_values: f.partition_values.clone(),
                        size: f.size,
                        stats: None,
                        version: Some(snap.version),
                        timestamp: snap.timestamp_ms,
                        expiration_timestamp: Some(exp_ms),
                        delta_single_action: Some(DeltaSingleAction {
                            add: Some(DeltaAddAction {
                                path: file_url,
                                partition_values: f.partition_values.clone(),
                                size: f.size,
                                modification_time: f.modification_time,
                                data_change: f.data_change,
                                stats: f.stats.clone(),
                                deletion_vector: f.deletion_vector.clone(),
                            }),
                            remove: None,
                            cdf: None,
                        }),
                    }));
                } else {
                    actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                        url: file_url,
                        id: file_id,
                        partition_values: f.partition_values.clone(),
                        size: f.size,
                        stats: f.stats.clone(),
                        version: Some(snap.version),
                        timestamp: snap.timestamp_ms,
                        expiration_timestamp: Some(exp_ms),
                        delta_single_action: None,
                    }));
                }
            }

            if req.include_end_stream_action == Some(true) || paged.next_page_token.is_some() {
                actions.push(NdjsonAction::EndStreamAction(EndStreamAction {
                    refresh_token: None,
                    next_page_token: paged.next_page_token,
                    min_url_expiration_timestamp: Some(exp_ms),
                    error_message: None,
                    http_status_error_code: None,
                }));
            }

            return ndjson_response(&actions, snap.version, &headers, wants_delta);
        }
    }

    let effective_version = if let Some(v) = req.version {
        v
    } else if let Some(ref ts) = req.timestamp {
        resolve_version_by_timestamp(table_rec, ts, true)?
    } else {
        table_rec.version
    };
    if effective_version <= 0 || effective_version > table_rec.version {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "INVALID_TABLE_VERSION",
            format!("table version {effective_version} is unavailable"),
        ));
    }

    let effective_scope = table_rec
        .version_scopes
        .get(&effective_version)
        .unwrap_or(&table_rec.scope_id);
    let storage = state.storage_scopes.get(effective_scope).ok_or_else(|| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "STORAGE_NOT_FOUND",
            "missing table storage",
        )
    })?;
    let mut objects = storage.list_objects().await.map_err(|err| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "STORAGE_ERROR",
            format!("{err:?}"),
        )
    })?;

    if let Some(ref hints) = req.json_predicate_hints {
        objects.retain(|obj| {
            let part_vals = partition_values_from_path(&obj.path, &table_rec.partition_columns);
            matches_json_predicate_hints(hints, &part_vals)
        });
    }

    let paged = paginate(&objects, req.max_files, req.page_token.as_deref())
        .map_err(|msg| api_error(StatusCode::BAD_REQUEST, "INVALID_PAGINATION", msg))?;

    let claims = ScopedTokenClaims {
        scope_id: effective_scope.clone(),
        share: table_rec.proto.share.clone(),
        schema: table_rec.proto.schema.clone(),
        asset: table_rec.proto.name.clone(),
        kind: "table".to_string(),
        exp_ms,
        nonce: Uuid::new_v4().to_string(),
    };
    let signed_token = mint_token(&state.signing_secret, &claims).map_err(|err| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "SIGNING_ERROR",
            err.to_string(),
        )
    })?;

    let total_size: i64 = objects.iter().map(|o| o.size as i64).sum();
    let (protocol, metadata) = build_table_protocol_and_metadata(
        table_rec,
        effective_version,
        total_size,
        objects.len() as i64,
        wants_delta,
    );
    let mut actions = vec![
        NdjsonAction::Protocol(protocol),
        NdjsonAction::MetaData(metadata),
    ];

    for obj in &paged.items {
        let file_url = if let Some(presigned) = storage.presign_object_url(&obj.path, ttl).await {
            presigned
        } else {
            format!(
                "{base_url}/_opensharing_storage/{effective_scope}/objects/{}?token={signed_token}",
                obj.path
            )
        };
        let part_vals = partition_values_from_path(&obj.path, &table_rec.partition_columns);
        if wants_delta {
            actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                url: String::new(),
                id: obj.sha256.clone(),
                partition_values: part_vals.clone(),
                size: obj.size,
                stats: None,
                version: Some(effective_version),
                timestamp: None,
                expiration_timestamp: Some(exp_ms),
                delta_single_action: Some(DeltaSingleAction {
                    add: Some(DeltaAddAction {
                        path: file_url,
                        partition_values: part_vals,
                        size: obj.size,
                        modification_time: Some(Utc::now().timestamp_millis()),
                        data_change: true,
                        stats: None,
                        deletion_vector: None,
                    }),
                    remove: None,
                    cdf: None,
                }),
            }));
        } else {
            actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                url: file_url,
                id: obj.sha256.clone(),
                partition_values: part_vals,
                size: obj.size,
                stats: None,
                version: Some(effective_version),
                timestamp: None,
                expiration_timestamp: Some(exp_ms),
                delta_single_action: None,
            }));
        }
    }

    if req.include_end_stream_action == Some(true) || paged.next_page_token.is_some() {
        actions.push(NdjsonAction::EndStreamAction(EndStreamAction {
            refresh_token: None,
            next_page_token: paged.next_page_token,
            min_url_expiration_timestamp: Some(exp_ms),
            error_message: None,
            http_status_error_code: None,
        }));
    }

    ndjson_response(&actions, effective_version, &headers, wants_delta)
}

async fn query_table_changes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, table)): Path<(String, String, String)>,
    Query(req): Query<TableChangesRequest>,
) -> Result<Response, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let table_rec = find_table(schema_rec, &table)?;
    state
        .metrics
        .table_changes_total
        .fetch_add(1, Ordering::Relaxed);

    let wants_delta = headers_want_delta(&headers);
    let base_url = resolve_base_url(&state, &headers);
    let exp_ms = Utc::now().timestamp_millis() + (state.credential_ttl_secs as i64 * 1000);
    let ttl = Duration::from_secs(state.credential_ttl_secs);

    let storage = state
        .storage_scopes
        .get(&table_rec.scope_id)
        .ok_or_else(|| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "STORAGE_NOT_FOUND",
                "missing table storage",
            )
        })?;

    if storage.is_local() {
        if let Some((snap, changes)) = load_delta_log_changes(
            storage,
            req.starting_version,
            req.ending_version,
            req.starting_timestamp.as_deref(),
            req.ending_timestamp.as_deref(),
        )
        .await
        .map_err(map_delta_log_err)?
        {
            let total_size: i64 = snap.files.iter().map(|f| f.size as i64).sum();
            let (protocol, metadata) = build_delta_log_protocol_and_metadata(
                table_rec,
                &snap,
                total_size,
                snap.files.len() as i64,
                wants_delta,
            );
            let mut actions = vec![
                NdjsonAction::Protocol(protocol),
                NdjsonAction::MetaData(metadata),
            ];

            let claims = ScopedTokenClaims {
                scope_id: table_rec.scope_id.clone(),
                share: table_rec.proto.share.clone(),
                schema: table_rec.proto.schema.clone(),
                asset: table_rec.proto.name.clone(),
                kind: "table".to_string(),
                exp_ms,
                nonce: Uuid::new_v4().to_string(),
            };
            let signed_token = mint_token(&state.signing_secret, &claims).map_err(|err| {
                api_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "SIGNING_ERROR",
                    err.to_string(),
                )
            })?;

            for entry in changes {
                match entry {
                    DeltaLogChangeEntry::Cdf {
                        version,
                        timestamp_ms,
                        path,
                        partition_values,
                        size,
                    } => {
                        let file_url = resolve_table_object_url(
                            storage,
                            &base_url,
                            &table_rec.scope_id,
                            &signed_token,
                            &path,
                            ttl,
                        )
                        .await;
                        let id = hex::encode(Sha256::digest(path.as_bytes()));
                        if wants_delta {
                            actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                                url: String::new(),
                                id,
                                partition_values: partition_values.clone(),
                                size,
                                stats: None,
                                version: Some(version),
                                timestamp: timestamp_ms,
                                expiration_timestamp: Some(exp_ms),
                                delta_single_action: Some(DeltaSingleAction {
                                    add: None,
                                    remove: None,
                                    cdf: Some(DeltaCdfAction {
                                        path: file_url,
                                        partition_values,
                                        size,
                                    }),
                                }),
                            }));
                        } else {
                            actions.push(NdjsonAction::Cdf(opensharing_proto::TableFileAction {
                                url: file_url,
                                id,
                                partition_values,
                                size,
                                stats: None,
                                version: Some(version),
                                timestamp: timestamp_ms,
                                expiration_timestamp: Some(exp_ms),
                                delta_single_action: None,
                            }));
                        }
                    }
                    DeltaLogChangeEntry::Add {
                        version,
                        timestamp_ms,
                        add,
                    } => {
                        let file_url = resolve_table_object_url(
                            storage,
                            &base_url,
                            &table_rec.scope_id,
                            &signed_token,
                            &add.path,
                            ttl,
                        )
                        .await;
                        let id = hex::encode(Sha256::digest(
                            format!("add:{}:{version}", add.path).as_bytes(),
                        ));
                        if wants_delta {
                            actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                                url: String::new(),
                                id,
                                partition_values: add.partition_values.clone(),
                                size: add.size,
                                stats: None,
                                version: Some(version),
                                timestamp: timestamp_ms,
                                expiration_timestamp: Some(exp_ms),
                                delta_single_action: Some(DeltaSingleAction {
                                    add: Some(DeltaAddAction {
                                        path: file_url,
                                        partition_values: add.partition_values,
                                        size: add.size,
                                        modification_time: add.modification_time,
                                        data_change: add.data_change,
                                        stats: add.stats,
                                        deletion_vector: add.deletion_vector,
                                    }),
                                    remove: None,
                                    cdf: None,
                                }),
                            }));
                        } else {
                            actions.push(NdjsonAction::Add(opensharing_proto::TableFileAction {
                                url: file_url,
                                id,
                                partition_values: add.partition_values,
                                size: add.size,
                                stats: add.stats,
                                version: Some(version),
                                timestamp: timestamp_ms,
                                expiration_timestamp: Some(exp_ms),
                                delta_single_action: None,
                            }));
                        }
                    }
                    DeltaLogChangeEntry::Remove {
                        version,
                        timestamp_ms,
                        path,
                        partition_values,
                        size,
                        deletion_vector,
                    } => {
                        let file_url = resolve_table_object_url(
                            storage,
                            &base_url,
                            &table_rec.scope_id,
                            &signed_token,
                            &path,
                            ttl,
                        )
                        .await;
                        let id =
                            hex::encode(Sha256::digest(format!("rem:{path}:{version}").as_bytes()));
                        if wants_delta {
                            actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                                url: String::new(),
                                id,
                                partition_values: partition_values.clone(),
                                size,
                                stats: None,
                                version: Some(version),
                                timestamp: timestamp_ms,
                                expiration_timestamp: Some(exp_ms),
                                delta_single_action: Some(DeltaSingleAction {
                                    add: None,
                                    remove: Some(DeltaRemoveAction {
                                        path: file_url,
                                        deletion_timestamp: timestamp_ms,
                                        data_change: true,
                                        partition_values,
                                        size: Some(size),
                                        deletion_vector,
                                    }),
                                    cdf: None,
                                }),
                            }));
                        } else {
                            actions.push(NdjsonAction::Remove(
                                opensharing_proto::TableFileAction {
                                    url: file_url,
                                    id,
                                    partition_values,
                                    size,
                                    stats: None,
                                    version: Some(version),
                                    timestamp: timestamp_ms,
                                    expiration_timestamp: Some(exp_ms),
                                    delta_single_action: None,
                                },
                            ));
                        }
                    }
                }
            }

            return ndjson_response(&actions, snap.version, &headers, wants_delta);
        }
    }

    let start_v = if let Some(v) = req.starting_version {
        v
    } else if let Some(ref ts) = req.starting_timestamp {
        resolve_version_by_timestamp(table_rec, ts, false)?
    } else {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "INVALID_CHANGES_REQUEST",
            "startingVersion or startingTimestamp is required",
        ));
    };
    let end_v = if let Some(v) = req.ending_version {
        v
    } else if let Some(ref ts) = req.ending_timestamp {
        resolve_version_by_timestamp(table_rec, ts, true)?
    } else {
        table_rec.version
    };
    if start_v < 0 || end_v < start_v || end_v > table_rec.version {
        return Err(api_error(
            StatusCode::BAD_REQUEST,
            "INVALID_TABLE_VERSION",
            format!("invalid change version range [{start_v}, {end_v}]"),
        ));
    }

    let objects = storage.list_objects().await.map_err(|err| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "STORAGE_ERROR",
            format!("{err:?}"),
        )
    })?;
    let total_size: i64 = objects.iter().map(|o| o.size as i64).sum();
    let (protocol, metadata) = build_table_protocol_and_metadata(
        table_rec,
        end_v,
        total_size,
        objects.len() as i64,
        wants_delta,
    );
    let mut actions = vec![
        NdjsonAction::Protocol(protocol),
        NdjsonAction::MetaData(metadata),
    ];

    let claims = ScopedTokenClaims {
        scope_id: table_rec.scope_id.clone(),
        share: table_rec.proto.share.clone(),
        schema: table_rec.proto.schema.clone(),
        asset: table_rec.proto.name.clone(),
        kind: "table".to_string(),
        exp_ms,
        nonce: Uuid::new_v4().to_string(),
    };
    let signed_token = mint_token(&state.signing_secret, &claims).map_err(|err| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "SIGNING_ERROR",
            err.to_string(),
        )
    })?;

    for obj in &objects {
        let file_url = if let Some(presigned) = storage.presign_object_url(&obj.path, ttl).await {
            presigned
        } else {
            format!(
                "{base_url}/_opensharing_storage/{}/objects/{}?token={signed_token}",
                table_rec.scope_id, obj.path
            )
        };
        let ts_ms = table_rec
            .version_timestamps
            .get(&end_v)
            .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.timestamp_millis())
            .unwrap_or_else(|| Utc::now().timestamp_millis());
        if wants_delta {
            actions.push(NdjsonAction::File(opensharing_proto::TableFileAction {
                url: String::new(),
                id: obj.sha256.clone(),
                partition_values: BTreeMap::new(),
                size: obj.size,
                stats: None,
                version: Some(end_v),
                timestamp: Some(ts_ms),
                expiration_timestamp: Some(exp_ms),
                delta_single_action: Some(DeltaSingleAction {
                    add: None,
                    remove: None,
                    cdf: Some(DeltaCdfAction {
                        path: file_url,
                        partition_values: BTreeMap::new(),
                        size: obj.size,
                    }),
                }),
            }));
        } else {
            actions.push(NdjsonAction::Add(opensharing_proto::TableFileAction {
                url: file_url,
                id: obj.sha256.clone(),
                partition_values: BTreeMap::new(),
                size: obj.size,
                stats: None,
                version: Some(end_v),
                timestamp: Some(ts_ms),
                expiration_timestamp: Some(exp_ms),
                delta_single_action: None,
            }));
        }
    }

    ndjson_response(&actions, end_v, &headers, wants_delta)
}

fn headers_want_delta(headers: &HeaderMap) -> bool {
    headers
        .get("delta-sharing-capabilities")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|raw| DeltaSharingCapabilities::parse(raw).wants_delta())
}

fn resolve_version_by_timestamp(
    table_rec: &TableRecord,
    ts_str: &str,
    latest_before: bool,
) -> Result<i64, ApiError> {
    let target = DateTime::parse_from_rfc3339(ts_str).map_err(|err| {
        api_error(
            StatusCode::BAD_REQUEST,
            "INVALID_TIMESTAMP",
            format!("invalid RFC3339 timestamp '{ts_str}': {err}"),
        )
    })?;
    if table_rec.version_timestamps.is_empty() {
        return Ok(table_rec.version);
    }
    let mut parsed: Vec<(i64, DateTime<chrono::FixedOffset>)> = table_rec
        .version_timestamps
        .iter()
        .filter_map(|(&v, s)| DateTime::parse_from_rfc3339(s).ok().map(|dt| (v, dt)))
        .collect();
    parsed.sort_by_key(|(v, _)| *v);
    if latest_before {
        parsed
            .into_iter()
            .rev()
            .find(|(_, dt)| *dt <= target)
            .map(|(v, _)| v)
            .ok_or_else(|| {
                api_error(
                    StatusCode::BAD_REQUEST,
                    "TIMESTAMP_OUT_OF_RANGE",
                    format!("no table version at or before '{ts_str}'"),
                )
            })
    } else {
        Ok(parsed
            .into_iter()
            .find(|(_, dt)| *dt >= target)
            .map(|(v, _)| v)
            .unwrap_or(table_rec.version))
    }
}

fn partition_values_from_path(
    obj_path: &str,
    partition_columns: &[String],
) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let segments: Vec<&str> = obj_path.split('/').collect();
    if segments.len() <= 1 {
        return map;
    }
    for seg in &segments[..segments.len() - 1] {
        if let Some((k, v)) = seg.split_once('=') {
            if partition_columns.is_empty() || partition_columns.iter().any(|p| p == k) {
                map.insert(k.to_string(), v.to_string());
            }
        }
    }
    map
}

fn matches_json_predicate_hints(
    hint: &serde_json::Value,
    partition_values: &BTreeMap<String, String>,
) -> bool {
    if let serde_json::Value::String(raw) = hint {
        if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(raw) {
            return matches_json_predicate_hints(&parsed, partition_values);
        }
        return true;
    }
    let Some(op) = hint.get("op").and_then(|v| v.as_str()) else {
        return true;
    };
    match op {
        "and" => hint
            .get("children")
            .and_then(|c| c.as_array())
            .is_none_or(|children| {
                children
                    .iter()
                    .all(|ch| matches_json_predicate_hints(ch, partition_values))
            }),
        "or" => hint
            .get("children")
            .and_then(|c| c.as_array())
            .is_none_or(|children| {
                children
                    .iter()
                    .any(|ch| matches_json_predicate_hints(ch, partition_values))
            }),
        "not" => hint
            .get("children")
            .and_then(|c| c.as_array())
            .and_then(|c| c.first())
            .is_none_or(|ch| !matches_json_predicate_hints(ch, partition_values)),
        "equal" => {
            let Some(children) = hint.get("children").and_then(|c| c.as_array()) else {
                return true;
            };
            if children.len() != 2 {
                return true;
            }
            let col = children[0].get("name").and_then(|v| v.as_str());
            let lit = children[1].get("value");
            let (Some(col_name), Some(lit_val)) = (col, lit) else {
                return true;
            };
            let Some(actual) = partition_values.get(col_name) else {
                // Non-partition column: best-effort fallback keeps file
                return true;
            };
            let expected = match lit_val {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            };
            actual == &expected
        }
        _ => true,
    }
}

fn build_delta_log_protocol_and_metadata(
    table_rec: &TableRecord,
    snap: &DeltaLogSnapshot,
    total_size: i64,
    num_files: i64,
    wants_delta: bool,
) -> (TableProtocol, TableMetadata) {
    let table_id = if snap.metadata.id.is_empty() {
        table_rec
            .proto
            .id
            .clone()
            .unwrap_or_else(|| table_rec.scope_id.clone())
    } else {
        snap.metadata.id.clone()
    };
    let format = snap.metadata.format.clone();
    if wants_delta {
        let protocol = TableProtocol {
            min_reader_version: snap.protocol.min_reader_version,
            min_writer_version: snap.protocol.min_writer_version,
            delta_protocol: Some(snap.protocol.clone()),
        };
        let mut dm = snap.metadata.clone();
        dm.id = table_id.clone();
        if dm.name.is_none() {
            dm.name = Some(table_rec.proto.name.clone());
        }
        let metadata = TableMetadata {
            id: table_id,
            name: dm.name.clone(),
            description: dm.description.clone(),
            format,
            schema_string: dm.schema_string.clone(),
            partition_columns: dm.partition_columns.clone(),
            configuration: dm.configuration.clone(),
            version: Some(snap.version),
            size: Some(total_size),
            num_files: Some(num_files),
            location: table_rec.proto.storage_location.clone(),
            access_modes: table_rec.proto.access_modes.clone(),
            delta_metadata: Some(dm),
        };
        (protocol, metadata)
    } else {
        let protocol = TableProtocol {
            min_reader_version: snap.protocol.min_reader_version,
            min_writer_version: None,
            delta_protocol: None,
        };
        let metadata = TableMetadata {
            id: table_id,
            name: snap
                .metadata
                .name
                .clone()
                .or_else(|| Some(table_rec.proto.name.clone())),
            description: snap.metadata.description.clone(),
            format,
            schema_string: snap.metadata.schema_string.clone(),
            partition_columns: snap.metadata.partition_columns.clone(),
            configuration: snap.metadata.configuration.clone(),
            version: Some(snap.version),
            size: Some(total_size),
            num_files: Some(num_files),
            location: table_rec.proto.storage_location.clone(),
            access_modes: table_rec.proto.access_modes.clone(),
            delta_metadata: None,
        };
        (protocol, metadata)
    }
}

async fn resolve_table_object_url(
    storage: &AssetStorage,
    base_url: &str,
    scope_id: &str,
    signed_token: &str,
    rel: &str,
    ttl: Duration,
) -> String {
    if let Some(presigned) = storage.presign_object_url(rel, ttl).await {
        presigned
    } else {
        format!("{base_url}/_opensharing_storage/{scope_id}/objects/{rel}?token={signed_token}")
    }
}

fn map_delta_log_err(err: DeltaLogError) -> ApiError {
    match err {
        DeltaLogError::InvalidVersion(msg) => {
            api_error(StatusCode::BAD_REQUEST, "INVALID_TABLE_VERSION", msg)
        }
        DeltaLogError::TimestampOutOfRange(msg) => {
            api_error(StatusCode::BAD_REQUEST, "TIMESTAMP_OUT_OF_RANGE", msg)
        }
        DeltaLogError::Storage(msg) => {
            api_error(StatusCode::INTERNAL_SERVER_ERROR, "STORAGE_ERROR", msg)
        }
        DeltaLogError::Parse(msg) => {
            api_error(StatusCode::INTERNAL_SERVER_ERROR, "DELTA_LOG_ERROR", msg)
        }
    }
}

fn build_table_protocol_and_metadata(
    table_rec: &TableRecord,
    version: i64,
    total_size: i64,
    num_files: i64,
    wants_delta: bool,
) -> (TableProtocol, TableMetadata) {
    let table_id = table_rec
        .proto
        .id
        .clone()
        .unwrap_or_else(|| table_rec.scope_id.clone());
    let format = TableFormatSpec {
        provider: table_rec.proto.format.as_provider().to_string(),
        options: BTreeMap::new(),
    };
    if wants_delta {
        let protocol = TableProtocol {
            min_reader_version: 1,
            min_writer_version: None,
            delta_protocol: Some(DeltaProtocol {
                min_reader_version: 1,
                min_writer_version: Some(4),
                reader_features: Vec::new(),
                writer_features: Vec::new(),
            }),
        };
        let metadata = TableMetadata {
            id: table_id.clone(),
            name: Some(table_rec.proto.name.clone()),
            format: format.clone(),
            schema_string: table_rec.schema_string.clone(),
            partition_columns: table_rec.partition_columns.clone(),
            configuration: table_rec.configuration.clone(),
            version: Some(version),
            size: Some(total_size),
            num_files: Some(num_files),
            location: table_rec.proto.storage_location.clone(),
            access_modes: table_rec.proto.access_modes.clone(),
            delta_metadata: Some(DeltaMetadata {
                id: table_id,
                name: Some(table_rec.proto.name.clone()),
                description: None,
                format,
                schema_string: table_rec.schema_string.clone(),
                partition_columns: table_rec.partition_columns.clone(),
                configuration: table_rec.configuration.clone(),
                created_time: None,
            }),
            ..Default::default()
        };
        (protocol, metadata)
    } else {
        let protocol = TableProtocol {
            min_reader_version: 1,
            min_writer_version: None,
            delta_protocol: None,
        };
        let metadata = TableMetadata {
            id: table_id,
            name: Some(table_rec.proto.name.clone()),
            format,
            schema_string: table_rec.schema_string.clone(),
            partition_columns: table_rec.partition_columns.clone(),
            configuration: table_rec.configuration.clone(),
            version: Some(version),
            size: Some(total_size),
            num_files: Some(num_files),
            location: table_rec.proto.storage_location.clone(),
            access_modes: table_rec.proto.access_modes.clone(),
            ..Default::default()
        };
        (protocol, metadata)
    }
}

fn ndjson_response(
    actions: &[NdjsonAction],
    version: i64,
    req_headers: &HeaderMap,
    wants_delta: bool,
) -> Result<Response, ApiError> {
    let payload = opensharing_proto::serialize_ndjson(actions).map_err(|err| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "SERIALIZATION_ERROR",
            err.to_string(),
        )
    })?;
    let mut resp = (StatusCode::OK, payload).into_response();
    resp.headers_mut().insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-ndjson; charset=utf-8"),
    );
    if let Ok(val) = HeaderValue::from_str(&version.to_string()) {
        resp.headers_mut().insert("Delta-Table-Version", val);
    }
    if wants_delta {
        resp.headers_mut().insert(
            "Delta-Sharing-Capabilities",
            HeaderValue::from_static("responseformat=delta"),
        );
    } else if req_headers.contains_key("delta-sharing-capabilities") {
        resp.headers_mut().insert(
            "Delta-Sharing-Capabilities",
            HeaderValue::from_static("responseformat=parquet"),
        );
    }
    Ok(resp)
}

async fn vend_table_credentials(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, table)): Path<(String, String, String)>,
    body: Bytes,
) -> Result<Json<TemporaryCredentials>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let table_rec = find_table(schema_rec, &table)?;
    let req: TemporaryCredentialsRequest = parse_optional_json(&body)?;
    let fallback_loc = table_rec
        .proto
        .storage_location
        .as_deref()
        .unwrap_or_default();
    let creds = vend_credentials_for_asset(
        &state,
        &headers,
        &table_rec.scope_id,
        &table_rec.regional_scopes,
        fallback_loc,
        table_rec.proto.global_distribution.as_ref(),
        &table_rec.proto.share,
        &table_rec.proto.schema,
        &table_rec.proto.name,
        "table",
        req.preferred_region.as_deref(),
    )?;
    Ok(Json(creds))
}

async fn list_volumes(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema)): Path<(String, String)>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<Volume>>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let volumes: Vec<Volume> = schema_rec.volumes.iter().map(|v| v.proto.clone()).collect();
    Ok(Json(paginate_or_err(&volumes, &page)?))
}

async fn get_volume(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, volume)): Path<(String, String, String)>,
) -> Result<Json<Volume>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let vol_rec = find_volume(schema_rec, &volume)?;
    Ok(Json(vol_rec.proto.clone()))
}

async fn vend_volume_credentials(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, volume)): Path<(String, String, String)>,
    body: Bytes,
) -> Result<Json<TemporaryCredentials>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let vol_rec = find_volume(schema_rec, &volume)?;
    let req: TemporaryCredentialsRequest = parse_optional_json(&body)?;
    let creds = vend_credentials_for_asset(
        &state,
        &headers,
        &vol_rec.scope_id,
        &vol_rec.regional_scopes,
        &vol_rec.proto.storage_location,
        vol_rec.proto.global_distribution.as_ref(),
        &vol_rec.proto.share,
        &vol_rec.proto.schema,
        &vol_rec.proto.name,
        "volume",
        req.preferred_region.as_deref(),
    )?;
    Ok(Json(creds))
}

async fn list_models(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema)): Path<(String, String)>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<Model>>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let models: Vec<Model> = schema_rec.models.iter().map(|m| m.proto.clone()).collect();
    Ok(Json(paginate_or_err(&models, &page)?))
}

async fn get_model(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, model)): Path<(String, String, String)>,
) -> Result<Json<Model>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let model_rec = find_model(schema_rec, &model)?;
    Ok(Json(model_rec.proto.clone()))
}

async fn list_model_versions(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, model)): Path<(String, String, String)>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<ModelVersion>>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let model_rec = find_model(schema_rec, &model)?;
    let versions: Vec<ModelVersion> = model_rec.versions.iter().map(|v| v.proto.clone()).collect();
    Ok(Json(paginate_or_err(&versions, &page)?))
}

async fn get_model_version(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, model, version)): Path<(String, String, String, u64)>,
) -> Result<Json<ModelVersion>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let model_rec = find_model(schema_rec, &model)?;
    let ver_rec = find_model_version(model_rec, version)?;
    Ok(Json(ver_rec.proto.clone()))
}

async fn vend_model_credentials(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, model, version)): Path<(String, String, String, u64)>,
    body: Bytes,
) -> Result<Json<TemporaryCredentials>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let model_rec = find_model(schema_rec, &model)?;
    let ver_rec = find_model_version(model_rec, version)?;
    if ver_rec.proto.status != ModelVersionStatus::Ready {
        return Err(api_error(
            StatusCode::CONFLICT,
            "MODEL_VERSION_NOT_READY",
            format!(
                "model '{model}' version {version} has status {:?}",
                ver_rec.proto.status
            ),
        ));
    }
    let req: TemporaryCredentialsRequest = parse_optional_json(&body)?;
    let creds = vend_credentials_for_asset(
        &state,
        &headers,
        &ver_rec.scope_id,
        &ver_rec.regional_scopes,
        &ver_rec.proto.storage_location,
        ver_rec.proto.global_distribution.as_ref(),
        &ver_rec.proto.share,
        &ver_rec.proto.schema,
        &format!("{}/v{}", ver_rec.proto.model_name, ver_rec.proto.version),
        "model",
        req.preferred_region.as_deref(),
    )?;
    Ok(Json(creds))
}

async fn list_skills(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema)): Path<(String, String)>,
    Query(page): Query<PageParams>,
) -> Result<Json<ListResponse<AgentSkill>>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let skills: Vec<AgentSkill> = schema_rec.skills.iter().map(|s| s.proto.clone()).collect();
    Ok(Json(paginate_or_err(&skills, &page)?))
}

async fn get_skill(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, skill)): Path<(String, String, String)>,
) -> Result<Json<AgentSkill>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let skill_rec = find_skill(schema_rec, &skill)?;
    Ok(Json(skill_rec.proto.clone()))
}

async fn vend_skill_credentials(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((share, schema, skill)): Path<(String, String, String)>,
    body: Bytes,
) -> Result<Json<TemporaryCredentials>, ApiError> {
    let (_, schema_rec) = authorize_schema(&state, &headers, &share, &schema)?;
    let skill_rec = find_skill(schema_rec, &skill)?;
    let req: TemporaryCredentialsRequest = parse_optional_json(&body)?;
    let creds = vend_credentials_for_asset(
        &state,
        &headers,
        &skill_rec.scope_id,
        &skill_rec.regional_scopes,
        &skill_rec.proto.storage_location,
        skill_rec.proto.global_distribution.as_ref(),
        &skill_rec.proto.share,
        &skill_rec.proto.schema,
        &skill_rec.proto.name,
        "skill",
        req.preferred_region.as_deref(),
    )?;
    Ok(Json(creds))
}

#[allow(clippy::too_many_arguments)]
fn vend_credentials_for_asset(
    state: &AppState,
    headers: &HeaderMap,
    primary_scope_id: &str,
    regional_scopes: &HashMap<String, String>,
    fallback_location: &str,
    global_dist: Option<&GlobalDistribution>,
    share: &str,
    schema: &str,
    asset: &str,
    kind: &str,
    preferred_region: Option<&str>,
) -> Result<TemporaryCredentials, ApiError> {
    state
        .metrics
        .credential_vends_total
        .fetch_add(1, Ordering::Relaxed);
    let (resolved_scope_id, resolved_location) = if let Some(region) = preferred_region {
        let region_lc = region.trim().to_ascii_lowercase();
        if let Some(replica_scope) = regional_scopes.get(&region_lc) {
            let loc = global_dist
                .map(|gd| gd.resolve_location(fallback_location, Some(region)))
                .unwrap_or_else(|| fallback_location.to_string());
            (replica_scope.as_str(), loc)
        } else {
            (primary_scope_id, fallback_location.to_string())
        }
    } else {
        (primary_scope_id, fallback_location.to_string())
    };

    let exp_ms = Utc::now().timestamp_millis() + (state.credential_ttl_secs as i64 * 1000);
    let claims = ScopedTokenClaims {
        scope_id: resolved_scope_id.to_string(),
        share: share.to_string(),
        schema: schema.to_string(),
        asset: asset.to_string(),
        kind: kind.to_string(),
        exp_ms,
        nonce: Uuid::new_v4().to_string(),
    };
    let access_token = mint_token(&state.signing_secret, &claims).map_err(|err| {
        api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "SIGNING_ERROR",
            err.to_string(),
        )
    })?;

    let base_url = resolve_base_url(state, headers);
    let endpoint = format!("{base_url}/_opensharing_storage/{resolved_scope_id}");

    Ok(TemporaryCredentials {
        expiration_time: exp_ms,
        url: Some(resolved_location.clone()),
        aws_temp_credentials: None,
        azure_user_delegation_sas: None,
        gcp_oauth_token: None,
        r2_credentials: None,
        local_credentials: Some(LocalScopedCredentials {
            endpoint,
            access_token,
            scope_prefix: resolved_location,
        }),
    })
}

fn authorize_scoped_storage<'a>(
    state: &'a AppState,
    headers: &HeaderMap,
    query: &TokenQuery,
    scope_id: &str,
) -> Result<&'a AssetStorage, ApiError> {
    let token = extract_bearer_token(headers)
        .map(str::to_string)
        .or_else(|| query.token.clone())
        .ok_or_else(|| {
            state
                .metrics
                .auth_failures_total
                .fetch_add(1, Ordering::Relaxed);
            api_error(
                StatusCode::UNAUTHORIZED,
                "UNAUTHENTICATED",
                "missing scoped storage credential token",
            )
        })?;

    let now_ms = Utc::now().timestamp_millis();
    verify_token(&state.signing_secret, &token, scope_id, now_ms).map_err(|err| {
        state
            .metrics
            .auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
        match err {
            TokenError::Expired => api_error(
                StatusCode::UNAUTHORIZED,
                "CREDENTIAL_EXPIRED",
                "temporary storage credential has expired",
            ),
            TokenError::ScopeMismatch => api_error(
                StatusCode::FORBIDDEN,
                "SCOPE_VIOLATION",
                "credential token is not scoped for this asset",
            ),
            TokenError::Malformed | TokenError::InvalidSignature => api_error(
                StatusCode::UNAUTHORIZED,
                "INVALID_CREDENTIAL",
                "invalid scoped storage credential",
            ),
        }
    })?;

    state.storage_scopes.get(scope_id).ok_or_else(|| {
        api_error(
            StatusCode::NOT_FOUND,
            "STORAGE_SCOPE_NOT_FOUND",
            format!("storage scope '{scope_id}' not found"),
        )
    })
}

async fn list_scoped_objects(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path(scope_id): Path<String>,
    Query(query): Query<TokenQuery>,
) -> Result<Json<ScopedObjectList>, ApiError> {
    let storage = authorize_scoped_storage(&state, &headers, &query, &scope_id)?;
    let objects = storage.list_objects().await.map_err(map_storage_err)?;
    Ok(Json(ScopedObjectList {
        scope_prefix: storage.storage_location.clone(),
        objects,
    }))
}

async fn get_scoped_object(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Path((scope_id, rel_path)): Path<(String, String)>,
    Query(query): Query<TokenQuery>,
) -> Result<Response, ApiError> {
    let storage = authorize_scoped_storage(&state, &headers, &query, &scope_id)?;
    let total_size = storage
        .head_object_size(&rel_path)
        .await
        .map_err(map_storage_err)?;

    if let Some(range_header) = headers
        .get(axum::http::header::RANGE)
        .and_then(|v| v.to_str().ok())
    {
        if let Some((start, end_inclusive)) = parse_byte_range(range_header, total_size) {
            let result = storage
                .open_object_range(&rel_path, Some(start..(end_inclusive + 1)))
                .await
                .map_err(map_storage_err)?;
            let chunk_len = end_inclusive - start + 1;
            state
                .metrics
                .storage_bytes_served_total
                .fetch_add(chunk_len, Ordering::Relaxed);
            let mut resp = (
                StatusCode::PARTIAL_CONTENT,
                Body::from_stream(result.into_stream()),
            )
                .into_response();
            let h = resp.headers_mut();
            h.insert("accept-ranges", HeaderValue::from_static("bytes"));
            if let Ok(v) =
                HeaderValue::from_str(&format!("bytes {start}-{end_inclusive}/{total_size}"))
            {
                h.insert(axum::http::header::CONTENT_RANGE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&chunk_len.to_string()) {
                h.insert(axum::http::header::CONTENT_LENGTH, v);
            }
            h.insert(
                CONTENT_TYPE,
                HeaderValue::from_static("application/octet-stream"),
            );
            return Ok(resp);
        }
        let mut resp = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
        if let Ok(v) = HeaderValue::from_str(&format!("bytes */{total_size}")) {
            resp.headers_mut()
                .insert(axum::http::header::CONTENT_RANGE, v);
        }
        return Ok(resp);
    }

    let result = storage
        .open_object_stream(&rel_path)
        .await
        .map_err(map_storage_err)?;
    state
        .metrics
        .storage_bytes_served_total
        .fetch_add(total_size, Ordering::Relaxed);
    let mut resp = (StatusCode::OK, Body::from_stream(result.into_stream())).into_response();
    let h = resp.headers_mut();
    h.insert("accept-ranges", HeaderValue::from_static("bytes"));
    if let Ok(v) = HeaderValue::from_str(&total_size.to_string()) {
        h.insert(axum::http::header::CONTENT_LENGTH, v);
    }
    h.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    Ok(resp)
}

fn parse_byte_range(header: &str, total_size: u64) -> Option<(u64, u64)> {
    if total_size == 0 {
        return None;
    }
    let spec = header.trim().strip_prefix("bytes=")?;
    let first = spec.split(',').next()?.trim();
    let (start_s, end_s) = first.split_once('-')?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        let start = total_size.saturating_sub(suffix);
        return Some((start, total_size - 1));
    }
    let start: u64 = start_s.parse().ok()?;
    if start >= total_size {
        return None;
    }
    let end = if end_s.is_empty() {
        total_size - 1
    } else {
        end_s.parse::<u64>().ok()?.min(total_size - 1)
    };
    if start > end {
        return None;
    }
    Some((start, end))
}

fn map_storage_err(err: StorageReadError) -> ApiError {
    match err {
        StorageReadError::InvalidPath(msg) => {
            api_error(StatusCode::BAD_REQUEST, "UNSAFE_PATH", msg)
        }
        StorageReadError::ForbiddenEscape(msg) => {
            api_error(StatusCode::FORBIDDEN, "PATH_ESCAPE_DENIED", msg)
        }
        StorageReadError::NotFound(msg) => {
            api_error(StatusCode::NOT_FOUND, "OBJECT_NOT_FOUND", msg)
        }
        StorageReadError::Backend(msg) => {
            api_error(StatusCode::INTERNAL_SERVER_ERROR, "STORAGE_ERROR", msg)
        }
    }
}
