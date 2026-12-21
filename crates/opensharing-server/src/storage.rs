use crate::config::{ServerError, StorageBackendConfig};
use axum::http::Method;
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::local::LocalFileSystem;
use object_store::path::Path as ObjectPath;
use object_store::prefix::PrefixStore;
use object_store::signer::Signer;
use object_store::{GetOptions, GetRange, GetResult, ObjectStore, ObjectStoreExt};
use opensharing_proto::{validate_relative_path, ScopedObjectEntry};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use url::Url;

/// Storage errors mapped to HTTP status codes by the storage router.
#[derive(Debug)]
pub enum StorageReadError {
    InvalidPath(String),
    ForbiddenEscape(String),
    NotFound(String),
    Backend(String),
}

type ObjectHashCache = Arc<RwLock<HashMap<String, (u64, i64, String)>>>;

/// Provider-agnostic storage handle bound strictly to a single asset `storageLocation`.
#[derive(Clone, Debug)]
pub struct AssetStorage {
    pub scope_id: String,
    pub storage_location: String,
    pub canonical_root: Option<PathBuf>,
    store: Option<Arc<dyn ObjectStore>>,
    cloud_signer: Option<(Arc<dyn Signer>, String)>,
    hash_cache: ObjectHashCache,
}

impl AssetStorage {
    /// Initializes an `object_store`-backed storage handle for `storage_location` (local only).
    pub fn from_location(
        scope_id: String,
        storage_location: String,
        base_dir: &Path,
    ) -> Result<Self, ServerError> {
        Self::from_location_with_backends(scope_id, storage_location, base_dir, &[])
    }

    /// Initializes an `object_store`-backed storage handle using optional `storage_backends`
    /// for `s3://`, `s3a://`, and `r2://` URIs.
    pub fn from_location_with_backends(
        scope_id: String,
        storage_location: String,
        base_dir: &Path,
        backends: &[StorageBackendConfig],
    ) -> Result<Self, ServerError> {
        if let Some(raw_path) = storage_location.strip_prefix("file://") {
            let resolved = resolve_local_path(raw_path, base_dir);
            let canonical_root = fs::canonicalize(&resolved).map_err(|err| {
                ServerError::Storage(format!(
                    "failed to canonicalize local storageLocation '{}' ({}): {err}",
                    storage_location,
                    resolved.display()
                ))
            })?;
            if !canonical_root.is_dir() {
                return Err(ServerError::Storage(format!(
                    "local storageLocation '{}' is not a directory",
                    canonical_root.display()
                )));
            }
            let local = LocalFileSystem::new_with_prefix(&canonical_root).map_err(|err| {
                ServerError::Storage(format!(
                    "failed to create LocalFileSystem for '{}': {err}",
                    canonical_root.display()
                ))
            })?;
            return Ok(Self {
                scope_id,
                storage_location,
                canonical_root: Some(canonical_root),
                store: Some(Arc::new(local)),
                cloud_signer: None,
                hash_cache: Arc::new(RwLock::new(HashMap::new())),
            });
        }

        if let Ok(parsed) = Url::parse(storage_location.trim()) {
            let scheme = parsed.scheme();
            if matches!(scheme, "s3" | "s3a" | "r2") {
                let (bucket, inferred_endpoint, prefix) =
                    parse_s3_or_r2_uri(&parsed, &storage_location);
                if let Some(backend) = backends.iter().find(|b| b.bucket == bucket) {
                    let mut builder = AmazonS3Builder::new()
                        .with_bucket_name(&backend.bucket)
                        .with_region(backend.region.as_deref().unwrap_or("us-east-1"))
                        .with_allow_http(backend.allow_http);
                    if let Some(ep) = backend.endpoint.as_deref().or(inferred_endpoint.as_deref()) {
                        builder = builder.with_endpoint(ep);
                    }
                    if let Some(ref key_env) = backend.access_key_id_env {
                        if let Ok(val) = std::env::var(key_env) {
                            builder = builder.with_access_key_id(val);
                        }
                    }
                    if let Some(ref sec_env) = backend.secret_access_key_env {
                        if let Ok(val) = std::env::var(sec_env) {
                            builder = builder.with_secret_access_key(val);
                        }
                    }
                    if let Some(ref tok_env) = backend.session_token_env {
                        if let Ok(val) = std::env::var(tok_env) {
                            builder = builder.with_token(val);
                        }
                    }
                    let s3 = Arc::new(builder.build().map_err(|err| {
                        ServerError::Storage(format!(
                            "failed to configure backend '{}' for '{}': {err}",
                            backend.name, storage_location
                        ))
                    })?);
                    let signer: Arc<dyn Signer> = s3.clone();
                    let store_dyn: Arc<dyn ObjectStore> = s3;
                    let scoped: Arc<dyn ObjectStore> = if prefix.is_empty() {
                        store_dyn
                    } else {
                        Arc::new(PrefixStore::new(store_dyn, prefix.clone()))
                    };
                    return Ok(Self {
                        scope_id,
                        storage_location,
                        canonical_root: None,
                        store: Some(scoped),
                        cloud_signer: Some((signer, prefix)),
                        hash_cache: Arc::new(RwLock::new(HashMap::new())),
                    });
                }
            } else if matches!(scheme, "abfs" | "abfss" | "az") {
                if let Some((account, container, prefix)) = parse_azure_uri(&parsed) {
                    if let Some(backend) = backends.iter().find(|b| {
                        b.kind.eq_ignore_ascii_case("azure")
                            && b.bucket == container
                            && b.account_name
                                .as_deref()
                                .is_none_or(|a| account.is_empty() || a == account)
                    }) {
                        let acct = backend
                            .account_name
                            .as_deref()
                            .filter(|s| !s.is_empty())
                            .unwrap_or(&account);
                        let mut builder = MicrosoftAzureBuilder::new()
                            .with_account(acct)
                            .with_container_name(&backend.bucket)
                            .with_allow_http(backend.allow_http);
                        if let Some(ref sas_env) = backend.sas_token_env {
                            if let Ok(sas_raw) = std::env::var(sas_env) {
                                let pairs: Vec<(String, String)> = url::form_urlencoded::parse(
                                    sas_raw.trim_start_matches('?').as_bytes(),
                                )
                                .into_owned()
                                .collect();
                                if !pairs.is_empty() {
                                    builder = builder.with_sas_authorization(pairs);
                                }
                            }
                        }
                        if let Some(ref key_env) = backend.access_key_env {
                            if let Ok(key) = std::env::var(key_env) {
                                builder = builder.with_access_key(key);
                            }
                        }
                        if let Some(ref ep) = backend.endpoint {
                            builder = builder.with_url(ep);
                        }
                        let az = Arc::new(builder.build().map_err(|err| {
                            ServerError::Storage(format!(
                                "failed to configure Azure backend '{}' for '{}': {err}",
                                backend.name, storage_location
                            ))
                        })?);
                        let store_dyn: Arc<dyn ObjectStore> = az;
                        let scoped: Arc<dyn ObjectStore> = if prefix.is_empty() {
                            store_dyn
                        } else {
                            Arc::new(PrefixStore::new(store_dyn, prefix))
                        };
                        return Ok(Self {
                            scope_id,
                            storage_location,
                            canonical_root: None,
                            store: Some(scoped),
                            cloud_signer: None,
                            hash_cache: Arc::new(RwLock::new(HashMap::new())),
                        });
                    }
                }
            } else if scheme == "gs" {
                let bucket = parsed.host_str().unwrap_or_default().to_string();
                let prefix = parsed.path().trim_matches('/').to_string();
                if let Some(backend) = backends
                    .iter()
                    .find(|b| b.kind.eq_ignore_ascii_case("gcs") && b.bucket == bucket)
                {
                    let mut builder =
                        GoogleCloudStorageBuilder::new().with_bucket_name(&backend.bucket);
                    if let Some(ref sa_env) = backend.service_account_path_env {
                        if let Ok(sa_path) = std::env::var(sa_env) {
                            builder = builder.with_service_account_path(sa_path);
                        }
                    }
                    let gcs = Arc::new(builder.build().map_err(|err| {
                        ServerError::Storage(format!(
                            "failed to configure GCS backend '{}' for '{}': {err}",
                            backend.name, storage_location
                        ))
                    })?);
                    let store_dyn: Arc<dyn ObjectStore> = gcs;
                    let scoped: Arc<dyn ObjectStore> = if prefix.is_empty() {
                        store_dyn
                    } else {
                        Arc::new(PrefixStore::new(store_dyn, prefix))
                    };
                    return Ok(Self {
                        scope_id,
                        storage_location,
                        canonical_root: None,
                        store: Some(scoped),
                        cloud_signer: None,
                        hash_cache: Arc::new(RwLock::new(HashMap::new())),
                    });
                }
            }
        }

        // Structural representation when remote URI has no configured backend in shares.toml.
        Ok(Self {
            scope_id,
            storage_location,
            canonical_root: None,
            store: None,
            cloud_signer: None,
            hash_cache: Arc::new(RwLock::new(HashMap::new())),
        })
    }

    /// Returns `true` when this asset is backed by an initialized `object_store` instance.
    pub fn is_local(&self) -> bool {
        self.store.is_some()
    }

    /// Returns `true` when this asset is backed by a cloud S3/R2/MinIO `Signer`.
    pub fn is_cloud_signed(&self) -> bool {
        self.cloud_signer.is_some()
    }

    /// Generates a presigned HTTP GET URL when backed by S3/R2/MinIO `Signer`.
    pub async fn presign_object_url(&self, rel_path: &str, ttl: Duration) -> Option<String> {
        validate_relative_path(rel_path).ok()?;
        let (signer, prefix) = self.cloud_signer.as_ref()?;
        let full = if prefix.is_empty() {
            rel_path.to_string()
        } else {
            format!("{}/{rel_path}", prefix.trim_end_matches('/'))
        };
        let path = ObjectPath::from(full);
        signer
            .signed_url(Method::GET, &path, ttl)
            .await
            .ok()
            .map(|u| u.to_string())
    }

    /// Lists all relative `(path, size, mtime_ms)` entries strictly inside `storageLocation`
    /// without computing SHA-256 digests.
    pub async fn list_raw_entries(&self) -> Result<Vec<(String, u64, i64)>, StorageReadError> {
        let Some(ref store) = self.store else {
            return Err(StorageReadError::Backend(format!(
                "remote storageLocation '{}' has no configured storage_backends entry",
                self.storage_location
            )));
        };

        let mut stream = store.list(None);
        let mut entries = Vec::new();
        while let Some(item) = stream.next().await {
            let meta = item.map_err(|err| StorageReadError::Backend(err.to_string()))?;
            let rel = meta.location.as_ref().to_string();
            if validate_relative_path(&rel).is_err() {
                continue;
            }
            if let Some(ref root) = self.canonical_root {
                let candidate = root.join(&rel);
                let Ok(canonical_file) = fs::canonicalize(&candidate) else {
                    continue;
                };
                if !canonical_file.starts_with(root) || !canonical_file.is_file() {
                    continue;
                }
            }
            entries.push((rel, meta.size, meta.last_modified.timestamp_millis()));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(entries)
    }

    /// Lists all files strictly inside this asset's `storageLocation` prefix,
    /// streaming SHA-256 digests and caching by `(size, mtime)`.
    pub async fn list_objects(&self) -> Result<Vec<ScopedObjectEntry>, StorageReadError> {
        let Some(ref store) = self.store else {
            return Err(StorageReadError::Backend(format!(
                "remote storageLocation '{}' has no configured storage_backends entry",
                self.storage_location
            )));
        };

        let mut stream = store.list(None);
        let mut entries = Vec::new();
        while let Some(item) = stream.next().await {
            let meta = item.map_err(|err| StorageReadError::Backend(err.to_string()))?;
            let rel = meta.location.as_ref().to_string();
            if validate_relative_path(&rel).is_err() {
                continue;
            }
            if let Some(ref root) = self.canonical_root {
                let candidate = root.join(&rel);
                let Ok(canonical_file) = fs::canonicalize(&candidate) else {
                    continue;
                };
                if !canonical_file.starts_with(root) || !canonical_file.is_file() {
                    continue;
                }
            }

            let size = meta.size;
            let mtime_ms = meta.last_modified.timestamp_millis();
            let cached_sha = self.hash_cache.read().ok().and_then(|guard| {
                guard
                    .get(&rel)
                    .filter(|(s, m, _)| *s == size && *m == mtime_ms)
                    .map(|(_, _, h)| h.clone())
            });

            let sha256 = match cached_sha {
                Some(h) => h,
                None => {
                    let result = store
                        .get(&meta.location)
                        .await
                        .map_err(|err| StorageReadError::Backend(err.to_string()))?;
                    let mut byte_stream = result.into_stream();
                    let mut hasher = Sha256::new();
                    while let Some(chunk) = byte_stream.next().await {
                        let chunk =
                            chunk.map_err(|err| StorageReadError::Backend(err.to_string()))?;
                        hasher.update(&chunk);
                    }
                    let digest = hex::encode(hasher.finalize());
                    if let Ok(mut guard) = self.hash_cache.write() {
                        guard.insert(rel.clone(), (size, mtime_ms, digest.clone()));
                    }
                    digest
                }
            };

            entries.push(ScopedObjectEntry {
                path: rel,
                size,
                sha256,
            });
        }

        entries.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(entries)
    }

    /// Validates relative path + local symlink confinement and returns the underlying `ObjectPath`.
    fn validate_and_resolve_path(&self, rel_path: &str) -> Result<ObjectPath, StorageReadError> {
        let clean_rel = validate_relative_path(rel_path)
            .map_err(|err| StorageReadError::InvalidPath(err.to_string()))?;

        if self.store.is_none() {
            return Err(StorageReadError::Backend(format!(
                "remote storageLocation '{}' has no configured storage_backends entry",
                self.storage_location
            )));
        }

        if let Some(ref root) = self.canonical_root {
            let candidate = root.join(&clean_rel);
            let canonical_file = match fs::canonicalize(&candidate) {
                Ok(p) => p,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    return Err(StorageReadError::NotFound(format!(
                        "object '{rel_path}' not found"
                    )));
                }
                Err(err) => {
                    return Err(StorageReadError::Backend(format!(
                        "failed to inspect '{}': {err}",
                        candidate.display()
                    )));
                }
            };
            if !canonical_file.starts_with(root) {
                return Err(StorageReadError::ForbiddenEscape(format!(
                    "path '{rel_path}' escapes scoped storageLocation"
                )));
            }
            if !canonical_file.is_file() {
                return Err(StorageReadError::NotFound(format!(
                    "object '{rel_path}' is not a regular file"
                )));
            }
        }

        Ok(ObjectPath::from(rel_path))
    }

    /// Returns object byte size after enforcing traversal and symlink root confinement.
    pub async fn head_object_size(&self, rel_path: &str) -> Result<u64, StorageReadError> {
        let object_path = self.validate_and_resolve_path(rel_path)?;
        let Some(ref store) = self.store else {
            return Err(StorageReadError::Backend(
                "missing object store".to_string(),
            ));
        };
        let meta = store.head(&object_path).await.map_err(|err| match err {
            object_store::Error::NotFound { .. } => {
                StorageReadError::NotFound(format!("object '{rel_path}' not found"))
            }
            other => StorageReadError::Backend(other.to_string()),
        })?;
        Ok(meta.size)
    }

    /// Opens a streaming object handle (optionally byte-ranged) after enforcing confinement.
    pub async fn open_object_range(
        &self,
        rel_path: &str,
        range: Option<std::ops::Range<u64>>,
    ) -> Result<GetResult, StorageReadError> {
        let object_path = self.validate_and_resolve_path(rel_path)?;
        let Some(ref store) = self.store else {
            return Err(StorageReadError::Backend(
                "missing object store".to_string(),
            ));
        };
        let opts = match range {
            Some(r) => GetOptions {
                range: Some(GetRange::Bounded(r)),
                ..Default::default()
            },
            None => GetOptions::default(),
        };
        store
            .get_opts(&object_path, opts)
            .await
            .map_err(|err| match err {
                object_store::Error::NotFound { .. } => {
                    StorageReadError::NotFound(format!("object '{rel_path}' not found"))
                }
                other => StorageReadError::Backend(other.to_string()),
            })
    }

    /// Opens a streaming object handle after enforcing traversal and symlink root confinement.
    pub async fn open_object_stream(&self, rel_path: &str) -> Result<GetResult, StorageReadError> {
        self.open_object_range(rel_path, None).await
    }

    /// Reads a single file into memory by relative path, rejecting traversal and symlink escapes.
    pub async fn read_object(&self, rel_path: &str) -> Result<Vec<u8>, StorageReadError> {
        let result = self.open_object_stream(rel_path).await?;
        let bytes = result
            .bytes()
            .await
            .map_err(|err| StorageReadError::Backend(err.to_string()))?;
        Ok(bytes.to_vec())
    }
}

fn parse_azure_uri(parsed: &Url) -> Option<(String, String, String)> {
    let prefix = parsed.path().trim_matches('/').to_string();
    match parsed.scheme() {
        "abfs" | "abfss" => {
            let container = parsed.username().to_string();
            if container.is_empty() {
                return None;
            }
            let account = parsed
                .host_str()
                .unwrap_or_default()
                .split('.')
                .next()
                .unwrap_or_default()
                .to_string();
            Some((account, container, prefix))
        }
        "az" => {
            let container = parsed.host_str()?.to_string();
            Some((String::new(), container, prefix))
        }
        _ => None,
    }
}

fn parse_s3_or_r2_uri(parsed: &Url, raw: &str) -> (String, Option<String>, String) {
    let prefix = parsed.path().trim_matches('/').to_string();
    if parsed.scheme() == "r2" && !parsed.username().is_empty() {
        let host = parsed.host_str().unwrap_or_default();
        return (
            parsed.username().to_string(),
            Some(format!("https://{host}")),
            prefix,
        );
    }
    let bucket = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .unwrap_or(raw)
        .to_string();
    (bucket, None, prefix)
}

fn resolve_local_path(raw_path: &str, base_dir: &Path) -> PathBuf {
    let trimmed = raw_path.trim();
    if trimmed.starts_with('/') {
        return PathBuf::from(trimmed);
    }
    let from_base = base_dir.join(trimmed);
    if from_base.exists() {
        return from_base;
    }
    let from_cwd = PathBuf::from(trimmed);
    if from_cwd.exists() {
        return from_cwd;
    }
    from_base
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configures_azure_and_gcs_storage_backends_from_env() {
        std::env::set_var(
            "OPENSHARING_TEST_AZ_SAS_UNIT",
            "?sv=2024-01-01&se=2030-01-01T00:00:00Z&sp=rl&sig=test",
        );
        let backends = vec![
            StorageBackendConfig {
                name: "az-adls".into(),
                kind: "azure".into(),
                bucket: "lake".into(),
                region: None,
                endpoint: None,
                access_key_id_env: None,
                secret_access_key_env: None,
                session_token_env: None,
                account_name: Some("myacct".into()),
                sas_token_env: Some("OPENSHARING_TEST_AZ_SAS_UNIT".into()),
                access_key_env: None,
                service_account_path_env: None,
                allow_http: false,
            },
            StorageBackendConfig {
                name: "gcs-public".into(),
                kind: "gcs".into(),
                bucket: "gcs-lake".into(),
                region: None,
                endpoint: None,
                access_key_id_env: None,
                secret_access_key_env: None,
                session_token_env: None,
                account_name: None,
                sas_token_env: None,
                access_key_env: None,
                service_account_path_env: None,
                allow_http: false,
            },
        ];

        let az = AssetStorage::from_location_with_backends(
            "tbl:s:c:az".into(),
            "abfss://lake@myacct.dfs.core.windows.net/delta/tbl/".into(),
            Path::new("."),
            &backends,
        )
        .expect("azure backend");
        assert!(az.is_local());

        let gcs = AssetStorage::from_location_with_backends(
            "tbl:s:c:gcs".into(),
            "gs://gcs-lake/delta/tbl/".into(),
            Path::new("."),
            &backends,
        )
        .expect("gcs backend");
        assert!(gcs.is_local());
        std::env::remove_var("OPENSHARING_TEST_AZ_SAS_UNIT");
    }
}
