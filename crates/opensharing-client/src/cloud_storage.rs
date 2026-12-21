use crate::error::ClientError;
use futures::StreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use object_store::path::Path as ObjectPath;
use object_store::prefix::PrefixStore;
use object_store::{ObjectStore, ObjectStoreExt, StaticCredentialProvider};
use opensharing_proto::{
    validate_relative_path, ScopedObjectEntry, ScopedObjectList, TemporaryCredentials,
};
use std::sync::Arc;
use url::Url;

/// Builds a prefix-confined `object_store::ObjectStore` from vended cloud `TemporaryCredentials`.
pub fn build_scoped_cloud_store(
    storage_location: &str,
    creds: &TemporaryCredentials,
) -> Result<Arc<dyn ObjectStore>, ClientError> {
    let parsed = Url::parse(storage_location.trim())?;
    let scheme = parsed.scheme();

    if let Some(ref aws) = creds.aws_temp_credentials {
        if !matches!(scheme, "s3" | "s3a") {
            return Err(ClientError::UnsupportedCredentials(format!(
                "awsTempCredentials requires s3:// or s3a:// location, got '{storage_location}'"
            )));
        }
        let (bucket, prefix) = split_bucket_and_prefix(&parsed, storage_location)?;
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_access_key_id(&aws.access_key_id)
            .with_secret_access_key(&aws.secret_access_key)
            .with_token(&aws.session_token)
            .with_region(aws.region.as_deref().unwrap_or("us-east-1"));
        if let Some(ref url_str) = creds.url {
            if let Ok(ep) = Url::parse(url_str) {
                if matches!(ep.scheme(), "http" | "https") && ep.host_str().is_some() {
                    if let Some(host) = ep.host_str() {
                        let origin = match ep.port() {
                            Some(p) => format!("{}://{host}:{p}", ep.scheme()),
                            None => format!("{}://{host}", ep.scheme()),
                        };
                        if !host.contains("amazonaws.com") {
                            builder = builder
                                .with_endpoint(origin)
                                .with_allow_http(ep.scheme() == "http");
                        }
                    }
                }
            }
        }
        let store = builder
            .build()
            .map_err(|err| ClientError::UnsupportedCredentials(err.to_string()))?;
        return Ok(apply_prefix(store, prefix));
    }

    if let Some(ref r2) = creds.r2_credentials {
        if !matches!(scheme, "r2" | "s3" | "s3a") {
            return Err(ClientError::UnsupportedCredentials(format!(
                "r2Credentials requires r2:// or s3:// location, got '{storage_location}'"
            )));
        }
        let (bucket, inferred_endpoint, prefix) =
            split_r2_bucket_endpoint_prefix(&parsed, storage_location)?;
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(bucket)
            .with_access_key_id(&r2.access_key_id)
            .with_secret_access_key(&r2.secret_access_key)
            .with_token(&r2.session_token)
            .with_region(r2.region.as_deref().unwrap_or("auto"));
        let endpoint = r2.endpoint.as_deref().or(inferred_endpoint.as_deref());
        if let Some(ep) = endpoint {
            builder = builder
                .with_endpoint(ep)
                .with_allow_http(ep.starts_with("http://"));
        }
        let store = builder
            .build()
            .map_err(|err| ClientError::UnsupportedCredentials(err.to_string()))?;
        return Ok(apply_prefix(store, prefix));
    }

    if let Some(ref azure) = creds.azure_user_delegation_sas {
        let (account, container, prefix) = parse_azure_location(&parsed, storage_location)?;
        let sas_pairs: Vec<(String, String)> =
            url::form_urlencoded::parse(azure.sas_token.trim_start_matches('?').as_bytes())
                .into_owned()
                .collect();
        if sas_pairs.is_empty() {
            return Err(ClientError::UnsupportedCredentials(
                "azureUserDelegationSas sasToken cannot be empty".to_string(),
            ));
        }
        let store = MicrosoftAzureBuilder::new()
            .with_account(account)
            .with_container_name(container)
            .with_sas_authorization(sas_pairs)
            .build()
            .map_err(|err| ClientError::UnsupportedCredentials(err.to_string()))?;
        return Ok(apply_prefix(store, prefix));
    }

    if let Some(ref gcp) = creds.gcp_oauth_token {
        if scheme != "gs" {
            return Err(ClientError::UnsupportedCredentials(format!(
                "gcpOauthToken requires gs:// location, got '{storage_location}'"
            )));
        }
        let (bucket, prefix) = split_bucket_and_prefix(&parsed, storage_location)?;
        let cred_provider = Arc::new(StaticCredentialProvider::new(GcpCredential {
            bearer: gcp.oauth_token.clone(),
        }));
        let store = GoogleCloudStorageBuilder::new()
            .with_bucket_name(bucket)
            .with_credentials(cred_provider)
            .build()
            .map_err(|err| ClientError::UnsupportedCredentials(err.to_string()))?;
        return Ok(apply_prefix(store, prefix));
    }

    Err(ClientError::UnsupportedCredentials(
        "no supported cloud credential block found".to_string(),
    ))
}

/// Lists objects under a prefix-scoped cloud `ObjectStore`.
pub async fn list_cloud_objects(
    store: &dyn ObjectStore,
    scope_prefix: &str,
) -> Result<ScopedObjectList, ClientError> {
    let mut stream = store.list(None);
    let mut objects = Vec::new();
    while let Some(item) = stream.next().await {
        let meta = item.map_err(|err| std::io::Error::other(err.to_string()))?;
        let rel = meta.location.as_ref().to_string();
        if rel.is_empty() || rel.ends_with('/') {
            continue;
        }
        if validate_relative_path(&rel).is_err() {
            continue;
        }
        objects.push(ScopedObjectEntry {
            path: rel,
            size: meta.size,
            sha256: String::new(),
        });
    }
    objects.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(ScopedObjectList {
        scope_prefix: scope_prefix.to_string(),
        objects,
    })
}

/// Fetches a single relative path directly from a prefix-scoped cloud `ObjectStore`.
pub async fn fetch_cloud_object(
    store: &dyn ObjectStore,
    rel_path: &str,
) -> Result<Vec<u8>, ClientError> {
    validate_relative_path(rel_path)?;
    let path = ObjectPath::from(rel_path);
    let result = store
        .get(&path)
        .await
        .map_err(|err| std::io::Error::other(err.to_string()))?;
    let bytes = result
        .bytes()
        .await
        .map_err(|err| std::io::Error::other(err.to_string()))?;
    Ok(bytes.to_vec())
}

fn split_bucket_and_prefix(parsed: &Url, raw: &str) -> Result<(String, String), ClientError> {
    let bucket = parsed
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| ClientError::UnsupportedCredentials(format!("missing bucket in '{raw}'")))?
        .to_string();
    let prefix = parsed.path().trim_matches('/').to_string();
    Ok((bucket, prefix))
}

/// Parses both `r2://<bucket>/<prefix>` and Databricks `r2://<bucket>@<account>.r2.cloudflarestorage.com/<prefix>`.
fn split_r2_bucket_endpoint_prefix(
    parsed: &Url,
    raw: &str,
) -> Result<(String, Option<String>, String), ClientError> {
    let prefix = parsed.path().trim_matches('/').to_string();
    if !parsed.username().is_empty() {
        let host = parsed.host_str().filter(|h| !h.is_empty()).ok_or_else(|| {
            ClientError::UnsupportedCredentials(format!("missing R2 host in '{raw}'"))
        })?;
        return Ok((
            parsed.username().to_string(),
            Some(format!("https://{host}")),
            prefix,
        ));
    }
    let (bucket, prefix) = split_bucket_and_prefix(parsed, raw)?;
    Ok((bucket, None, prefix))
}

fn parse_azure_location(parsed: &Url, raw: &str) -> Result<(String, String, String), ClientError> {
    match parsed.scheme() {
        "abfs" | "abfss" => {
            let container = parsed.username();
            if container.is_empty() {
                return Err(ClientError::UnsupportedCredentials(format!(
                    "missing Azure container in '{raw}'"
                )));
            }
            let host = parsed.host_str().unwrap_or_default();
            let account = host.split('.').next().unwrap_or_default();
            if account.is_empty() {
                return Err(ClientError::UnsupportedCredentials(format!(
                    "missing Azure storage account in '{raw}'"
                )));
            }
            let prefix = parsed.path().trim_matches('/').to_string();
            Ok((account.to_string(), container.to_string(), prefix))
        }
        "https" | "http" => {
            let host = parsed.host_str().unwrap_or_default();
            let account = host.split('.').next().unwrap_or_default();
            let mut segments = parsed.path().trim_start_matches('/').splitn(2, '/');
            let container = segments.next().unwrap_or_default();
            let prefix = segments.next().unwrap_or_default().trim_matches('/');
            if account.is_empty() || container.is_empty() {
                return Err(ClientError::UnsupportedCredentials(format!(
                    "invalid Azure HTTPS location '{raw}'"
                )));
            }
            Ok((
                account.to_string(),
                container.to_string(),
                prefix.to_string(),
            ))
        }
        other => Err(ClientError::UnsupportedCredentials(format!(
            "azureUserDelegationSas requires abfs://, abfss://, or https:// location, got '{other}://'"
        ))),
    }
}

fn apply_prefix<T: ObjectStore>(store: T, prefix: String) -> Arc<dyn ObjectStore> {
    if prefix.is_empty() {
        Arc::new(store)
    } else {
        Arc::new(PrefixStore::new(store, prefix))
    }
}
