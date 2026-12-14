use crate::error::ValidationError;
use std::path::{Component, Path, PathBuf};
use url::Url;

const SUPPORTED_STORAGE_SCHEMES: &[&str] =
    &["s3", "s3a", "r2", "gs", "abfs", "abfss", "http", "https"];

/// Validates that `rel` is a safe relative file path that cannot escape a target root.
pub fn validate_relative_path(rel: &str) -> Result<PathBuf, ValidationError> {
    if rel.is_empty() {
        return Err(ValidationError::UnsafeRelativePath(
            rel.to_string(),
            "path cannot be empty".to_string(),
        ));
    }
    if rel.contains('\0') {
        return Err(ValidationError::UnsafeRelativePath(
            rel.to_string(),
            "path contains NUL byte".to_string(),
        ));
    }
    if rel.starts_with('/') || rel.contains('\\') {
        return Err(ValidationError::UnsafeRelativePath(
            rel.to_string(),
            "absolute paths and backslashes are forbidden".to_string(),
        ));
    }
    let bytes = rel.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return Err(ValidationError::UnsafeRelativePath(
            rel.to_string(),
            "drive prefixes are forbidden".to_string(),
        ));
    }
    if rel
        .split('/')
        .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(ValidationError::UnsafeRelativePath(
            rel.to_string(),
            "empty, '.', or '..' path segments are forbidden".to_string(),
        ));
    }

    let mut clean = PathBuf::new();
    for component in Path::new(rel).components() {
        match component {
            Component::Normal(part) => clean.push(part),
            _ => {
                return Err(ValidationError::UnsafeRelativePath(
                    rel.to_string(),
                    "non-normal path component is forbidden".to_string(),
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(ValidationError::UnsafeRelativePath(
            rel.to_string(),
            "normalized path is empty".to_string(),
        ));
    }
    Ok(clean)
}

/// Validates an OpenSharing asset `storageLocation` URI.
///
/// Supports relative or absolute `file://...` URIs (e.g., `file://examples/skills/hello-skill/`)
/// as well as cloud object-store URIs (`s3://`, `r2://`, `gs://`, `abfs://`, `abfss://`, `http://`, `https://`).
pub fn validate_storage_location(uri: &str) -> Result<(), ValidationError> {
    let trimmed = uri.trim();
    if trimmed.is_empty() {
        return Err(ValidationError::InvalidStorageLocation(
            uri.to_string(),
            "storageLocation cannot be empty".to_string(),
        ));
    }
    if let Some(rest) = trimmed.strip_prefix("file://") {
        if rest.trim().is_empty() || rest.contains('\0') {
            return Err(ValidationError::InvalidStorageLocation(
                uri.to_string(),
                "file:// storageLocation must specify a non-empty path".to_string(),
            ));
        }
        return Ok(());
    }

    let parsed = Url::parse(trimmed).map_err(|err| {
        ValidationError::InvalidStorageLocation(uri.to_string(), format!("invalid URL: {err}"))
    })?;
    let scheme = parsed.scheme();
    if !SUPPORTED_STORAGE_SCHEMES.contains(&scheme) {
        return Err(ValidationError::InvalidStorageLocation(
            uri.to_string(),
            format!("unsupported scheme '{scheme}'"),
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(ValidationError::InvalidStorageLocation(
            uri.to_string(),
            "cloud storageLocation must include a bucket/host".to_string(),
        ));
    }
    Ok(())
}
