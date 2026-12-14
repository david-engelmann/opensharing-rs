use opensharing_proto::ValidationError;
use thiserror::Error;

/// Errors returned by `OpenSharingClient`.
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("profile or protocol validation error: {0}")]
    Validation(#[from] ValidationError),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("URL error: {0}")]
    Url(#[from] url::ParseError),
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("OpenSharing API error ({status} {error_code}): {message}{}", hint.as_deref().map(|h| format!("\nhint: {h}")).unwrap_or_default())]
    Api {
        status: u16,
        error_code: String,
        message: String,
        hint: Option<String>,
    },
    #[error("integrity verification failed for skill '{skill}': {details}")]
    IntegrityMismatch { skill: String, details: String },
    #[error("unsupported temporary credential type: {0}")]
    UnsupportedCredentials(String),
    #[error("asset '{0}' not found")]
    AssetNotFound(String),
    #[error("{0}")]
    Other(String),
}
