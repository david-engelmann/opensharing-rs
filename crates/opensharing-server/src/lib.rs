//! Self-hosted OpenSharing v2 Axum server with recipient ACLs, `object_store`
//! storage confinement, and HMAC-signed temporary credential vending.
//!
//! # Examples
//!
//! ```
//! use opensharing_server::SharesFileConfig;
//! use std::path::Path;
//!
//! let cfg = SharesFileConfig::from_path(Path::new("../../examples/shares.toml")).unwrap();
//! assert_eq!(cfg.shares[0].name, "agent_hub");
//! ```
//!
//! ```no_run
//! use opensharing_server::{serve, SharesFileConfig};
//! use std::path::PathBuf;
//!
//! # async fn run_server() -> Result<(), Box<dyn std::error::Error>> {
//! let cfg = SharesFileConfig::from_path(&PathBuf::from("examples/shares.toml"))?;
//! serve(cfg, PathBuf::from("examples"), None).await?;
//! # Ok(())
//! # }
//! ```

pub mod config;
pub mod delta_log;
pub mod router;
pub mod signing;
pub mod state;
pub mod storage;

pub use config::{
    DistributionReplicaConfig, GlobalDistributionConfig, ModelConfig, ModelVersionConfig,
    RecipientConfig, SchemaConfig, ServerConfig, ServerError, ShareConfig, SharesFileConfig,
    SkillConfig, StorageBackendConfig, TableConfig, TableVersionConfig, VolumeConfig,
};
pub use router::build_router;
pub use signing::{mint_token, verify_token, ScopedTokenClaims, TokenError};
pub use state::{AppState, HashedRecipient, ServerMetrics};
pub use storage::AssetStorage;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Starts an OpenSharing v2 HTTP server using the configured bind address (or `bind_override`).
pub async fn serve(
    config: SharesFileConfig,
    base_dir: PathBuf,
    bind_override: Option<String>,
) -> Result<(), ServerError> {
    let bind_addr = bind_override.unwrap_or_else(|| config.server.bind.clone());
    let state = Arc::new(AppState::from_config(config, &base_dir)?);
    let listener = TcpListener::bind(&bind_addr).await?;
    let local_addr = listener.local_addr()?;
    state.set_public_base_url(format!("http://{local_addr}"));
    tracing::info!(
        "opensharing-server listening on http://{}{}",
        local_addr,
        state.prefix
    );
    let app = build_router(state);
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutdown signal received, draining opensharing-server");
}

/// Spawns an in-process OpenSharing v2 server on `127.0.0.1:0` for integration testing.
pub async fn spawn_ephemeral(
    config: SharesFileConfig,
    base_dir: PathBuf,
) -> Result<(SocketAddr, JoinHandle<()>), ServerError> {
    let state = Arc::new(AppState::from_config(config, &base_dir)?);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let local_addr = listener.local_addr()?;
    state.set_public_base_url(format!("http://{local_addr}"));
    let app = build_router(state);
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    Ok((local_addr, handle))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use tempfile::TempDir;

    #[test]
    fn signing_enforces_scope_and_expiration() {
        let claims = ScopedTokenClaims {
            scope_id: "skill:agent_hub:core:hello-skill".into(),
            share: "agent_hub".into(),
            schema: "core".into(),
            asset: "hello-skill".into(),
            kind: "skill".into(),
            exp_ms: Utc::now().timestamp_millis() + 60_000,
            nonce: "n1".into(),
        };
        let token = mint_token("secret-key", &claims).expect("mint");
        assert!(verify_token(
            "secret-key",
            &token,
            "skill:agent_hub:core:hello-skill",
            Utc::now().timestamp_millis()
        )
        .is_ok());

        assert_eq!(
            verify_token(
                "secret-key",
                &token,
                "skill:other_share:core:hello-skill",
                Utc::now().timestamp_millis()
            ),
            Err(TokenError::ScopeMismatch)
        );
        assert_eq!(
            verify_token(
                "secret-key",
                &token,
                "skill:agent_hub:core:hello-skill",
                claims.exp_ms + 1
            ),
            Err(TokenError::Expired)
        );
        assert_eq!(
            verify_token(
                "wrong-secret",
                &token,
                "skill:agent_hub:core:hello-skill",
                Utc::now().timestamp_millis()
            ),
            Err(TokenError::InvalidSignature)
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn local_storage_blocks_traversal_and_symlink_escapes() {
        use std::os::unix::fs::symlink;

        let tmp = TempDir::new().expect("tempdir");
        let root = tmp.path().join("skill");
        let outside = tmp.path().join("outside_secret.txt");
        std::fs::create_dir_all(&root).expect("mkdir");
        std::fs::write(root.join("SKILL.md"), "ok").expect("write");
        std::fs::write(&outside, "TOP_SECRET").expect("write outside");
        symlink(&outside, root.join("leak.txt")).expect("symlink");

        let storage = AssetStorage::from_location(
            "skill:s:c:n".into(),
            format!("file://{}", root.display()),
            tmp.path(),
        )
        .expect("storage");

        assert!(storage.read_object("SKILL.md").await.is_ok());
        assert!(matches!(
            storage.read_object("../outside_secret.txt").await,
            Err(storage::StorageReadError::InvalidPath(_))
        ));
        assert!(matches!(
            storage.read_object("leak.txt").await,
            Err(storage::StorageReadError::ForbiddenEscape(_))
        ));

        let listed = storage.list_objects().await.expect("list");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].path, "SKILL.md");
    }
}
