use opensharing_proto::TemporaryCredentials;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};

/// Thread-safe in-memory cache for temporary scoped storage credentials.
#[derive(Debug, Clone)]
pub struct CredentialCache {
    refresh_buffer_ms: i64,
    entries: Arc<RwLock<HashMap<String, TemporaryCredentials>>>,
}

impl Default for CredentialCache {
    fn default() -> Self {
        Self::new(30_000)
    }
}

impl CredentialCache {
    /// Creates a cache that treats credentials within `refresh_buffer_ms` of expiry as stale.
    pub fn new(refresh_buffer_ms: i64) -> Self {
        Self {
            refresh_buffer_ms,
            entries: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Returns cached credentials if still valid beyond the configured refresh buffer.
    pub fn get_valid(&self, key: &str, now_ms: i64) -> Option<TemporaryCredentials> {
        let guard = self.entries.read().ok()?;
        let creds = guard.get(key)?;
        if creds.expiration_time.saturating_sub(self.refresh_buffer_ms) > now_ms {
            Some(creds.clone())
        } else {
            None
        }
    }

    /// Inserts or replaces cached credentials for `key`.
    pub fn put(&self, key: String, creds: TemporaryCredentials) {
        if let Ok(mut guard) = self.entries.write() {
            guard.insert(key, creds);
        }
    }

    /// Clears all cached credentials.
    pub fn clear(&self) {
        if let Ok(mut guard) = self.entries.write() {
            guard.clear();
        }
    }
}
