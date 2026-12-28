//! Strongly typed configuration and Newtypes for OpenSearch connectivity and bulk backpressure.

use std::fmt;
use std::ops::Deref;
use std::time::Duration;

use crate::error::PipelineError;

/// Maximum length of an OpenSearch index name enforced by [`IndexName`].
pub const MAX_INDEX_NAME_BYTES: usize = 128;

/// Default HTTP request timeout in seconds.
pub const DEFAULT_REQUEST_TIMEOUT_SECS: u64 = 30;

/// Default HTTP connect timeout in seconds.
pub const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 5;

/// Default max idle keep-alive connections pooled per host.
pub const DEFAULT_POOL_MAX_IDLE_PER_HOST: usize = 16;

/// Default maximum upstream response body size (`16 MiB`).
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;
/// Minimum configurable response size cap (`4 KiB`).
pub const MIN_MAX_RESPONSE_BYTES: usize = 4 * 1024;
/// Maximum configurable response size cap (`64 MiB`).
pub const MAX_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

/// Maximum `_bulk` HTTP request body size (`5 MiB`).
pub const MAX_BULK_BATCH_BYTES: usize = 5 * 1024 * 1024;
/// Default concurrent in-flight `_bulk` batches.
pub const DEFAULT_MAX_IN_FLIGHT_BATCHES: usize = 2;
/// Hard upper bound for concurrent in-flight `_bulk` batches.
pub const MAX_IN_FLIGHT_BATCHES_LIMIT: usize = 8;
/// Hard upper bound for `_bulk` retry count.
pub const MAX_BULK_RETRIES: u32 = 5;

/// Validated OpenSearch index name (`[a-z0-9][a-z0-9_-]{0,127}`) preventing path/query injection.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IndexName(String);

impl IndexName {
    /// Validates and constructs an [`IndexName`].
    pub fn try_new(raw: impl AsRef<str>) -> Result<Self, PipelineError> {
        let s = raw.as_ref();
        if s.is_empty() || s.len() > MAX_INDEX_NAME_BYTES {
            return Err(PipelineError::Validation(format!(
                "index name must be 1..={MAX_INDEX_NAME_BYTES} ASCII bytes"
            )));
        }
        let bytes = s.as_bytes();
        if !(bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit()) {
            return Err(PipelineError::Validation(
                "index name must start with a lowercase ASCII letter or digit".into(),
            ));
        }
        if !bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        {
            return Err(PipelineError::Validation(
                "index name may only contain lowercase ASCII letters, digits, '_' and '-'".into(),
            ));
        }
        Ok(Self(s.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Deref for IndexName {
    type Target = str;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<str> for IndexName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IndexName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Authentication strategy for OpenSearch HTTP requests with redacted `Debug` formatting.
#[derive(Clone, PartialEq, Eq, Default)]
pub enum AuthConfig {
    #[default]
    None,
    Basic {
        username: String,
        password: String,
    },
    ApiKey(String),
}

impl fmt::Debug for AuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("AuthConfig::None"),
            Self::Basic { username, .. } => f
                .debug_struct("AuthConfig::Basic")
                .field("username", username)
                .field("password", &"<REDACTED>")
                .finish(),
            Self::ApiKey(_) => f
                .debug_tuple("AuthConfig::ApiKey")
                .field(&"<REDACTED>")
                .finish(),
        }
    }
}

/// Client connection, TLS security policy, response caps, and timeout configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenSearchConfig {
    base_url: String,
    allow_insecure_http: bool,
    request_timeout: Duration,
    connect_timeout: Duration,
    pool_max_idle_per_host: usize,
    max_response_bytes: usize,
    auth: AuthConfig,
}

impl OpenSearchConfig {
    /// Creates an [`OpenSearchConfig`] requiring `https://` by default.
    ///
    /// Plaintext `http://` is rejected unless explicitly enabled via
    /// [`new_insecure_http`](Self::new_insecure_http) or `OPENSEARCH_ALLOW_INSECURE=1`
    /// (and credentials remain unconditionally forbidden over `http://`).
    pub fn new(base_url: impl AsRef<str>) -> Result<Self, PipelineError> {
        Self::new_with_insecure(base_url, false)
    }

    /// Creates an [`OpenSearchConfig`] allowing plaintext `http://` (unauthenticated only).
    pub fn new_insecure_http(base_url: impl AsRef<str>) -> Result<Self, PipelineError> {
        Self::new_with_insecure(base_url, true)
    }

    /// Creates and validates an [`OpenSearchConfig`] with explicit `allow_insecure_http` flag.
    pub fn new_with_insecure(
        base_url: impl AsRef<str>,
        allow_insecure_http: bool,
    ) -> Result<Self, PipelineError> {
        let trimmed = base_url.as_ref().trim().trim_end_matches('/');
        let cfg = Self {
            base_url: trimmed.to_string(),
            allow_insecure_http,
            request_timeout: Duration::from_secs(DEFAULT_REQUEST_TIMEOUT_SECS),
            connect_timeout: Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS),
            pool_max_idle_per_host: DEFAULT_POOL_MAX_IDLE_PER_HOST,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            auth: AuthConfig::None,
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Validates URL scheme security, credential transport rules, timeouts, and response caps.
    pub fn validate(&self) -> Result<(), PipelineError> {
        let is_http = if let Some(rest) = self.base_url.strip_prefix("http://") {
            validate_url_authority(rest)?;
            true
        } else if let Some(rest) = self.base_url.strip_prefix("https://") {
            validate_url_authority(rest)?;
            false
        } else {
            return Err(PipelineError::Config(
                "OPENSEARCH_URL must start with https:// (or http:// with OPENSEARCH_ALLOW_INSECURE=1)"
                    .into(),
            ));
        };

        if is_http && !self.allow_insecure_http {
            return Err(PipelineError::Config(
                "plaintext http:// requires OPENSEARCH_ALLOW_INSECURE=1 (or use https://)".into(),
            ));
        }

        if is_http && !matches!(self.auth, AuthConfig::None) {
            return Err(PipelineError::Config(
                "refusing to send passwords or API keys over plaintext http://; use https://".into(),
            ));
        }

        if self.request_timeout < Duration::from_millis(100)
            || self.request_timeout > Duration::from_secs(300)
        {
            return Err(PipelineError::Config(
                "request_timeout must be between 100ms and 300s".into(),
            ));
        }
        if self.connect_timeout < Duration::from_millis(100)
            || self.connect_timeout > Duration::from_secs(60)
        {
            return Err(PipelineError::Config(
                "connect_timeout must be between 100ms and 60s".into(),
            ));
        }
        if !(1..=128).contains(&self.pool_max_idle_per_host) {
            return Err(PipelineError::Config(
                "pool_max_idle_per_host must be in 1..=128".into(),
            ));
        }
        if !(MIN_MAX_RESPONSE_BYTES..=MAX_MAX_RESPONSE_BYTES).contains(&self.max_response_bytes) {
            return Err(PipelineError::Config(format!(
                "max_response_bytes must be within {MIN_MAX_RESPONSE_BYTES}..={MAX_MAX_RESPONSE_BYTES}"
            )));
        }
        if let AuthConfig::Basic { username, password } = &self.auth {
            if username.trim().is_empty() || password.is_empty() {
                return Err(PipelineError::Config(
                    "Basic auth username and password must not be empty".into(),
                ));
            }
        }
        if let AuthConfig::ApiKey(key) = &self.auth {
            if key.trim().is_empty() {
                return Err(PipelineError::Config("API key must not be empty".into()));
            }
        }
        Ok(())
    }

    /// Loads configuration from process environment variables.
    pub fn from_env() -> Result<Self, PipelineError> {
        Self::from_env_lookup(|k| std::env::var(k).ok())
    }

    /// Strictly parses configuration from a key-value lookup closure (invalid values fail rather than defaulting).
    pub fn from_env_lookup<F>(lookup: F) -> Result<Self, PipelineError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let allow_insecure = match lookup("OPENSEARCH_ALLOW_INSECURE") {
            None => false,
            Some(raw) => match raw.trim().to_ascii_lowercase().as_str() {
                "1" | "true" => true,
                "0" | "false" => false,
                other => {
                    return Err(PipelineError::Config(format!(
                        "invalid OPENSEARCH_ALLOW_INSECURE='{other}'; expected 0, 1, true, or false"
                    )));
                }
            },
        };

        let base_url = match lookup("OPENSEARCH_URL") {
            None => {
                if allow_insecure {
                    "http://127.0.0.1:9200".to_string()
                } else {
                    "https://127.0.0.1:9200".to_string()
                }
            }
            Some(raw) => {
                if raw.trim().is_empty() {
                    return Err(PipelineError::Config(
                        "OPENSEARCH_URL is set but empty".into(),
                    ));
                }
                raw
            }
        };

        let mut cfg = Self::new_with_insecure(base_url, allow_insecure)?;

        if let Some(raw_secs) = lookup("OPENSEARCH_TIMEOUT_SECS") {
            let secs: u64 = raw_secs.trim().parse().map_err(|_| {
                PipelineError::Config("OPENSEARCH_TIMEOUT_SECS must be an integer (1..=300)".into())
            })?;
            if !(1..=300).contains(&secs) {
                return Err(PipelineError::Config(
                    "OPENSEARCH_TIMEOUT_SECS must be within 1..=300".into(),
                ));
            }
            cfg = cfg.with_request_timeout(Duration::from_secs(secs))?;
        }

        if let Some(raw_max_resp) = lookup("OPENSEARCH_MAX_RESPONSE_BYTES") {
            let bytes: usize = raw_max_resp.trim().parse().map_err(|_| {
                PipelineError::Config("OPENSEARCH_MAX_RESPONSE_BYTES must be an integer".into())
            })?;
            cfg = cfg.with_max_response_bytes(bytes)?;
        }

        let api_key = lookup("OPENSEARCH_API_KEY");
        let user = lookup("OPENSEARCH_USER");
        let password = lookup("OPENSEARCH_PASSWORD");

        if api_key.is_some() && (user.is_some() || password.is_some()) {
            return Err(PipelineError::Config(
                "cannot combine OPENSEARCH_API_KEY with OPENSEARCH_USER/OPENSEARCH_PASSWORD".into(),
            ));
        }

        if let Some(raw_key) = api_key {
            cfg = cfg.with_auth(AuthConfig::ApiKey(raw_key))?;
        } else {
            match (user, password) {
                (Some(username), Some(password)) => {
                    cfg = cfg.with_auth(AuthConfig::Basic { username, password })?;
                }
                (None, None) => {}
                _ => {
                    return Err(PipelineError::Config(
                        "OPENSEARCH_USER and OPENSEARCH_PASSWORD must both be set for Basic auth"
                            .into(),
                    ));
                }
            }
        }

        Ok(cfg)
    }

    pub fn with_request_timeout(mut self, timeout: Duration) -> Result<Self, PipelineError> {
        self.request_timeout = timeout;
        self.validate()?;
        Ok(self)
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Result<Self, PipelineError> {
        self.connect_timeout = timeout;
        self.validate()?;
        Ok(self)
    }

    pub fn with_pool_max_idle_per_host(mut self, max_idle: usize) -> Result<Self, PipelineError> {
        self.pool_max_idle_per_host = max_idle;
        self.validate()?;
        Ok(self)
    }

    pub fn with_max_response_bytes(mut self, max_bytes: usize) -> Result<Self, PipelineError> {
        self.max_response_bytes = max_bytes;
        self.validate()?;
        Ok(self)
    }

    pub fn with_auth(mut self, auth: AuthConfig) -> Result<Self, PipelineError> {
        self.auth = auth;
        self.validate()?;
        Ok(self)
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn allow_insecure_http(&self) -> bool {
        self.allow_insecure_http
    }

    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    pub fn connect_timeout(&self) -> Duration {
        self.connect_timeout
    }

    pub fn pool_max_idle_per_host(&self) -> usize {
        self.pool_max_idle_per_host
    }

    pub fn max_response_bytes(&self) -> usize {
        self.max_response_bytes
    }

    pub fn auth(&self) -> &AuthConfig {
        &self.auth
    }
}

fn validate_url_authority(rest: &str) -> Result<(), PipelineError> {
    if rest.is_empty()
        || rest.contains('@')
        || rest.contains('?')
        || rest.contains('#')
        || rest.chars().any(char::is_whitespace)
    {
        return Err(PipelineError::Config(
            "OPENSEARCH_URL contains invalid authority, query, whitespace, or embedded credentials"
                .into(),
        ));
    }
    Ok(())
}

/// Bounded streaming bulk-ingestion settings controlling batch sizing, concurrency, and retries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BulkIngestConfig {
    pub batch_docs: usize,
    pub max_batch_bytes: usize,
    pub max_in_flight_batches: usize,
    pub max_retries: u32,
    pub initial_backoff_ms: u64,
    pub disable_refresh_during_ingest: bool,
    pub verify_document_count: bool,
}

impl Default for BulkIngestConfig {
    fn default() -> Self {
        Self {
            batch_docs: 2_000,
            max_batch_bytes: MAX_BULK_BATCH_BYTES,
            max_in_flight_batches: DEFAULT_MAX_IN_FLIGHT_BATCHES,
            max_retries: 3,
            initial_backoff_ms: 100,
            disable_refresh_during_ingest: true,
            verify_document_count: true,
        }
    }
}

impl BulkIngestConfig {
    /// Validates batch bounds, concurrency limits, and retry limits before starting ingestion.
    pub fn validate(&self) -> Result<(), PipelineError> {
        if !(1..=20_000).contains(&self.batch_docs) {
            return Err(PipelineError::Config(
                "batch_docs must be within 1..=20000".into(),
            ));
        }
        if !(1024..=MAX_BULK_BATCH_BYTES).contains(&self.max_batch_bytes) {
            return Err(PipelineError::Config(format!(
                "max_batch_bytes must be within 1024..={MAX_BULK_BATCH_BYTES} (5 MiB max)"
            )));
        }
        if !(1..=MAX_IN_FLIGHT_BATCHES_LIMIT).contains(&self.max_in_flight_batches) {
            return Err(PipelineError::Config(format!(
                "max_in_flight_batches must be within 1..={MAX_IN_FLIGHT_BATCHES_LIMIT}"
            )));
        }
        if self.max_retries > MAX_BULK_RETRIES {
            return Err(PipelineError::Config(format!(
                "max_retries must be <= {MAX_BULK_RETRIES}"
            )));
        }
        if !(1..=10_000).contains(&self.initial_backoff_ms) {
            return Err(PipelineError::Config(
                "initial_backoff_ms must be within 1..=10000".into(),
            ));
        }
        Ok(())
    }
}
