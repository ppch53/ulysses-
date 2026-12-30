use thiserror::Error;

/// Unified error type for the Jianguoyun WebDAV versioned sync core.
#[derive(Debug, Error)]
pub enum SyncError {
    #[error("configuration error: {0}")]
    Config(String),

    #[error("invalid remote path: {0}")]
    InvalidRemotePath(String),

    #[error("HTTP redirect blocked (status {status}, location={location:?}) to prevent credential leak")]
    RedirectBlocked {
        status: u16,
        location: Option<String>,
    },

    #[error("authentication failed with HTTP {0}")]
    AuthFailed(u16),

    #[error("rate limited (HTTP {status}), retry after {retry_after_secs}s")]
    RateLimited {
        status: u16,
        retry_after_secs: u64,
    },

    #[error("server unavailable (HTTP {status}), retry after {retry_after_secs:?}s")]
    ServerUnavailable {
        status: u16,
        retry_after_secs: Option<u64>,
    },

    #[error("per-account quota exceeded for {account}: {reason}")]
    QuotaExceeded { account: String, reason: String },

    #[error("network offline or unreachable: {0}")]
    Offline(String),

    #[error("HTTP error {status}: {message}")]
    Http { status: u16, message: String },

    #[error("XML multistatus parse error: {0}")]
    XmlParse(String),

    #[error("data integrity error: {0}")]
    Integrity(String),

    #[error("corrupt local state (fail-closed): {0}")]
    CorruptLocalState(String),

    #[error("library mismatch: expected {expected}, found {found}")]
    LibraryMismatch { expected: String, found: String },

    #[error("sync engine paused: {0}")]
    Paused(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, SyncError>;
