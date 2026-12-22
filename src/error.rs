//! The error of the cache.

use std::{error::Error, fmt, time::Duration};

/// The store failed, or a value is no JSON. Contains neither the value nor the URL of the store.
#[derive(Debug)]
pub struct CacheError {
    kind: Kind,
}

/// What went wrong.
#[derive(Debug)]
enum Kind {
    /// The error of a store.
    Store(Box<dyn Error + Send + Sync>),
    /// The store did not answer in time.
    Timeout(Duration),
    /// The value of this key cannot be written as JSON. The cause is dropped: it may quote the value.
    Json(String),
    /// The URL of a store cannot be read. The cause is dropped: it may quote the URL.
    #[cfg(feature = "redis")]
    Url,
}

impl CacheError {
    /// Wraps the error of a store. Its text is shown and logged, so it must hold no secret. NestJS passes on the error
    /// of the Keyv adapter.
    pub fn new(error: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self {
            kind: Kind::Store(error.into()),
        }
    }

    /// Says that the store did not answer within `limit`.
    pub(crate) fn timeout(limit: Duration) -> Self {
        Self {
            kind: Kind::Timeout(limit),
        }
    }

    /// Says that the value of `key` is no JSON.
    pub(crate) fn json(key: &str) -> Self {
        Self {
            kind: Kind::Json(key.to_owned()),
        }
    }

    /// Says that the URL of the store is invalid.
    #[cfg(feature = "redis")]
    pub(crate) fn url() -> Self {
        Self { kind: Kind::Url }
    }
}

impl fmt::Display for CacheError {
    /// Describes the failure without the value and the URL.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            Kind::Store(error) => write!(f, "the cache store failed: {error}"),
            Kind::Timeout(limit) => write!(f, "the cache store did not answer within {limit:?}"),
            Kind::Json(key) => write!(f, "the value of `{key}` cannot be stored as JSON"),
            #[cfg(feature = "redis")]
            Kind::Url => f.write_str("the URL of the cache is invalid"),
        }
    }
}

impl Error for CacheError {
    /// Returns the error of the store, when that is what failed.
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match &self.kind {
            Kind::Store(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}
