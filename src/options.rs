//! The options of the cache.

use std::{sync::Arc, time::Duration};

use pravel::{HeaderName, ModuleOptions, Result};

use crate::CacheStore;

/// Options (`CacheModuleOptions`).
#[derive(Clone)]
pub struct CacheOptions {
    pub(crate) store: Option<Arc<dyn CacheStore>>,
    pub(crate) ttl: Duration,
    pub(crate) max_entry_bytes: usize,
    pub(crate) store_timeout: Duration,
    pub(crate) vary_by: Vec<HeaderName>,
    pub(crate) credential_headers: Vec<HeaderName>,
}

impl CacheOptions {
    /// Keeps 64 MiB in memory, each entry for 5 seconds (`CacheModule.register()`).
    pub fn new() -> Self {
        Self {
            store: None,
            ttl: Duration::from_secs(5),
            max_entry_bytes: 1024 * 1024,
            store_timeout: Duration::from_millis(500),
            vary_by: Vec::new(),
            credential_headers: Vec::new(),
        }
    }

    /// Keeps the entries in this store (`stores`).
    pub fn store(mut self, store: impl CacheStore) -> Self {
        self.store = Some(Arc::new(store));
        self
    }

    /// Sets how long an entry lives when nothing else is said (`ttl`). Zero stores nothing.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = ttl;
        self
    }

    /// Sets the size of the largest entry, key and value together; a larger one is not stored. Default: 1 MiB. NestJS
    /// has no counterpart.
    pub fn max_entry_bytes(mut self, bytes: usize) -> Self {
        self.max_entry_bytes = bytes;
        self
    }

    /// Sets how long an answer of the store is waited for, except to `clear`. Default: 500 ms. NestJS has no
    /// counterpart.
    pub fn store_timeout(mut self, timeout: Duration) -> Self {
        self.store_timeout = timeout;
        self
    }

    /// Adds a request header whose value belongs to the key of [`CacheInterceptor`](crate::CacheInterceptor), such as
    /// the one of header versioning or `Accept-Language`. NestJS does this by overriding `trackBy`.
    pub fn vary_by(mut self, header: HeaderName) -> Self {
        self.vary_by.push(header);
        self
    }

    /// Adds a request header that identifies the caller, next to those whose name says so. A request that has it is
    /// not cached unless the route says so. NestJS has no counterpart.
    pub fn credential_header(mut self, header: HeaderName) -> Self {
        self.credential_headers.push(header);
        self
    }
}

impl Default for CacheOptions {
    /// Returns [`CacheOptions::new`].
    fn default() -> Self {
        Self::new()
    }
}

/// The options of a plain `CacheModule`: `CacheOptions::new()` (`CacheModule.register()`).
pub struct DefaultCacheOptions;

impl ModuleOptions for DefaultCacheOptions {
    type Options = CacheOptions;
    type Imports = ();

    /// Returns the default options.
    async fn create((): ()) -> Result<CacheOptions> {
        Ok(CacheOptions::new())
    }
}
