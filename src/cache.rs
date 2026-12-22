//! The cache service.

use std::{
    any::type_name,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use pravel::{Bytes, HeaderName, Result};
use serde::{Serialize, de::DeserializeOwned};
use tokio::time::{Instant, timeout};

use crate::{
    CacheError, CacheOptions, CacheStore, MemoryCacheStore,
    flight::{Flights, Kind, Member, Turn},
};

/// The room of the default store.
const DEFAULT_BYTES: u64 = 64 * 1024 * 1024;

/// How long reading and storing skip a store that did not answer.
const PAUSE: Duration = Duration::from_secs(5);

/// How long `clear` is waited for: it may have to walk through every key of a server.
const CLEAR_LIMIT: Duration = Duration::from_secs(60);

/// What is known about the store.
#[derive(Default)]
struct Health {
    /// Set from the first failure to the next success.
    failing: bool,
    /// Until when reading and storing skip the store.
    skip_until: Option<Instant>,
}

/// Keeps values for a while (`Cache` of `cache-manager`). Values are stored as JSON.
pub struct Cache {
    store: Arc<dyn CacheStore>,
    ttl: Duration,
    max_entry_bytes: usize,
    store_timeout: Duration,
    pub(crate) vary_by: Vec<HeaderName>,
    pub(crate) credential_headers: Vec<HeaderName>,
    pub(crate) flights: Flights,
    health: Mutex<Health>,
}

impl Cache {
    /// Creates a cache without a module (`createCache`).
    pub fn new(options: CacheOptions) -> Self {
        let store = options.store;
        Self {
            store: store.unwrap_or_else(|| Arc::new(MemoryCacheStore::new(DEFAULT_BYTES))),
            ttl: options.ttl,
            max_entry_bytes: options.max_entry_bytes,
            store_timeout: options.store_timeout,
            vary_by: options.vary_by,
            credential_headers: options.credential_headers,
            flights: Flights::default(),
            health: Mutex::default(),
        }
    }

    /// Returns a value (`get`), or `None` when there is none, when it does not fit `T`, or when the store fails.
    pub async fn get<T: DeserializeOwned>(&self, key: &str) -> Option<T> {
        decode(&self.read(key).await?)
    }

    /// Stores a value (`set`). `ttl` is a `Duration`, or `None` for the default. Fails when the value is no JSON or
    /// the store fails. A value above the size limit, or with a time to live of zero, is not stored and an older one
    /// of the key is removed.
    pub async fn set<T: Serialize + Sync + ?Sized>(
        &self,
        key: &str,
        value: &T,
        ttl: impl Into<Option<Duration>> + Send,
    ) -> std::result::Result<(), CacheError> {
        let ttl = ttl.into().unwrap_or(self.ttl);
        let value = serde_json::to_vec(value).map_err(|_| CacheError::json(key))?;
        self.flights.invalidate(Some(key)).await;
        self.put(key, value.into(), ttl).await
    }

    /// Removes a value (`del`). Fails when the store fails: the old value may then still be read.
    pub async fn del(&self, key: &str) -> std::result::Result<(), CacheError> {
        self.flights.invalidate(Some(key)).await;
        self.call(self.store.del(key)).await
    }

    /// Removes all values of this cache (`clear`). Fails when the store fails.
    ///
    /// It is waited for up to 60 seconds, not `store_timeout`, because it may walk through every key. Taking that long
    /// does not make reading and storing skip the store.
    pub async fn clear(&self) -> std::result::Result<(), CacheError> {
        self.flights.invalidate(None).await;
        self.call_within(CLEAR_LIMIT, None, self.store.clear())
            .await
    }

    /// Returns the value, or computes and stores it (`wrap`). Callers in this process that ask for one key at the
    /// same time share one computation; when it fails, each of the others computes for itself. Fails only with the
    /// error of `compute`.
    ///
    /// `compute` must not call `wrap` with the same key: it would wait for itself.
    pub async fn wrap<T, F, Fut>(
        &self,
        key: &str,
        ttl: impl Into<Option<Duration>> + Send,
        compute: F,
    ) -> Result<T>
    where
        T: Serialize + DeserializeOwned + Send + Sync,
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<T>> + Send,
    {
        let ttl = ttl.into().unwrap_or(self.ttl);
        if let Some(bytes) = self.read(key).await
            && let Some(value) = decode(&bytes)
        {
            return Ok(value);
        }
        let mut member = self.flights.join(Kind::Value, key);
        match member.turn().await {
            Turn::Share(bytes) => {
                if let Some(value) = decode(&bytes) {
                    return Ok(value);
                }
            }
            Turn::Lead => {
                // Another computation may have ended between the read above and the lead.
                if let Some(bytes) = self.read(key).await
                    && let Some(value) = decode(&bytes)
                {
                    member.publish(Some(bytes));
                    return Ok(value);
                }
            }
            Turn::Alone => {}
        }
        let value = match compute().await {
            Ok(value) => value,
            Err(error) => {
                member.publish(None);
                return Err(error);
            }
        };
        match serde_json::to_vec(&value) {
            Ok(bytes) => {
                let bytes = Bytes::from(bytes);
                member.publish(Some(bytes.clone()));
                self.keep(&member, key, bytes, ttl).await;
            }
            Err(_) => {
                member.publish(None);
                let kind = type_name::<T>();
                tracing::warn!("a `{kind}` cannot be stored as JSON and was not cached");
            }
        }
        Ok(value)
    }

    /// Returns how long an entry lives when nothing else is said.
    pub(crate) fn default_ttl(&self) -> Duration {
        self.ttl
    }

    /// Reads an entry. A store that fails or is skipped has none.
    pub(crate) async fn read(&self, key: &str) -> Option<Bytes> {
        if self.skipping() {
            return None;
        }
        self.call(self.store.get(key)).await.ok().flatten()
    }

    /// Stores what a member computed, unless its key was removed or written meanwhile. A failure is only logged.
    pub(crate) async fn keep(&self, member: &Member<'_>, key: &str, value: Bytes, ttl: Duration) {
        let Some(_permit) = member.store_permit().await else {
            return;
        };
        if !self.skipping() {
            // Already logged: a failing store costs the caching, never the call.
            let _ = self.put(key, value, ttl).await;
        }
    }

    /// Writes an entry, or removes the old one when this one is not to be stored.
    async fn put(
        &self,
        key: &str,
        value: Bytes,
        ttl: Duration,
    ) -> std::result::Result<(), CacheError> {
        let size = key.len() + value.len();
        if size > self.max_entry_bytes {
            // Without the key: it can hold what a caller sent.
            tracing::debug!("an entry of {size} bytes is above `max_entry_bytes` and not stored");
        } else if !ttl.is_zero() {
            return self.call(self.store.set(key, value, ttl)).await;
        }
        self.call(self.store.del(key)).await
    }

    /// Tells whether reading and storing leave the store alone.
    fn skipping(&self) -> bool {
        let health = self.health.lock().unwrap_or_else(PoisonError::into_inner);
        health
            .skip_until
            .is_some_and(|until| Instant::now() < until)
    }

    /// Waits for a read or a write of one entry, for `store_timeout` at most. One that takes longer makes reading and
    /// storing skip the store for a while.
    async fn call<T>(
        &self,
        operation: impl Future<Output = std::result::Result<T, CacheError>> + Send,
    ) -> std::result::Result<T, CacheError> {
        self.call_within(self.store_timeout, Some(PAUSE), operation)
            .await
    }

    /// Waits for an operation of the store, for `limit` at most, and notes how it went. When it takes longer, reading
    /// and storing skip the store for `pause`, if there is one.
    async fn call_within<T>(
        &self,
        limit: Duration,
        pause: Option<Duration>,
        operation: impl Future<Output = std::result::Result<T, CacheError>> + Send,
    ) -> std::result::Result<T, CacheError> {
        let (result, late) = match timeout(limit, operation).await {
            Ok(result) => (result, false),
            Err(_) => (Err(CacheError::timeout(limit)), true),
        };
        let mut health = self.health.lock().unwrap_or_else(PoisonError::into_inner);
        match &result {
            Ok(_) => {
                health.skip_until = None;
                if std::mem::take(&mut health.failing) {
                    tracing::info!("the cache store is back");
                }
            }
            Err(error) => {
                if let Some(pause) = pause.filter(|_| late) {
                    health.skip_until = Instant::now().checked_add(pause);
                }
                if !std::mem::replace(&mut health.failing, true) {
                    tracing::warn!("{error}");
                }
            }
        }
        result
    }
}

/// Reads a value from its JSON. A value of another shape is a miss with a warning.
fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Option<T> {
    match serde_json::from_slice(bytes) {
        Ok(value) => Some(value),
        Err(error) => {
            // Only the place of the error: its text can quote the value.
            let (kind, column) = (type_name::<T>(), error.column());
            tracing::warn!("a cached value is no `{kind}` (column {column}); it is a miss");
            None
        }
    }
}
