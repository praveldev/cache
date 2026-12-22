//! Where entries are kept.

use std::time::Duration;

use pravel::{BoxFuture, Bytes};

use crate::CacheError;

/// Where entries are kept (a Keyv store in NestJS).
pub trait CacheStore: Send + Sync + 'static {
    /// Returns an entry that has not expired (`get`). Fails when the store cannot be read.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Bytes>, CacheError>>;

    /// Stores an entry, replacing one of the same key (`set`). Fails when the store cannot be written.
    fn set<'a>(
        &'a self,
        key: &'a str,
        value: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<(), CacheError>>;

    /// Removes an entry (`delete`). One that does not exist is no error.
    fn del<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), CacheError>>;

    /// Removes every entry of this store (`clear`). Fails when the store cannot be written.
    ///
    /// It may take long: [`Cache::clear`](crate::Cache::clear) waits 60 seconds for it, not `store_timeout`. A store
    /// gives up a server that does not answer by itself.
    fn clear(&self) -> BoxFuture<'_, Result<(), CacheError>>;
}
