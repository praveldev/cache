//! The store in this process. Only this module knows `quick_cache`.

use std::time::Duration;

use pravel::{BoxFuture, Bytes};
use quick_cache::{DefaultHashBuilder, OptionsBuilder, Weighter, sync};
use tokio::time::Instant;

use crate::{CacheError, CacheStore};

/// The least room of one shard: an entry has to fit into its shard.
const SHARD_BYTES: u64 = 8 * 1024 * 1024;

/// The most shards a store has.
const MAX_SHARDS: u64 = 16;

/// How long "for ever" is, for a time to live that the clock cannot hold.
const FOREVER: Duration = Duration::from_secs(60 * 60 * 24 * 365 * 30);

/// A stored value and when it ends.
#[derive(Clone)]
struct Entry {
    value: Bytes,
    expires: Instant,
}

/// Weighs an entry by the bytes of its key and value.
#[derive(Clone)]
struct ByBytes;

impl Weighter<String, Entry> for ByBytes {
    /// Returns the bytes of the key and the value, at least one.
    fn weight(&self, key: &String, entry: &Entry) -> u64 {
        (key.len() + entry.value.len()).max(1) as u64
    }
}

/// Keeps entries in this process, `max_bytes` at most, keys included. Drops those that are used least. The default
/// store of NestJS, which is bounded by a number of entries instead.
///
/// The room is split into parts of at least 8 MiB when `max_bytes` allows it; an entry that does not fit into one
/// part is not kept.
pub struct MemoryCacheStore {
    entries: sync::Cache<String, Entry, ByBytes>,
}

impl MemoryCacheStore {
    /// Creates a store (`new Keyv({ store: new CacheableMemory() })`).
    pub fn new(max_bytes: u64) -> Self {
        let wanted = (max_bytes / SHARD_BYTES).clamp(1, MAX_SHARDS);
        // The largest power of two that is not above `wanted`: the library rounds up.
        let shards = 1_usize << wanted.ilog2();
        let items = usize::try_from(max_bytes / 1024)
            .unwrap_or(usize::MAX)
            .clamp(1, 1 << 20);
        let options = OptionsBuilder::default()
            .shards(shards)
            .weight_capacity(max_bytes)
            .estimated_items_capacity(items)
            .build();
        let entries = match options {
            Ok(options) => sync::Cache::with_options(
                options,
                ByBytes,
                DefaultHashBuilder::default(),
                sync::DefaultLifecycle::default(),
            ),
            // Only a missing capacity is refused, and it is set above.
            Err(_) => sync::Cache::with_weighter(items, max_bytes, ByBytes),
        };
        Self { entries }
    }
}

impl CacheStore for MemoryCacheStore {
    /// Returns the value, and removes it when it has expired.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Bytes>, CacheError>> {
        Box::pin(async move {
            let Some(entry) = self.entries.get(key) else {
                return Ok(None);
            };
            let now = Instant::now();
            if entry.expires <= now {
                self.entries.remove_if(key, |entry| entry.expires <= now);
                return Ok(None);
            }
            Ok(Some(entry.value))
        })
    }

    /// Stores the value with its end.
    fn set<'a>(
        &'a self,
        key: &'a str,
        value: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<(), CacheError>> {
        Box::pin(async move {
            let now = Instant::now();
            let expires = now.checked_add(ttl).unwrap_or_else(|| now + FOREVER);
            // Removed first: an entry that is refused as too heavy must not leave the old one behind.
            self.entries.remove(key);
            self.entries
                .insert(key.to_owned(), Entry { value, expires });
            Ok(())
        })
    }

    /// Removes the entry.
    fn del<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), CacheError>> {
        Box::pin(async move {
            self.entries.remove(key);
            Ok(())
        })
    }

    /// Removes every entry.
    fn clear(&self) -> BoxFuture<'_, Result<(), CacheError>> {
        Box::pin(async move {
            self.entries.clear();
            Ok(())
        })
    }
}
