//! What a route or controller says about caching.

use std::{sync::Arc, time::Duration};

use pravel::{Decorators, ExecutionContext, MetadataKey};

/// The key of [`cache_key`].
pub(crate) static KEY: MetadataKey<String> = MetadataKey::new("pravel-cache/key");

/// The key of [`cache_key_by`].
pub(crate) static KEY_BY: MetadataKey<KeyBy> = MetadataKey::new("pravel-cache/key-by");

/// The key of [`cache_ttl`].
pub(crate) static TTL: MetadataKey<Duration> = MetadataKey::new("pravel-cache/ttl");

/// The key of [`cache_public`].
pub(crate) static PUBLIC: MetadataKey<()> = MetadataKey::new("pravel-cache/public");

/// The function of [`cache_key_by`].
pub(crate) type KeyBy = Arc<dyn Fn(&ExecutionContext) -> Option<String> + Send + Sync>;

/// Stores the answer under `key` (`@CacheKey`), so that `cache.del(key)` removes it.
///
/// **The key is exactly this text: the path and the query are not part of it.** On a route with path parameters or a
/// query every variant shares one entry, as in NestJS: use [`cache_key_by`] there. It applies to the route it is put
/// on; on a controller it does nothing. Requests with credentials are still not cached.
///
/// The entry holds the answer with its status and headers, so `cache.get` of this key does not return the value of
/// the handler.
pub fn cache_key(key: impl Into<String>) -> Decorators {
    Decorators::new().set_metadata(&KEY, key.into())
}

/// Computes the key from the request (`@CacheKey` with a function). `None` does not cache.
///
/// **The key has to name everything that the answer depends on, the user included:** requests with credentials are
/// cached under it too.
pub fn cache_key_by(
    key: impl Fn(&ExecutionContext) -> Option<String> + Send + Sync + 'static,
) -> Decorators {
    let key: KeyBy = Arc::new(key);
    Decorators::new().set_metadata(&KEY_BY, key)
}

/// Sets how long the answers live (`@CacheTTL`). That of a method wins over that of its class. Zero does not cache.
pub fn cache_ttl(ttl: Duration) -> Decorators {
    Decorators::new().set_metadata(&TTL, ttl)
}

/// States that every caller gets the same answer, so that requests with credentials share it. NestJS has no
/// counterpart: there they always do.
pub fn cache_public() -> Decorators {
    Decorators::new().set_metadata(&PUBLIC, ())
}
