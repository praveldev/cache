---
name: pravel-cache
description: "Caching for pravel (Rust), the counterpart of @nestjs/cache-manager. Use to cache GET responses (CacheInterceptor, CacheTTL, CacheKey), get/set/del/wrap values with a TTL, or use Redis or Valkey as the cache store."
---

# pravel-cache

## Install

```toml
pravel-cache = { git = "https://github.com/praveldev/cache" }
```

Or `pravel add pravel-cache` (with Redis: `pravel add pravel-cache -F redis`). Testing also needs `pravel-testing`.

| Feature | Adds |
|---|---|
| `redis` | `RedisCacheStore`, for Redis or Valkey |
| `redis-tls` | `rediss://` URLs (includes `redis`) |

## Minimal example

```rust
use std::time::Duration;

use pravel::prelude::*;
use pravel_cache::{CacheInterceptor, CacheModule, cache_ttl};
use pravel_testing::{Test, request};

/// Serves `/products`.
#[controller("products")]
#[use_interceptors(CacheInterceptor)]
impl ProductsController {
    /// Cached for a minute.
    #[get]
    #[apply(cache_ttl(Duration::from_secs(60)))]
    pub async fn find_all() -> Vec<String> {
        vec!["mug".to_owned()]
    }
}

/// The application.
#[module(imports = [CacheModule], controllers = [ProductsController])]
pub struct AppModule;

/// The second request is answered from the cache; one with a cookie is not.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let module = Test::create_testing_module::<AppModule>().compile().await?;
    let mut app = module.create_application();
    app.init().await?;
    let agent = request(&app);
    let first = agent.get("/products").send().await.unwrap();
    assert_eq!(first.headers.get("x-cache").unwrap(), "MISS");
    let second = agent.get("/products").send().await.unwrap();
    assert_eq!(second.headers.get("x-cache").unwrap(), "HIT");
    let private = agent.get("/products").header("cookie", "id=1").send().await.unwrap();
    assert!(private.headers.get("x-cache").is_none());
    app.close().await
}
```

## Common tasks

Values: inject `cache: Cache` (`fn constructor(cache: Cache);`, module imports `CacheModule`), or build one:

```rust
use pravel_cache::{Cache, CacheOptions};

/// Stores, reads and computes values.
#[pravel::main]
async fn main() {
    let cache = Cache::new(CacheOptions::new());
    cache.set("greeting", "hello", None).await.unwrap();
    assert_eq!(cache.get::<String>("greeting").await.as_deref(), Some("hello"));
    let value: u32 = cache.wrap("answer", None, || async { Ok::<_, pravel::Exception>(42) }).await.unwrap();
    assert_eq!(value, 42);
    cache.del("greeting").await.unwrap();
}
```

| Task | Code |
|---|---|
| Custom TTL for a value | `cache.set(key, &value, Duration::from_secs(60)).await?` |
| Remove all | `cache.clear().await?` |
| Cache every `GET` | provider `{ provide: APP_INTERCEPTOR, use_class: CacheInterceptor }` with `imports = [CacheModule]` |
| TTL of a route or controller | `#[apply(cache_ttl(..))]`; zero does not cache |
| Fixed key, to `del` it later | `#[apply(cache_key("products"))]` on a method |
| Computed key | `#[apply(cache_key_by(\|ctx\| Some(..)))]`; `None` does not cache |
| Same answer for every caller | `#[apply(cache_public())]` |
| Options (`registerAsync`) | a marker `impl ModuleOptions` with `type Options = CacheOptions`, then `imports = [CacheModule<Marker>]` |

`CacheOptions` methods: `ttl` (default 5 s), `store` (default: memory, 64 MiB), `max_entry_bytes` (1 MiB), `store_timeout` (500 ms), `vary_by(HeaderName)`, `credential_header(HeaderName)`.

Redis, inside the `create` of the marker:

```text
let store = RedisCacheStore::connect("redis://127.0.0.1", "shop").await?;
Ok(CacheOptions::new().store(store))
```

## Rules that are easy to get wrong

- A request with a header whose name contains `auth`, `cookie`, `token`, `session`, `api-key`, `api_key`, `apikey`, `secret`, `jwt`, `access-key`, `access_key`, `credential`, `remote-user`, `remote_user` or `forwarded-user` is neither read from nor stored in the cache, unless the route has `cache_public()` or `cache_key_by`.
- Declare every other header that identifies the caller (such as `x-client-id`) with `credential_header`, or one caller gets another's answer.
- An answer that depends on a client certificate, the address or another header needs `vary_by` or `cache_key_by`.
- `cache_key_by` caches requests with credentials too: the key must include the user when the answer depends on the user.
- `cache_public()` only for answers that are the same for everyone.
- `cache_key` is exactly that text, without path or query: on a route with parameters all variants share one entry. Use `cache_key_by` there. On a controller `cache_key` does nothing.
- An entry of `cache_key` holds the whole response, so `cache.get` of that key does not return the handler's value.
- Not stored: non-200, `Set-Cookie`, `Vary`, `Cache-Control: private/no-store/no-cache`, null data. A `GET` with a body is not cached.
- `CacheModule` and `CacheModule<Marker>` are two separate caches: use one of them in the whole application.
- `get` returns `None` when the store fails. `set`, `del` and `clear` return errors; handle a failed `del`, the old value may remain.
- Do not call `wrap` with the same key inside its own closure: it waits for itself.
- The memory store belongs to one process. Values are stored as JSON.

## Testing

Test HTTP caching with `pravel-testing` as above and read the `x-cache` header (`HIT` or `MISS`). To replace the cache of a module:

```text
Test::create_testing_module::<AppModule>()
    .override_provider::<Cache>()
    .use_value(Arc::new(Cache::new(CacheOptions::new())))
    .compile()
    .await?
```

## Do not

| NestJS habit | Write instead |
|---|---|
| `@Inject(CACHE_MANAGER) cache` | `fn constructor(cache: Cache);` |
| `CacheModule.register({ ttl: 5000 })` | a marker type and `CacheModule<Marker>`; TTL is a `Duration` |
| `isGlobal: true` | import `CacheModule` in each module that uses it |
| `@CacheTTL(60000)`, `@CacheKey('x')` | `#[apply(cache_ttl(..))]`, `#[apply(cache_key("x"))]` |
| Overriding `trackBy` | `cache_key_by` or `vary_by` |
| Expecting authenticated responses to be cached | `cache_key_by` that names the user |

Not supported: several stores at once, `refreshThreshold`, store events, caching of answers to microservice or WebSocket messages.
