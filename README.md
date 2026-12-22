![Pravel Cache: a cache for values and whole answers](assets/banner.png)

# Pravel Cache

[![CI](https://github.com/praveldev/cache/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/cache/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-cache` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-cache` is the counterpart of `@nestjs/cache-manager`: a `Cache` for values and a `CacheInterceptor` for the answers of `GET` routes. Every Rust block on this page is a doctest.

```toml
pravel-cache = { git = "https://github.com/praveldev/cache" }
```

Three things differ from NestJS in ways that matter for security:

- **A request with credentials is not cached.** A header whose name contains `auth`, `cookie`, `token`, `session`, `api-key`, `api_key`, `apikey`, `secret`, `jwt`, `access-key`, `access_key`, `credential`, `remote-user`, `remote_user` or `forwarded-user` keeps the answer out of the cache: it is neither read nor stored, unless the route has `cache_public()` or `cache_key_by`. So a second user never gets the answer of the first.
- **Any other header that says who calls, such as `x-client-id` of a gateway in front, is not recognised by name. Declare each with `credential_header`**, or answers of one caller are served to others. An answer that depends on a client certificate, the address or another header needs `vary_by` or `cache_key_by`.
- **`cache_key` on a route with path parameters or a query shares one entry** between all of them, because the key is exactly that text. Use `cache_key_by` there.

## Cached answers

NestJS:

```ts
@Module({ imports: [CacheModule.register({ ttl: 5000 })], controllers: [ProductsController] })
export class AppModule {}

@Controller('products')
@UseInterceptors(CacheInterceptor)
export class ProductsController {
  @Get() @CacheTTL(60000) findAll() { return this.products.findAll(); }
}
```

pravel:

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

Without macros or modules, use a `Cache` directly; `CacheInterceptor::new(cache)` is the interceptor over it:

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

## Options

| NestJS | pravel |
|---|---|
| `ttl` | `CacheOptions::ttl(..)`, 5 seconds by default; `cache_ttl(..)` for a route |
| `stores` | `store(..)`: in memory, 64 MiB, by default; `RedisCacheStore` with the feature `redis` |
| `@CacheKey('x')` | `cache_key("x")` |
| `trackBy` | `cache_key_by(..)`, `vary_by(header)` |
| `get`, `set`, `del`, `clear`, `wrap` | The same names |
| | `credential_header(..)`, `cache_public()`, `max_entry_bytes(..)`, `store_timeout(..)` |

`CacheModule<O>`, where `O` gives `CacheOptions`, is `registerAsync`. `X-Cache` says `HIT` or `MISS`.

## Differences from NestJS

- An answer with `Set-Cookie`, `Vary` or `Cache-Control: private`, `no-store` or `no-cache` is not stored. Only a 200 with data is.
- A `GET` with a body is not cached.
- The key has the host, the path, the query, the handler and `Accept`.
- Callers in one process that miss the same key at once share one computation.
- `get` returns `None` when the store fails, so that a lost store costs speed and not availability.

## Limits

The memory store belongs to one node. The Redis store is tested with Redis 8. The server is trusted: nothing in it is signed.

## Not supported yet

Several stores at once, `refreshThreshold`, events of the store, and caching of answers to messages.

## For AI assistants

[skills/pravel-cache](skills/pravel-cache/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-cache` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
