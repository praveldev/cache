//! A cache for values and answers of pravel, the counterpart of `@nestjs/cache-manager`.
//!
//! Import [`CacheModule`], inject [`Cache`] for values, and put [`CacheInterceptor`] on the controllers whose `GET`
//! routes are cached.
//!
//! ```ignore
//! #[controller("products")]
//! #[use_interceptors(CacheInterceptor)]
//! impl ProductsController {
//!     fn constructor(products: ProductsService, cache: Cache);
//!
//!     #[get]
//!     #[apply(cache_key("products"))]
//!     #[apply(cache_ttl(Duration::from_secs(60)))]
//!     async fn find_all() -> Result<Vec<Product>> {
//!         self.products.find_all().await
//!     }
//! }
//! ```
//!
//! # Requests with credentials are not cached
//!
//! NestJS keys an answer by its URL alone, so that behind a guard the second user gets the answer of the first. Here a
//! request with `Authorization`, a cookie, a token or an API key is neither read from the cache nor stored, unless the
//! route says that the answer is the same for all ([`cache_public`]) or computes the key itself ([`cache_key_by`]).
//! An answer with `Set-Cookie`, `Vary` or `Cache-Control: private`, `no-store` or `no-cache` is not stored either. See
//! [`CacheInterceptor`] for what it cannot see.
//!
//! # Features
//!
//! `redis` adds [`RedisCacheStore`]; `redis-tls` adds `rediss://` URLs.

mod cache;
#[cfg(doctest)]
mod compile_errors;
mod decorators;
mod error;
mod flight;
mod interceptor;
mod memory;
mod module;
mod options;
#[cfg(feature = "redis")]
mod redis;
mod store;
#[cfg(test)]
mod tests;

pub use cache::Cache;
pub use decorators::{cache_key, cache_key_by, cache_public, cache_ttl};
pub use error::CacheError;
pub use interceptor::CacheInterceptor;
pub use memory::MemoryCacheStore;
pub use module::CacheModule;
pub use options::{CacheOptions, DefaultCacheOptions};
#[cfg(feature = "redis")]
pub use redis::RedisCacheStore;
pub use store::CacheStore;

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-cache/SKILL.md")]
pub struct SkillDoctests;
