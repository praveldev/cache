//! The mistakes of section 2.5 of the specification, as doctests. They are built only by `cargo test --doc`.
//!
//! CA-X1: `CacheModule` is not imported by the module of the controller.
//!
//! ```compile_fail,E0277
//! use pravel::{controller, module};
//! use pravel_cache::CacheInterceptor;
//!
//! struct Products;
//!
//! #[controller("products")]
//! #[use_interceptors(CacheInterceptor)]
//! impl Products {
//!     #[get]
//!     fn list() -> u8 {
//!         1
//!     }
//! }
//!
//! #[module(controllers = [Products])]
//! struct AppModule;
//! # fn main() {}
//! ```
//!
//! CA-X2: the options of `CacheModule<X>` are of another type.
//!
//! ```compile_fail,E0271
//! use pravel::{ModuleOptions, Result, module};
//! use pravel_cache::CacheModule;
//!
//! struct Wrong;
//!
//! impl ModuleOptions for Wrong {
//!     type Options = String;
//!     type Imports = ();
//!
//!     async fn create((): ()) -> Result<String> {
//!         Ok(String::new())
//!     }
//! }
//!
//! #[module(imports = [CacheModule<Wrong>])]
//! struct AppModule;
//! # fn main() {}
//! ```
//!
//! CA-X3: two caches are imported by one module, and a provider does not say which it wants.
//!
//! ```compile_fail,E0283
//! use std::sync::Arc;
//!
//! use pravel::{ModuleOptions, Result, injectable, module};
//! use pravel_cache::{Cache, CacheModule, CacheOptions};
//!
//! struct Other;
//!
//! impl ModuleOptions for Other {
//!     type Options = CacheOptions;
//!     type Imports = ();
//!
//!     async fn create((): ()) -> Result<CacheOptions> {
//!         Ok(CacheOptions::new())
//!     }
//! }
//!
//! #[injectable]
//! struct Prices {
//!     cache: Arc<Cache>,
//! }
//!
//! #[module(imports = [CacheModule, CacheModule<Other>], providers = [Prices])]
//! struct AppModule;
//! # fn main() {}
//! ```
//!
//! CA-X4: `wrap` of a type that cannot be read back.
//!
//! ```compile_fail,E0277
//! use pravel_cache::{Cache, CacheOptions};
//!
//! #[derive(serde::Serialize)]
//! struct Price(u8);
//!
//! async fn price(cache: &Cache) -> pravel::Result<Price> {
//!     cache.wrap("price", None, || async { Ok(Price(1)) }).await
//! }
//! # fn main() {}
//! ```
