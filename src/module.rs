//! The module that provides the cache.

use std::{marker::PhantomData, sync::Arc};

use pravel::{Export, Module, ModuleOptions, OptionsModule, ProviderCell, Result};

use crate::{Cache, CacheInterceptor, CacheOptions, DefaultCacheOptions};

/// Provides and exports [`Cache`] and [`CacheInterceptor`] (`CacheModule.register`). `CacheModule` alone has the
/// default options; `CacheModule<X>`, where `X` implements [`ModuleOptions`] with `Options = CacheOptions`, is
/// `registerAsync`.
///
/// `CacheModule<X>` and `CacheModule` are two caches: `del` in one does not reach the other. Use one of them in the
/// whole application.
pub struct CacheModule<O: ModuleOptions<Options = CacheOptions> = DefaultCacheOptions> {
    cache: Arc<Cache>,
    interceptor: Arc<CacheInterceptor>,
    marker: PhantomData<fn() -> O>,
}

impl<O: ModuleOptions<Options = CacheOptions>> Module for CacheModule<O> {
    type Imports = (Arc<OptionsModule<O>>,);

    /// Creates the cache and the interceptor that uses it. A test can replace the cache.
    async fn create((options,): Self::Imports) -> Result<Self> {
        let options = options.get::<CacheOptions>();
        let cache = ProviderCell::<Cache>::new()
            .get_or_init(async { Ok(Arc::new(Cache::new(CacheOptions::clone(&options)))) })
            .await?;
        Ok(Self {
            interceptor: Arc::new(CacheInterceptor::new(cache.clone())),
            cache,
            marker: PhantomData,
        })
    }
}

impl<O: ModuleOptions<Options = CacheOptions>> Export<Cache> for CacheModule<O> {
    /// Returns the cache.
    fn export(&self) -> Arc<Cache> {
        self.cache.clone()
    }
}

impl<O: ModuleOptions<Options = CacheOptions>> Export<CacheInterceptor> for CacheModule<O> {
    /// Returns the interceptor, for controllers built without macros.
    fn export(&self) -> Arc<CacheInterceptor> {
        self.interceptor.clone()
    }
}
