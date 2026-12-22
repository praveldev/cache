//! The interceptor that caches answers of `GET` routes.

use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};

use pravel::{
    Bytes, CallHandler, ContextType, ExecutionContext, HeaderMap, HeaderName, HeaderValue,
    HttpRequest, Injectable, Interceptor, Method, Reply, Result, StatusCode, Value,
};
use serde::{Deserialize, Serialize};

use crate::{
    Cache,
    decorators::{KEY, KEY_BY, PUBLIC, TTL},
    flight::{Kind, Turn},
};

/// The longest URL, host included, whose answer is cached.
const MAX_URL: usize = 2048;

/// A header whose name contains one of these identifies the caller.
const CREDENTIALS: [&str; 15] = [
    "auth",
    "cookie",
    "token",
    "session",
    "api-key",
    "api_key",
    "apikey",
    "secret",
    "jwt",
    "access-key",
    "access_key",
    "credential",
    "remote-user",
    "remote_user",
    // Not plain `user`, which `User-Agent` has.
    "forwarded-user",
];

/// The header that says whether the answer came from the cache.
const X_CACHE: HeaderName = HeaderName::from_static("x-cache");

/// The caches that a request is inside of, so that one that is applied twice does not wait for itself.
#[derive(Clone, Default)]
struct Entered(Vec<usize>);

/// What is stored for an answer.
#[derive(Serialize, Deserialize)]
struct Answer {
    status: Option<u16>,
    headers: Vec<(String, Vec<u8>)>,
    data: Value,
}

/// How one request is cached.
struct Plan {
    key: String,
    ttl: Duration,
}

/// Caches the answers of `GET` routes (`CacheInterceptor`). For one controller or route with
/// `#[use_interceptors(CacheInterceptor)]`, for all with `APP_INTERCEPTOR`.
///
/// Unlike NestJS, a request with credentials (a header whose name contains `auth`, `cookie`, `token`, `session`,
/// `api-key`, `api_key`, `apikey`, `secret`, `jwt`, `access-key`, `access_key`, `credential`, `remote-user`,
/// `remote_user` or `forwarded-user`, or one of
/// [`CacheOptions::credential_header`](crate::CacheOptions::credential_header)) is neither read from the cache nor
/// stored, unless the route has [`cache_public`](crate::cache_public) or [`cache_key_by`](crate::cache_key_by). An
/// answer that depends on a client certificate, the address or another header needs
/// [`CacheOptions::vary_by`](crate::CacheOptions::vary_by) or [`cache_key_by`](crate::cache_key_by).
///
/// The body is part of no key, so a `GET` with `Transfer-Encoding`, or with a `Content-Length` other than `0`, is not
/// cached. A request can also carry a body that neither header announces (HTTP/2, or one built in process). The
/// request does not show that before the body is read, so such a request may be answered from the cache; its own
/// answer is stored only when the body turns out to be empty, without waiting for it, once the handler has run.
pub struct CacheInterceptor {
    cache: Arc<Cache>,
}

impl CacheInterceptor {
    /// Creates the interceptor over a cache, for applications that do not import the module.
    pub fn new(cache: Arc<Cache>) -> Self {
        Self { cache }
    }

    /// Returns how the request is cached, or `None` when it is not.
    fn plan(&self, ctx: &ExecutionContext) -> Option<Plan> {
        if ctx.get_type() != ContextType::Http {
            return None;
        }
        let http = ctx.switch_to_http().ok()?;
        let request = http.get_request();
        if request.method() != Method::GET || announces_body(request.headers()) {
            return None;
        }
        let uri = request.uri();
        let headers = request.headers();
        let authority = uri.authority().map(|authority| authority.as_str());
        let path = uri.path_and_query().map_or("/", |path| path.as_str());
        let host = text_values(headers, &pravel::HeaderName::from_static("host"))?;
        let length = path.len()
            + authority.map_or(0, str::len)
            + host.iter().map(|value| value.len()).sum::<usize>();
        if length > MAX_URL {
            return None;
        }

        let (handler, class) = (ctx.get_handler().metadata(), ctx.get_class().metadata());
        let ttl = handler.get(&TTL).or_else(|| class.get(&TTL)).copied();
        let ttl = ttl.unwrap_or_else(|| self.cache.default_ttl());
        if ttl.is_zero() {
            return None;
        }
        let public = handler
            .get(&PUBLIC)
            .or_else(|| class.get(&PUBLIC))
            .is_some();
        // The key of the method wins over that of its class, whichever kind each is.
        let fixed = handler.get(&KEY);
        let by = handler.get(&KEY_BY);
        let by = by.or_else(|| class.get(&KEY_BY).filter(|_| fixed.is_none()));
        // Only a key that is computed from the request can tell callers apart.
        if !public && by.is_none() && self.has_credentials(headers) {
            return None;
        }
        let key = match (by, fixed) {
            (Some(by), _) => by(ctx)?,
            (None, Some(key)) => key.clone(),
            (None, None) => {
                let accept = HeaderName::from_static("accept");
                let mut vary = Vec::new();
                for name in std::iter::once(&accept).chain(&self.cache.vary_by) {
                    vary.push((name.as_str(), text_values(headers, name)?));
                }
                // JSON keeps the parts apart, whatever text they hold.
                let parts = (
                    authority,
                    host,
                    path,
                    ctx.get_class().type_name(),
                    ctx.get_handler().name(),
                    vary,
                );
                format!("pravel-cache:http:{}", serde_json::to_string(&parts).ok()?)
            }
        };
        Some(Plan { key, ttl })
    }

    /// Tells whether a header of the request identifies its caller.
    fn has_credentials(&self, headers: &HeaderMap) -> bool {
        headers.keys().any(|name| {
            CREDENTIALS.iter().any(|part| name.as_str().contains(part))
                || self.cache.credential_headers.contains(name)
        })
    }

    /// Answers from the cache, or runs the rest of the pipeline and stores what it answered.
    async fn answer(
        &self,
        ctx: &ExecutionContext,
        next: CallHandler<'_>,
        plan: Plan,
    ) -> Result<Reply> {
        let cache = &self.cache;
        if let Some(bytes) = cache.read(&plan.key).await
            && let Some(reply) = replay(&bytes, "HIT")
        {
            return Ok(reply);
        }
        let mut member = cache.flights.join(Kind::Answer, &plan.key);
        match member.turn().await {
            Turn::Share(bytes) => {
                if let Some(reply) = replay(&bytes, "HIT") {
                    return Ok(reply);
                }
            }
            Turn::Lead => {
                if let Some(bytes) = cache.read(&plan.key).await
                    && let Some(reply) = replay(&bytes, "HIT")
                {
                    member.publish(Some(bytes));
                    return Ok(reply);
                }
            }
            Turn::Alone => {}
        }

        let reply = match next.handle().await {
            Ok(reply) => reply,
            Err(error) => {
                member.publish(None);
                return Err(error);
            }
        };
        let status = reply.status();
        if !reply.is_data()
            || status.is_some_and(|status| status != StatusCode::OK)
            || forbids_storing(reply.headers())
            || forbids_storing(&headers_of_context(ctx))
            || !has_no_body(ctx).await
        {
            member.publish(None);
            return Ok(mark(reply, "MISS"));
        }
        let headers = reply.headers();
        let headers: Vec<_> = headers
            .iter()
            .map(|(name, value)| (name.as_str().to_owned(), value.as_bytes().to_vec()))
            .collect();
        let answer = Answer {
            status: status.map(|status| status.as_u16()),
            headers,
            data: reply.into_value()?,
        };
        let null = answer.data.is_null();
        let bytes = Bytes::from(serde_json::to_vec(&answer)?);
        if null {
            member.publish(None);
        } else {
            member.publish(Some(bytes.clone()));
            cache
                .keep(&member, &plan.key, bytes.clone(), plan.ttl)
                .await;
        }
        // Read back from the stored text, so that a miss and a hit write the same answer.
        match replay(&bytes, "MISS") {
            Some(reply) => Ok(reply),
            None => Ok(mark(answer.into_reply(), "MISS")),
        }
    }
}

impl Injectable for CacheInterceptor {
    type Dependencies = (Arc<Cache>,);

    /// Takes the cache of the module. Never fails.
    async fn inject((cache,): Self::Dependencies) -> Result<Self> {
        Ok(Self::new(cache))
    }
}

impl Interceptor for CacheInterceptor {
    /// Answers a `GET` request from the cache when it can (`intercept`). Fails with the error of the rest of the
    /// pipeline, or when the data of the answer is no JSON.
    async fn intercept(&self, ctx: &ExecutionContext, next: CallHandler<'_>) -> Result<Reply> {
        let id = Arc::as_ptr(&self.cache).addr();
        let before = ctx.extension::<Entered>().unwrap_or_default();
        if before.0.contains(&id) {
            return next.handle().await;
        }
        let Some(plan) = self.plan(ctx) else {
            return next.handle().await;
        };
        let mut inside = before.clone();
        inside.0.push(id);
        ctx.set_extension(inside);
        let result = self.answer(ctx, next, plan).await;
        ctx.set_extension(before);
        result
    }
}

impl Answer {
    /// Builds the reply that was stored. A header that cannot be read is left out, which only a foreign entry has.
    fn into_reply(self) -> Reply {
        let mut reply = Reply::data(self.data);
        if let Some(status) = self.status.and_then(|code| StatusCode::from_u16(code).ok()) {
            reply = reply.with_status(status);
        }
        for (name, value) in self.headers {
            let name = HeaderName::from_bytes(name.as_bytes());
            let value = HeaderValue::from_bytes(&value);
            if let (Ok(name), Ok(value)) = (name, value) {
                reply = reply.append_header(name, value);
            }
        }
        reply
    }
}

/// Builds the reply of a stored answer, or `None` when the entry holds something else.
fn replay(bytes: &[u8], mark_as: &'static str) -> Option<Reply> {
    match serde_json::from_slice::<Answer>(bytes) {
        Ok(answer) => Some(mark(answer.into_reply(), mark_as)),
        Err(_) => {
            tracing::warn!("a cached entry is no answer; it is a miss");
            None
        }
    }
}

/// Sets `X-Cache`.
fn mark(reply: Reply, value: &'static str) -> Reply {
    reply.with_header(X_CACHE, HeaderValue::from_static(value))
}

/// Returns the values of a header as text, or `None` when one is not visible ASCII: such a request is not cached,
/// because its key could not tell the values apart.
pub(crate) fn text_values<'a>(headers: &'a HeaderMap, name: &HeaderName) -> Option<Vec<&'a str>> {
    let values = headers.get_all(name).iter();
    values.map(|value| value.to_str().ok()).collect()
}

/// Tells whether the headers say that a body follows.
fn announces_body(headers: &HeaderMap) -> bool {
    let lengths = headers.get_all("content-length");
    headers.contains_key("transfer-encoding") || lengths.iter().any(|length| length != "0")
}

/// Tells whether the body is known to be empty. It reads what has arrived and never waits: a body that is still
/// open, was taken as a stream or cannot be read counts as not empty.
async fn has_no_body(ctx: &ExecutionContext) -> bool {
    let request = ctx.switch_to_http().ok();
    let Some(request) = request.map(|http| http.get_request()) else {
        return false;
    };
    read_nothing(request).await
}

/// Polls the body once. See [`has_no_body`].
async fn read_nothing(request: &HttpRequest) -> bool {
    let mut read = pin!(request.bytes());
    poll_fn(|cx| {
        let read = read.as_mut().poll(cx);
        Poll::Ready(matches!(read, Poll::Ready(Ok(body)) if body.is_empty()))
    })
    .await
}

/// Returns the headers that guards and the handler set on the context, and leaves them there.
fn headers_of_context(ctx: &ExecutionContext) -> HeaderMap {
    let mut headers = HeaderMap::new();
    ctx.apply_response_headers(&mut headers);
    for (name, value) in &headers {
        ctx.set_response_header(name.clone(), value.clone());
    }
    headers
}

/// Tells whether the headers of an answer say that it belongs to one caller or one kind of request.
fn forbids_storing(headers: &HeaderMap) -> bool {
    let own = |name: &str| headers.contains_key(name);
    let directives = headers.get_all("cache-control").iter();
    own("set-cookie")
        || own("vary")
        || directives.into_iter().any(|value| {
            // A value that cannot be read is not stored.
            value.to_str().map_or(true, |value| {
                value.split(',').any(|directive| {
                    let name = directive.split('=').next().unwrap_or_default().trim();
                    ["private", "no-store", "no-cache"]
                        .iter()
                        .any(|forbidden| name.eq_ignore_ascii_case(forbidden))
                })
            })
        })
}
