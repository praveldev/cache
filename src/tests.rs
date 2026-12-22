//! Tests of the rules CA-1 to CA-21 of the design notes, named after them.
//!
//! The rules about time run on paused Tokio time. Callers that have to meet are held at a gate, never by a delay of
//! real time.

use std::{
    cell::RefCell,
    collections::HashMap,
    error::Error,
    fmt::{self, Write},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use pravel::{
    AxumAdapter, BadRequestException, BoxFuture, Bytes, CanActivate, ExecutionContext, HeaderName,
    HeaderValue, Module, PipeTransform, Reply, Result, StatusCode, StreamableFile, Value,
    VersioningOptions, controller, injectable, module,
};
use pravel_testing::{Test, TestAgent, TestRequest, TestResponse, request};
use serde::Deserialize;
use serde_json::json;
use tokio::{
    sync::{Semaphore, oneshot},
    task::JoinHandle,
    time::{advance, sleep},
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use crate::{
    Cache, CacheError, CacheInterceptor, CacheModule, CacheOptions, CacheStore, MemoryCacheStore,
    cache_key, cache_key_by, cache_public, cache_ttl, interceptor::text_values,
};

// ---------------------------------------------------------------------------------------------------------------
// The log of a test
// ---------------------------------------------------------------------------------------------------------------

thread_local! {
    /// The events of the current thread, while a test captures them.
    static SINK: RefCell<Option<Vec<(Level, String)>>> = const { RefCell::new(None) };
}

/// Writes the fields of an event as text.
struct Text(String);

impl Visit for Text {
    /// Appends every field.
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let _ = write!(self.0, " {}={value:?}", field.name());
    }
}

/// The global subscriber: keeps the events of the threads that capture.
struct Router;

impl Subscriber for Router {
    /// Accepts the events of this crate, so that no other library fills the log.
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target().starts_with("pravel_cache")
    }

    /// Gives every span the same id: spans are not looked at.
    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    /// Ignores recorded values of spans.
    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    /// Ignores the relations between spans.
    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    /// Keeps the event when the current thread captures.
    fn event(&self, event: &Event<'_>) {
        SINK.with_borrow_mut(|sink| {
            if let Some(events) = sink {
                let mut text = Text(String::new());
                event.record(&mut text);
                events.push((*event.metadata().level(), text.0));
            }
        });
    }

    /// Does nothing: spans are not looked at.
    fn enter(&self, _span: &span::Id) {}

    /// Does nothing: spans are not looked at.
    fn exit(&self, _span: &span::Id) {}
}

/// Starts capturing the events of the current thread.
fn capture() {
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    INSTALLED.call_once(|| {
        // Fails only when another global subscriber exists, and then there is nothing to capture with.
        let _ = tracing::subscriber::set_global_default(Router);
    });
    SINK.with_borrow_mut(|sink| *sink = Some(Vec::new()));
}

/// Returns the captured texts of one level.
fn logged(level: Level) -> Vec<String> {
    SINK.with_borrow(|sink| {
        let events = sink.iter().flatten();
        let of_level = events.filter(|(found, _)| *found == level);
        of_level.map(|(_, text)| text.clone()).collect()
    })
}

// ---------------------------------------------------------------------------------------------------------------
// A store that can be made to fail
// ---------------------------------------------------------------------------------------------------------------

/// How the store of a test behaves.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
enum Mode {
    /// Works.
    #[default]
    Up,
    /// Answers with an error.
    Broken,
    /// Never answers.
    Silent,
}

/// What the store of a test and its test share.
#[derive(Default)]
struct Switch {
    mode: Mutex<Mode>,
    /// The operations that arrived, as `get k`.
    calls: Mutex<Vec<String>>,
    /// While set, `set` waits for a permit of `release` before it writes.
    hold_set: AtomicBool,
    release: Permits,
    /// How long `clear` takes.
    clear_takes: Mutex<Duration>,
}

/// A semaphore that starts without permits.
struct Permits(Semaphore);

impl Default for Permits {
    /// Creates it closed.
    fn default() -> Self {
        Self(Semaphore::new(0))
    }
}

impl Switch {
    /// Changes how the store behaves.
    fn set_mode(&self, mode: Mode) {
        *self.mode.lock().unwrap() = mode;
    }

    /// Returns the operations so far and forgets them.
    fn calls(&self) -> Vec<String> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }
}

/// A memory store behind a switch.
struct Flaky {
    inner: MemoryCacheStore,
    switch: Arc<Switch>,
}

impl Flaky {
    /// Creates a working store and its switch.
    fn new() -> (Self, Arc<Switch>) {
        let switch = Arc::new(Switch::default());
        let store = Self {
            inner: MemoryCacheStore::new(1 << 20),
            switch: switch.clone(),
        };
        (store, switch)
    }

    /// Notes an operation and behaves as the switch says.
    async fn gate(&self, call: String) -> std::result::Result<(), CacheError> {
        self.switch.calls.lock().unwrap().push(call);
        let mode = *self.switch.mode.lock().unwrap();
        match mode {
            Mode::Up => Ok(()),
            Mode::Broken => Err(CacheError::new("connection refused")),
            Mode::Silent => std::future::pending().await,
        }
    }
}

impl CacheStore for Flaky {
    /// Reads, unless the switch says otherwise.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Bytes>, CacheError>> {
        Box::pin(async move {
            self.gate(format!("get {key}")).await?;
            self.inner.get(key).await
        })
    }

    /// Writes, unless the switch says otherwise.
    fn set<'a>(
        &'a self,
        key: &'a str,
        value: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<(), CacheError>> {
        Box::pin(async move {
            self.gate(format!("set {key}")).await?;
            if self.switch.hold_set.load(Ordering::SeqCst) {
                self.switch.release.0.acquire().await.unwrap().forget();
            }
            self.inner.set(key, value, ttl).await
        })
    }

    /// Removes, unless the switch says otherwise.
    fn del<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), CacheError>> {
        Box::pin(async move {
            self.gate(format!("del {key}")).await?;
            self.inner.del(key).await
        })
    }

    /// Clears, unless the switch says otherwise.
    fn clear(&self) -> BoxFuture<'_, Result<(), CacheError>> {
        Box::pin(async move {
            self.gate("clear".to_owned()).await?;
            let takes = *self.switch.clear_takes.lock().unwrap();
            sleep(takes).await;
            self.inner.clear().await
        })
    }
}

/// Creates a cache over a store with a switch.
fn flaky_cache() -> (Arc<Cache>, Arc<Switch>) {
    let (store, switch) = Flaky::new();
    let cache = Cache::new(CacheOptions::new().store(store));
    (Arc::new(cache), switch)
}

/// Creates a cache with the default options.
fn cache() -> Arc<Cache> {
    Arc::new(Cache::new(CacheOptions::new()))
}

// ---------------------------------------------------------------------------------------------------------------
// The service
// ---------------------------------------------------------------------------------------------------------------

/// A computation that waits until the test lets it go.
struct Computation {
    /// How often it started.
    started: Arc<AtomicUsize>,
    /// One permit lets one computation end.
    gate: Arc<Semaphore>,
}

impl Computation {
    /// Creates one that waits.
    fn new() -> Self {
        Self {
            started: Arc::default(),
            gate: Arc::new(Semaphore::new(0)),
        }
    }

    /// Starts a `wrap` of `key` that returns `value`, or fails when `value` is `None`.
    fn wrap(
        &self,
        cache: &Arc<Cache>,
        key: &'static str,
        value: Option<u32>,
    ) -> JoinHandle<Result<u32>> {
        let (cache, started, gate) = (cache.clone(), self.started.clone(), self.gate.clone());
        tokio::spawn(async move {
            cache
                .wrap(key, None, || async move {
                    started.fetch_add(1, Ordering::SeqCst);
                    gate.acquire().await.unwrap().forget();
                    value.ok_or_else(|| BadRequestException::new("no value").into())
                })
                .await
        })
    }

    /// Returns how many computations started.
    fn started(&self) -> usize {
        self.started.load(Ordering::SeqCst)
    }

    /// Lets `count` computations end.
    fn release(&self, count: usize) {
        self.gate.add_permits(count);
    }
}

/// Lets every task run until it waits. The clock is paused, so this takes no real time.
async fn settle() {
    sleep(Duration::from_millis(1)).await;
}

/// CA-1: an entry is gone after its time to live, which is 5 seconds when nothing else is said.
#[tokio::test(start_paused = true)]
async fn ca_1_entries_expire() {
    let cache = cache();
    cache.set("default", &1, None).await.unwrap();
    cache
        .set("long", &2, Duration::from_secs(60))
        .await
        .unwrap();
    advance(Duration::from_millis(4999)).await;
    assert_eq!(cache.get::<u32>("default").await, Some(1));
    advance(Duration::from_millis(1)).await;
    assert_eq!(cache.get::<u32>("default").await, None);
    assert_eq!(cache.get::<u32>("long").await, Some(2));
    advance(Duration::from_secs(60)).await;
    assert_eq!(cache.get::<u32>("long").await, None);

    cache.set("ever", &3, Duration::MAX).await.unwrap();
    assert_eq!(cache.get::<u32>("ever").await, Some(3));
    cache.set("ever", &3, Duration::ZERO).await.unwrap();
    assert_eq!(cache.get::<u32>("ever").await, None);
}

/// CA-2: memory is bounded by bytes, and an entry that is too large is not stored and removes the older one.
#[tokio::test(start_paused = true)]
async fn ca_2_memory_is_bounded() {
    capture();
    let small = Cache::new(CacheOptions::new().max_entry_bytes(16));
    small.set("k", "short", None).await.unwrap();
    assert_eq!(small.get::<String>("k").await.as_deref(), Some("short"));
    small
        .set("k", "much longer than sixteen", None)
        .await
        .unwrap();
    assert_eq!(small.get::<String>("k").await, None);
    let debug = logged(Level::DEBUG);
    assert_eq!(debug.len(), 1, "{debug:?}");
    assert!(debug[0].contains("max_entry_bytes"), "{debug:?}");

    let store = MemoryCacheStore::new(1000);
    let value = Bytes::from(vec![0; 100]);
    for index in 0..100 {
        let key = format!("key{index}");
        let ttl = Duration::from_secs(60);
        store.set(&key, value.clone(), ttl).await.unwrap();
    }
    let mut kept = 0;
    for index in 0..100 {
        kept += usize::from(store.get(&format!("key{index}")).await.unwrap().is_some());
    }
    assert!(kept <= 10, "{kept} entries of 100 bytes in 1000 bytes");
    let ttl = Duration::from_secs(60);
    store
        .set("heavy", Bytes::from_static(b"a"), ttl)
        .await
        .unwrap();
    store
        .set("heavy", Bytes::from(vec![0; 2000]), ttl)
        .await
        .unwrap();
    assert_eq!(store.get("heavy").await.unwrap(), None);
}

/// CA-3: `get` never fails; a value of another shape is a miss with a warning that does not quote it.
#[tokio::test(start_paused = true)]
async fn ca_3_get_never_fails() {
    capture();
    let (cache, switch) = flaky_cache();
    cache.set("k", "secret-text", None).await.unwrap();
    assert_eq!(cache.get::<u32>("k").await, None);
    let warnings = logged(Level::WARN);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(!warnings[0].contains("secret"), "{warnings:?}");
    assert_eq!(cache.get::<String>("missing").await, None);
    switch.set_mode(Mode::Broken);
    assert_eq!(cache.get::<String>("k").await, None);
}

/// CA-4: `wrap` stores what was computed, returns errors without storing them, and a failing store never fails it.
#[tokio::test(start_paused = true)]
async fn ca_4_wrap_stores_values_only() {
    let (cache, switch) = flaky_cache();
    let value = cache.wrap("k", None, || async { Ok(7_u32) }).await.unwrap();
    assert_eq!(value, 7);
    assert_eq!(cache.get::<u32>("k").await, Some(7));
    let value = cache.wrap("k", None, || async { Ok(8_u32) }).await.unwrap();
    assert_eq!(value, 7);

    let failed = cache
        .wrap("e", None, || async {
            Err::<u32, _>(BadRequestException::new("no").into())
        })
        .await;
    assert!(failed.is_err());
    assert_eq!(cache.get::<u32>("e").await, None);

    switch.set_mode(Mode::Broken);
    let value = cache.wrap("k", None, || async { Ok(9_u32) }).await.unwrap();
    assert_eq!(value, 9);
}

/// CA-5: fifty callers share one computation, also when the store is down.
#[tokio::test(start_paused = true)]
async fn ca_5_callers_share_one_computation() {
    for mode in [Mode::Up, Mode::Broken, Mode::Silent] {
        let (cache, switch) = flaky_cache();
        switch.set_mode(mode);
        let computation = Computation::new();
        let callers: Vec<_> = (0..50)
            .map(|_| computation.wrap(&cache, "k", Some(4)))
            .collect();
        sleep(Duration::from_secs(2)).await;
        computation.release(50);
        for caller in callers {
            assert_eq!(caller.await.unwrap().unwrap(), 4, "{mode:?}");
        }
        assert_eq!(computation.started(), 1, "{mode:?}");
        assert_eq!(cache.flights.len(), 0);
    }
}

/// CA-5: when the first caller is dropped, one of the others takes its place.
#[tokio::test(start_paused = true)]
async fn ca_5_a_dropped_leader_is_replaced() {
    let cache = cache();
    let computation = Computation::new();
    let first = computation.wrap(&cache, "k", Some(1));
    settle().await;
    let others: Vec<_> = (0..5)
        .map(|_| computation.wrap(&cache, "k", Some(2)))
        .collect();
    settle().await;
    assert_eq!(computation.started(), 1);
    first.abort();
    settle().await;
    assert_eq!(computation.started(), 2);
    computation.release(1);
    for other in others {
        assert_eq!(other.await.unwrap().unwrap(), 2);
    }
    assert_eq!(computation.started(), 2);
    assert_eq!(cache.flights.len(), 0);
}

/// CA-5: when the first computation fails, each other caller computes for itself, at once; what they compute is
/// stored, and a later caller starts anew.
#[tokio::test(start_paused = true)]
async fn ca_5_after_a_failure_each_computes_at_once() {
    let cache = cache();
    let computation = Computation::new();
    let first = computation.wrap(&cache, "k", None);
    settle().await;
    let others: Vec<_> = (0..5)
        .map(|_| computation.wrap(&cache, "k", Some(2)))
        .collect();
    settle().await;
    computation.release(1);
    settle().await;
    assert_eq!(computation.started(), 6);
    computation.release(5);
    assert!(first.await.unwrap().is_err());
    for other in others {
        assert_eq!(other.await.unwrap().unwrap(), 2);
    }
    assert_eq!(cache.get::<u32>("k").await, Some(2));
    assert_eq!(cache.flights.len(), 0);
}

/// CA-6: after `del`, `set` or `clear` during a computation the waiting callers still get its value, and it is not
/// stored.
#[tokio::test(start_paused = true)]
async fn ca_6_an_old_value_does_not_come_back() {
    for write in ["del", "set", "clear"] {
        let cache = cache();
        let computation = Computation::new();
        let callers: Vec<_> = (0..3)
            .map(|_| computation.wrap(&cache, "k", Some(1)))
            .collect();
        settle().await;
        match write {
            "del" => cache.del("k").await.unwrap(),
            "set" => cache.set("k", &9, None).await.unwrap(),
            _ => cache.clear().await.unwrap(),
        }
        computation.release(1);
        for caller in callers {
            assert_eq!(caller.await.unwrap().unwrap(), 1, "{write}");
        }
        let kept = (write == "set").then_some(9);
        assert_eq!(cache.get::<u32>("k").await, kept, "{write}");
        assert_eq!(computation.started(), 1, "{write}");
    }
}

/// CA-6: `del` waits for a value that is being stored, so that it cannot land after the removal.
#[tokio::test(start_paused = true)]
async fn ca_6_del_waits_for_a_running_store() {
    let (cache, switch) = flaky_cache();
    switch.hold_set.store(true, Ordering::SeqCst);
    let computation = Computation::new();
    let caller = computation.wrap(&cache, "k", Some(1));
    computation.release(1);
    settle().await;
    let remover = tokio::spawn({
        let cache = cache.clone();
        async move { cache.del("k").await }
    });
    settle().await;
    assert!(!remover.is_finished());
    switch.release.0.add_permits(1);
    remover.await.unwrap().unwrap();
    caller.await.unwrap().unwrap();
    assert_eq!(cache.get::<u32>("k").await, None);
}

/// CA-7: a store that does not answer counts as failed, reading and storing skip it for 5 seconds, writes of the
/// caller always try, and one warning and one info event tell the story.
#[tokio::test(start_paused = true)]
async fn ca_7_a_silent_store_is_skipped() {
    capture();
    let (cache, switch) = flaky_cache();
    switch.set_mode(Mode::Silent);
    assert_eq!(cache.get::<u32>("k").await, None);
    assert_eq!(switch.calls(), ["get k"]);

    assert_eq!(cache.get::<u32>("k").await, None);
    let value = cache.wrap("k", None, || async { Ok(1_u32) }).await.unwrap();
    assert_eq!(value, 1);
    assert_eq!(switch.calls(), Vec::<String>::new());

    let error = cache.del("k").await.unwrap_err();
    let text = "the cache store did not answer within 500ms";
    assert_eq!(error.to_string(), text);
    assert!(cache.set("k", &1, None).await.is_err());
    assert!(cache.clear().await.is_err());
    assert_eq!(switch.calls(), ["del k", "set k", "clear"]);
    assert_eq!(logged(Level::WARN).len(), 1);
    assert_eq!(logged(Level::INFO).len(), 0);

    switch.set_mode(Mode::Up);
    advance(Duration::from_secs(5)).await;
    cache.set("k", &2, None).await.unwrap();
    assert_eq!(cache.get::<u32>("k").await, Some(2));
    assert_eq!(logged(Level::WARN).len(), 1);
    assert_eq!(logged(Level::INFO).len(), 1);
}

/// CA-7: `clear` may take longer than `store_timeout`, and one that takes too long starts no pause.
#[tokio::test(start_paused = true)]
async fn ca_7_clear_has_its_own_limit() {
    let (cache, switch) = flaky_cache();
    cache.set("k", &1, None).await.unwrap();
    *switch.clear_takes.lock().unwrap() = Duration::from_secs(30);
    cache.clear().await.unwrap();
    assert_eq!(cache.get::<u32>("k").await, None);

    *switch.clear_takes.lock().unwrap() = Duration::from_secs(120);
    let error = cache.clear().await.unwrap_err();
    let text = "the cache store did not answer within 60s";
    assert_eq!(error.to_string(), text);
    switch.calls();
    assert_eq!(cache.get::<u32>("k").await, None);
    assert_eq!(switch.calls(), ["get k"]);
}

/// CA-X6: the texts of the errors at run time name neither the value nor anything of the cause of a bad value.
#[tokio::test(start_paused = true)]
async fn ca_x6_error_texts() {
    let (cache, switch) = flaky_cache();
    switch.set_mode(Mode::Broken);
    let error = cache.del("k").await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "the cache store failed: connection refused"
    );
    assert!(error.source().is_some());
    switch.set_mode(Mode::Up);
    let value = HashMap::from([((1, 2), "secret")]);
    let error = cache.set("products", &value, None).await.unwrap_err();
    let text = "the value of `products` cannot be stored as JSON";
    assert_eq!(error.to_string(), text);
    assert!(!format!("{error:?}").contains("secret"), "{error:?}");
}

/// Checks the contract that every store keeps. `wait` lets the time to live pass.
async fn store_contract<F: Future<Output = ()>>(
    store: &dyn CacheStore,
    ttl: Duration,
    wait: impl FnOnce() -> F,
) {
    let long = Duration::from_secs(60);
    assert_eq!(store.get("a").await.unwrap(), None);
    store
        .set("a", Bytes::from_static(b"1"), long)
        .await
        .unwrap();
    store
        .set("b", Bytes::from_static(b"2"), long)
        .await
        .unwrap();
    assert_eq!(store.get("a").await.unwrap().as_deref(), Some(&b"1"[..]));
    store
        .set("a", Bytes::from_static(b"3"), long)
        .await
        .unwrap();
    assert_eq!(store.get("a").await.unwrap().as_deref(), Some(&b"3"[..]));
    store.del("a").await.unwrap();
    store.del("a").await.unwrap();
    assert_eq!(store.get("a").await.unwrap(), None);
    store.set("c", Bytes::from_static(b"4"), ttl).await.unwrap();
    wait().await;
    assert_eq!(store.get("c").await.unwrap(), None);
    assert!(store.get("b").await.unwrap().is_some());
    store.clear().await.unwrap();
    assert_eq!(store.get("b").await.unwrap(), None);
}

/// The memory store keeps the contract of stores.
#[tokio::test(start_paused = true)]
async fn the_memory_store_keeps_the_contract() {
    let store = MemoryCacheStore::new(1 << 20);
    let ttl = Duration::from_secs(1);
    store_contract(&store, ttl, || advance(ttl)).await;
}

// ---------------------------------------------------------------------------------------------------------------
// The application of the interceptor
// ---------------------------------------------------------------------------------------------------------------

/// Counts the runs of the handlers, and holds those that wait.
pub struct Runs {
    count: AtomicUsize,
    gate: Permits,
}

/// Counts the runs of the pipe of `/items/piped`, which one test uses.
static PIPED: AtomicUsize = AtomicUsize::new(0);

#[injectable]
impl Runs {
    /// Creates counters at zero and a closed gate.
    fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            gate: Permits::default(),
        }
    }

    /// Counts one run and returns its number, from 1.
    fn next(&self) -> usize {
        self.count.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Returns the runs so far.
    fn count(&self) -> usize {
        self.count.load(Ordering::SeqCst)
    }

    /// Waits until the test lets one handler go.
    async fn wait(&self) {
        self.gate.0.acquire().await.unwrap().forget();
    }
}

/// Returns a header of the request as text.
fn header_of(ctx: &ExecutionContext, name: &str) -> Option<String> {
    let request = ctx.switch_to_http().ok()?.get_request();
    let value = request.headers().get(name)?;
    value.to_str().ok().map(str::to_owned)
}

/// Returns who calls, from whichever of the credentials the request has.
fn caller(ctx: &ExecutionContext) -> String {
    ["authorization", "cookie", "x-api-key", "x-user"]
        .iter()
        .find_map(|name| header_of(ctx, name))
        .unwrap_or_else(|| "nobody".to_owned())
}

/// Lets only callers with credentials in.
#[injectable]
pub struct SignedIn;

impl CanActivate for SignedIn {
    /// Refuses the caller without any.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        Ok(caller(ctx) != "nobody")
    }
}

/// Refuses a request with `x-deny`, which is not part of any key.
#[injectable]
pub struct Deny;

impl CanActivate for Deny {
    /// Refuses when the header is there.
    async fn can_activate(&self, ctx: &ExecutionContext) -> Result<bool> {
        Ok(header_of(ctx, "x-deny").is_none())
    }
}

/// Counts that it ran, and passes the value on.
struct Counting;

impl Counting {
    /// Creates the pipe.
    fn new() -> Self {
        Self
    }
}

impl PipeTransform<Value> for Counting {
    type Output = Value;

    /// Returns the value.
    async fn transform(&self, value: Value, _: &pravel::ArgumentMetadata) -> Result<Value> {
        PIPED.fetch_add(1, Ordering::SeqCst);
        Ok(value)
    }
}

/// The routes under test.
#[controller("items")]
#[use_interceptors(CacheInterceptor)]
impl Items {
    /// Takes what the routes use.
    fn constructor(runs: Runs, cache: Cache);

    /// Answers with the number of the run and the caller.
    #[get]
    fn list(#[context] ctx: ExecutionContext) -> Value {
        json!({ "run": self.runs.next(), "who": caller(&ctx), "b": 1, "a": [1.5, null] })
    }

    /// The same behind a guard.
    #[get("me")]
    #[use_guards(SignedIn)]
    fn me(#[context] ctx: ExecutionContext) -> String {
        format!("{} {}", self.runs.next(), caller(&ctx))
    }

    /// The same for everyone.
    #[get("public")]
    #[apply(cache_public())]
    fn public(#[context] ctx: ExecutionContext) -> String {
        format!("{} {}", self.runs.next(), caller(&ctx))
    }

    /// Keyed by the user; anonymous requests are not cached.
    #[get("by-user")]
    #[apply(cache_key_by(|ctx| header_of(ctx, "authorization").map(|user| format!("by:{user}"))))]
    fn by_user(#[context] ctx: ExecutionContext) -> String {
        format!("{} {}", self.runs.next(), caller(&ctx))
    }

    /// Stored under one fixed key, whatever the path.
    #[get("fixed/:id")]
    #[apply(cache_key("products"))]
    fn fixed(id: u32) -> String {
        format!("{} {id}", self.runs.next())
    }

    /// Lives two seconds.
    #[get("short")]
    #[apply(cache_ttl(Duration::from_secs(2)))]
    fn short() -> usize {
        self.runs.next()
    }

    /// Is not cached: its time to live is zero.
    #[get("zero")]
    #[apply(cache_ttl(Duration::ZERO))]
    fn zero() -> usize {
        self.runs.next()
    }

    /// Sets a cookie on the reply.
    #[get("set-cookie")]
    fn set_cookie() -> Reply {
        let cookie = HeaderValue::from_static("session=1");
        Reply::data(self.runs.next())
            .with_header(pravel::HeaderName::from_static("set-cookie"), cookie)
    }

    /// Sets a cookie through the context.
    #[get("context-cookie")]
    fn context_cookie(#[context] ctx: ExecutionContext) -> usize {
        let cookie = HeaderValue::from_static("session=1");
        ctx.set_response_header(HeaderName::from_static("set-cookie"), cookie);
        self.runs.next()
    }

    /// Says what it varies by.
    #[get("vary")]
    fn vary() -> Reply {
        with(self.runs.next(), "vary", "x-user")
    }

    /// Is private.
    #[get("private")]
    fn private() -> Reply {
        with(
            self.runs.next(),
            "cache-control",
            "max-age=5, Private=\"x\"",
        )
    }

    /// Must not be stored.
    #[get("no-store")]
    fn no_store() -> Reply {
        with(self.runs.next(), "cache-control", "no-store")
    }

    /// Must not be used without asking.
    #[get("no-cache")]
    fn no_cache() -> Reply {
        with(self.runs.next(), "cache-control", "no-cache")
    }

    /// Has headers that may be stored, and an explicit 200.
    #[get("headers")]
    fn headers() -> Reply {
        with(self.runs.next(), "cache-control", "max-age=60")
            .with_status(StatusCode::OK)
            .with_header(
                HeaderName::from_static("x-total"),
                HeaderValue::from_static("9"),
            )
    }

    /// Has another status.
    #[get("accepted")]
    fn accepted() -> Reply {
        Reply::data(self.runs.next()).with_status(StatusCode::ACCEPTED)
    }

    /// Answers `null`.
    #[get("null")]
    fn null() -> Option<u8> {
        self.runs.next();
        None
    }

    /// Answers with a stream.
    #[get("stream")]
    fn stream() -> StreamableFile {
        self.runs.next();
        StreamableFile::new("file")
    }

    /// Fails.
    #[get("error")]
    fn error() -> Result<u8> {
        self.runs.next();
        Err(BadRequestException::new("no").into())
    }

    /// Behind a guard that does not look at credentials.
    #[get("guarded")]
    #[use_guards(Deny)]
    fn guarded() -> usize {
        self.runs.next()
    }

    /// Has a parameter with a pipe.
    #[get("piped")]
    fn piped(#[query("q", Counting::new())] q: Value) -> Value {
        self.runs.next();
        q
    }

    /// Waits for the test.
    #[get("slow")]
    async fn slow() -> usize {
        let run = self.runs.next();
        self.runs.wait().await;
        run
    }

    /// Waits for the test and answers what only one caller may see.
    #[get("slow-private")]
    async fn slow_private() -> Reply {
        let run = self.runs.next();
        self.runs.wait().await;
        with(run, "cache-control", "private")
    }

    /// Calls `wrap` with the key of its own route.
    #[get("wrapping")]
    #[apply(cache_key("own"))]
    async fn wrapping() -> Result<usize> {
        self.cache
            .wrap("own", None, || async { Ok(self.runs.next()) })
            .await
    }

    /// Is not a `GET`.
    #[post]
    fn create() -> usize {
        self.runs.next()
    }
}

/// Returns a reply with one header.
fn with(value: usize, name: &'static str, header: &'static str) -> Reply {
    Reply::data(value).with_header(
        HeaderName::from_static(name),
        HeaderValue::from_static(header),
    )
}

/// The application of most tests.
#[module(
    imports = [CacheModule],
    providers = [Runs],
    controllers = [Items],
    exports = [Runs, Cache]
)]
struct App;

/// A started application of a test.
struct Started<M: Module> {
    app: pravel::App<M, AxumAdapter>,
    agent: TestAgent,
}

impl<M: Module> Started<M> {
    /// Sends `GET path` with headers.
    async fn get(&self, path: &str, headers: &[(&str, &str)]) -> TestResponse {
        send(with_headers(self.agent.get(path), headers)).await
    }
}

/// Adds headers to a request.
fn with_headers(request: TestRequest, headers: &[(&str, &str)]) -> TestRequest {
    headers.iter().fold(request, |request, (name, value)| {
        request.header(name, value)
    })
}

/// Sends a request.
async fn send(request: TestRequest) -> TestResponse {
    request.send().await.unwrap()
}

/// Creates and initializes an application.
async fn start<M: Module>(configure: impl FnOnce(&mut pravel::App<M, AxumAdapter>)) -> Started<M> {
    let module = Test::create_testing_module::<M>().compile().await.unwrap();
    let mut app = module.create_application();
    configure(&mut app);
    app.init().await.unwrap();
    let agent = request(&app);
    Started { app, agent }
}

/// Starts the application of most tests.
async fn items() -> Started<App> {
    start(|_| {}).await
}

impl Started<App> {
    /// Returns the runs of the handlers.
    fn runs(&self) -> Arc<Runs> {
        self.app.get::<Runs>()
    }
}

/// Returns `X-Cache` of a response.
fn x_cache(response: &TestResponse) -> Option<&str> {
    let value = response.headers.get("x-cache")?;
    value.to_str().ok()
}

/// CA-8: only `GET` requests with a URL of 2,048 bytes at most are cached.
#[tokio::test]
async fn ca_8_only_get_requests() {
    let app = items().await;
    for _ in 0..2 {
        let response = send(app.agent.post("/items")).await;
        assert_eq!(x_cache(&response), None);
        let head = send(app.agent.method(pravel::Method::HEAD, "/items")).await;
        assert_eq!(x_cache(&head), None);
        let long = format!("/items?x={}", "a".repeat(2048));
        assert_eq!(x_cache(&app.get(&long, &[]).await), None);
    }
    assert_eq!(app.runs().count(), 6);
}

/// CA-8: a `GET` that announces a body neither reads nor stores an entry; a length of zero announces none.
#[tokio::test]
async fn ca_8_a_get_with_a_body_is_not_cached() {
    let app = items().await;
    let announced = [("content-length", "1"), ("transfer-encoding", "chunked")];
    for header in announced {
        let response = send(app.agent.get("/items").header(header.0, header.1).body("x")).await;
        assert_eq!(x_cache(&response), None, "{header:?}");
    }
    let plain = app.get("/items", &[]).await;
    assert_eq!(x_cache(&plain), Some("MISS"));
    for header in announced {
        let response = send(app.agent.get("/items").header(header.0, header.1).body("x")).await;
        assert_eq!(x_cache(&response), None, "{header:?}");
        assert_ne!(response.body, plain.body, "{header:?}");
    }
    let zero = app.get("/items", &[("content-length", "0")]).await;
    assert_eq!(x_cache(&zero), Some("HIT"));
    assert_eq!(zero.body, plain.body);
    let first = app.get("/items?n", &[("content-length", "0")]).await;
    let second = app.get("/items?n", &[("content-length", "0")]).await;
    assert_eq!(
        (x_cache(&first), x_cache(&second)),
        (Some("MISS"), Some("HIT"))
    );
}

/// CA-8: the answer to a body that no header announces is not stored.
#[tokio::test]
async fn ca_8_an_unannounced_body_is_not_stored() {
    let app = items().await;
    let with_body = send(app.agent.get("/items").body("x")).await;
    assert_eq!(x_cache(&with_body), Some("MISS"));
    let plain = app.get("/items", &[]).await;
    assert_eq!(x_cache(&plain), Some("MISS"));
    assert_ne!(plain.body, with_body.body);
}

/// CA-9: a request with credentials is neither read nor stored, over HTTP and behind a guard, so that no user gets
/// the answer of another.
#[tokio::test]
async fn ca_9_credentials_are_not_cached() {
    let app = items().await;
    let anonymous = app.get("/items", &[]).await;
    assert_eq!(x_cache(&anonymous), Some("MISS"));
    for name in [
        "authorization",
        "cookie",
        "x-api-key",
        "apikey",
        "api_key",
        "x-auth-user",
        "x-csrf-token",
        "x-session-id",
        "proxy-authorization",
        "x-client-secret",
        "x-jwt-assertion",
        "access-key",
        "x-access_key",
        "x-goog-credential",
        "remote-user",
        "x-remote_user",
        "x-forwarded-user",
    ] {
        for user in ["ann", "bob", "ann"] {
            let response = app.get("/items", &[(name, user)]).await;
            assert_eq!(x_cache(&response), None, "{name}");
        }
    }
    assert_eq!(app.runs().count(), 1 + 17 * 3);
    // `User-Agent` is no credential.
    let agent = app.get("/items", &[("user-agent", "curl")]).await;
    assert_eq!(x_cache(&agent), Some("HIT"));
    // None of those answers replaced the anonymous one.
    let again = app.get("/items", &[]).await;
    assert_eq!(again.body, anonymous.body);

    for name in ["authorization", "cookie", "x-api-key"] {
        let ann = app.get("/items/me", &[(name, "ann")]).await;
        let bob = app.get("/items/me", &[(name, "bob")]).await;
        assert!(ann.text().ends_with(" ann"), "{name}");
        assert!(bob.text().ends_with(" bob"), "{name}");
        assert_eq!(x_cache(&bob), None, "{name}");
    }
}

/// CA-9: `cache_public` shares an answer, and `cache_key_by` keeps the users apart.
#[tokio::test]
async fn ca_9_public_and_computed_keys() {
    let app = items().await;
    let ann = app.get("/items/public", &[("authorization", "ann")]).await;
    let bob = app.get("/items/public", &[("authorization", "bob")]).await;
    assert_eq!(bob.text(), ann.text());
    assert_eq!(x_cache(&bob), Some("HIT"));

    for user in ["ann", "bob"] {
        let miss = app.get("/items/by-user", &[("authorization", user)]).await;
        let hit = app.get("/items/by-user", &[("authorization", user)]).await;
        assert_eq!(x_cache(&miss), Some("MISS"));
        assert_eq!(x_cache(&hit), Some("HIT"));
        assert!(hit.text().ends_with(user), "{}", hit.text());
    }
    // The function gives no key: the request is not cached.
    let none = app.get("/items/by-user", &[]).await;
    assert_eq!(x_cache(&none), None);
}

/// The options of a module that names another credential and two headers that vary.
struct Named;

impl pravel::ModuleOptions for Named {
    type Options = CacheOptions;
    type Imports = ();

    /// Returns the options.
    async fn create((): ()) -> Result<CacheOptions> {
        Ok(CacheOptions::new()
            .credential_header(HeaderName::from_static("x-user"))
            .vary_by(HeaderName::from_static("accept-language"))
            .vary_by(HeaderName::from_static("x-api-version")))
    }
}

/// The application with other options.
#[module(imports = [CacheModule<Named>], providers = [Runs], controllers = [Items])]
struct NamedApp;

/// CA-9: a header of `credential_header` counts as a credential.
#[tokio::test]
async fn ca_9_named_credential_headers() {
    let app = start::<NamedApp>(|_| {}).await;
    let ann = app.get("/items", &[("x-user", "ann")]).await;
    let bob = app.get("/items", &[("x-user", "bob")]).await;
    assert_eq!(x_cache(&ann), None);
    assert!(bob.text().contains("bob"));
}

/// CA-10: hosts, queries, `Accept` values and the headers of `vary_by` have their own entries.
#[tokio::test]
async fn ca_10_the_default_key() {
    let app = start::<NamedApp>(|app| {
        app.enable_versioning(VersioningOptions::header("x-api-version"));
    })
    .await;
    let requests: [(&str, &[(&str, &str)]); 8] = [
        ("/items", &[("host", "a.test")]),
        ("/items", &[("host", "b.test")]),
        ("/items?page=2", &[("host", "a.test")]),
        ("/items", &[("host", "a.test"), ("accept", "text/csv")]),
        ("/items", &[("host", "a.test"), ("accept", "")]),
        ("/items", &[("host", "a.test"), ("accept-language", "vi")]),
        ("/items", &[("host", "a.test"), ("x-api-version", "1")]),
        ("http://c.test/items", &[]),
    ];
    for expected in ["MISS", "HIT"] {
        for (path, headers) in requests {
            let response = app.get(path, headers).await;
            assert_eq!(x_cache(&response), Some(expected), "{path} {headers:?}");
        }
    }
}

/// The first version of a controller.
mod v1 {
    use super::*;

    /// Shares its short name with the controller of the second version.
    #[controller("versions", version = "1")]
    #[use_interceptors(CacheInterceptor)]
    impl VersionsController {
        fn constructor();

        /// Answers for the first version.
        #[get]
        fn list() -> &'static str {
            "one"
        }
    }
}

/// The second version of a controller.
mod v2 {
    use super::*;

    /// Shares its short name with the controller of the first version.
    #[controller("versions", version = "2")]
    #[use_interceptors(CacheInterceptor)]
    impl VersionsController {
        fn constructor();

        /// Answers for the second version.
        #[get]
        fn list() -> &'static str {
            "two"
        }
    }
}

/// An application with two controllers of one short name.
#[module(
    imports = [CacheModule],
    controllers = [v1::VersionsController, v2::VersionsController],
)]
struct Versions;

/// CA-10: controllers of one short name in different modules do not share an entry, with the version in a header.
#[tokio::test]
async fn ca_10_controllers_of_one_name_do_not_share() {
    let app = start::<Versions>(|app| {
        app.enable_versioning(VersioningOptions::header("x-api-version"));
    })
    .await;
    for expected in ["MISS", "HIT"] {
        for (version, body) in [("1", "one"), ("2", "two")] {
            let response = app.get("/versions", &[("x-api-version", version)]).await;
            assert_eq!(x_cache(&response), Some(expected), "version {version}");
            assert_eq!(response.text(), body);
        }
    }
}

/// CA-10: a header that is not visible ASCII has no text, so that its request is not cached.
#[test]
fn ca_10_unreadable_headers_are_not_guessed() {
    let name = HeaderName::from_static("accept");
    let mut headers = pravel::HeaderMap::new();
    assert_eq!(text_values(&headers, &name), Some(Vec::new()));
    headers.insert(&name, HeaderValue::from_static(""));
    assert_eq!(text_values(&headers, &name), Some(vec![""]));
    headers.append(&name, HeaderValue::from_bytes(b"t\xe9xt").unwrap());
    assert_eq!(text_values(&headers, &name), None);
}

/// CA-11: with `cache_key` the key is exactly the text, so every path shares it and `del` removes it; a request with
/// credentials still passes it by.
#[tokio::test]
async fn ca_11_a_fixed_key() {
    let app = items().await;
    let cache = app.app.get::<Cache>();
    let first = app.get("/items/fixed/1", &[]).await;
    let second = app.get("/items/fixed/2", &[]).await;
    assert_eq!(second.text(), first.text());
    assert!(cache.get::<Value>("products").await.is_some());
    let own = app.get("/items/fixed/3", &[("cookie", "u=1")]).await;
    assert!(own.text().ends_with(" 3"));
    cache.del("products").await.unwrap();
    let after = app.get("/items/fixed/2", &[]).await;
    assert!(after.text().ends_with(" 2"));
}

/// CA-12: each reason keeps an answer out of the cache.
#[tokio::test]
async fn ca_12_what_is_not_stored() {
    let app = items().await;
    for route in [
        "set-cookie",
        "context-cookie",
        "vary",
        "private",
        "no-store",
        "no-cache",
        "accepted",
        "null",
        "stream",
        "error",
    ] {
        let before = app.runs().count();
        let path = format!("/items/{route}");
        let first = app.get(&path, &[]).await;
        let second = app.get(&path, &[]).await;
        assert_eq!(app.runs().count(), before + 2, "{route}");
        if route != "error" {
            assert_eq!(x_cache(&second), Some("MISS"), "{route}");
        }
        assert_eq!(first.status, second.status, "{route}");
        if route.ends_with("cookie") {
            assert!(second.headers.contains_key("set-cookie"), "{route}");
        }
    }
}

/// CA-13: a hit has the data and the headers of the reply, runs neither handler nor pipes, and is never served to a
/// caller whom a guard refuses.
#[tokio::test]
async fn ca_13_a_hit() {
    let app = items().await;
    let miss = app.get("/items/headers", &[]).await;
    let hit = app.get("/items/headers", &[]).await;
    assert_eq!((hit.status, x_cache(&hit)), (miss.status, Some("HIT")));
    assert_eq!(hit.body, miss.body);
    for name in ["x-total", "cache-control", "content-type"] {
        assert_eq!(hit.headers.get(name), miss.headers.get(name), "{name}");
    }

    app.get("/items/piped?q=1", &[]).await;
    let piped = app.get("/items/piped?q=1", &[]).await;
    assert_eq!(x_cache(&piped), Some("HIT"));
    assert_eq!(PIPED.load(Ordering::SeqCst), 1);

    app.get("/items/guarded", &[]).await;
    let refused = app.get("/items/guarded", &[("x-deny", "1")]).await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
}

/// CA-14 and CA-17: `X-Cache` is `MISS`, then `HIT`, and the body has the same text both times.
#[tokio::test]
async fn ca_14_and_ca_17_miss_and_hit_are_alike() {
    let app = items().await;
    let miss = app.get("/items", &[]).await;
    let hit = app.get("/items", &[]).await;
    assert_eq!(x_cache(&miss), Some("MISS"));
    assert_eq!(x_cache(&hit), Some("HIT"));
    assert_eq!(miss.text(), hit.text());
    assert_eq!(
        miss.json::<Value>().unwrap(),
        json!({ "run": 1, "who": "nobody", "b": 1, "a": [1.5, null] })
    );
}

/// The time to live of a route and of its class.
#[controller("timed")]
#[use_interceptors(CacheInterceptor)]
#[apply(cache_ttl(Duration::from_secs(60)))]
impl Timed {
    /// Takes what the routes use.
    fn constructor(runs: Runs);

    /// Takes the time of the class.
    #[get("class")]
    fn class() -> usize {
        self.runs.next()
    }

    /// Takes its own.
    #[get("method")]
    #[apply(cache_ttl(Duration::from_secs(10)))]
    fn method() -> usize {
        self.runs.next()
    }
}

/// The application of the times to live.
#[module(imports = [CacheModule], providers = [Runs], controllers = [Timed])]
struct TimedApp;

/// CA-1 over HTTP: the time of the method wins over that of the class, which wins over the default.
#[tokio::test(start_paused = true)]
async fn ca_1_times_of_routes() {
    let app = start::<TimedApp>(|_| {}).await;
    let body = async |path: &str| app.get(path, &[]).await.text();
    assert_eq!(body("/timed/class").await, "1");
    assert_eq!(body("/timed/method").await, "2");
    advance(Duration::from_secs(9)).await;
    assert_eq!(body("/timed/method").await, "2");
    advance(Duration::from_secs(1)).await;
    assert_eq!(body("/timed/method").await, "3");
    advance(Duration::from_secs(49)).await;
    assert_eq!(body("/timed/class").await, "1");
    advance(Duration::from_secs(1)).await;
    assert_eq!(body("/timed/class").await, "4");

    let other = items().await;
    assert_eq!(other.get("/items/short", &[]).await.text(), "1");
    advance(Duration::from_secs(1)).await;
    assert_eq!(other.get("/items/short", &[]).await.text(), "1");
    advance(Duration::from_secs(1)).await;
    assert_eq!(other.get("/items/short", &[]).await.text(), "2");
    let zero = other.get("/items/zero", &[]).await;
    assert_eq!(x_cache(&zero), None);
}

/// Sends `count` requests for `path` at once, each from a task of its own.
fn crowd(app: &Started<App>, path: &'static str, count: usize) -> Vec<JoinHandle<TestResponse>> {
    (0..count)
        .map(|_| tokio::spawn(send(app.agent.get(path))))
        .collect()
}

/// CA-15: concurrent requests with one key share one run of the handler.
#[tokio::test(start_paused = true)]
async fn ca_15_requests_share_one_run() {
    let app = items().await;
    let requests = crowd(&app, "/items/slow", 20);
    settle().await;
    app.runs().gate.0.add_permits(20);
    let mut hits = 0;
    for response in requests {
        let response = response.await.unwrap();
        assert_eq!(response.text(), "1");
        hits += usize::from(x_cache(&response) == Some("HIT"));
    }
    assert_eq!((app.runs().count(), hits), (1, 19));
}

/// CA-15: an answer that is not stored is not shared, and requests with credentials never wait for one another.
#[tokio::test(start_paused = true)]
async fn ca_15_a_refused_answer_is_not_shared() {
    let app = items().await;
    let requests = crowd(&app, "/items/slow-private", 5);
    settle().await;
    assert_eq!(app.runs().count(), 1);
    app.runs().gate.0.add_permits(1);
    settle().await;
    assert_eq!(app.runs().count(), 5);
    app.runs().gate.0.add_permits(4);
    let mut bodies = Vec::new();
    for response in requests {
        bodies.push(response.await.unwrap().text());
    }
    bodies.sort();
    assert_eq!(bodies, ["1", "2", "3", "4", "5"]);

    let users: Vec<_> = ["ann", "bob"]
        .into_iter()
        .map(|user| {
            let request = app.agent.get("/items/slow").header("authorization", user);
            tokio::spawn(send(request))
        })
        .collect();
    settle().await;
    assert_eq!(app.runs().count(), 7);
    app.runs().gate.0.add_permits(2);
    for response in users {
        response.await.unwrap();
    }
}

/// CA-16: `Cache-Control` of the request does not empty or pass the cache.
#[tokio::test]
async fn ca_16_the_request_has_no_say() {
    let app = items().await;
    app.get("/items", &[]).await;
    let response = app.get("/items", &[("cache-control", "no-cache")]).await;
    assert_eq!(x_cache(&response), Some("HIT"));
}

/// A handler may use `wrap` with the key of its own route without waiting for itself.
#[tokio::test(start_paused = true)]
async fn a_handler_may_wrap_under_the_key_of_its_route() {
    let app = items().await;
    let response = app.get("/items/wrapping", &[]).await;
    assert_eq!(response.status, StatusCode::OK);
}

/// The interceptor of the application and of the controller at once.
#[module(
    imports = [CacheModule],
    providers = [Runs, { provide: APP_INTERCEPTOR, use_class: CacheInterceptor }],
    controllers = [Items]
)]
struct TwiceApp;

/// A cache that is applied twice to a route does not wait for itself.
#[tokio::test(start_paused = true)]
async fn an_interceptor_applied_twice_does_not_wait_for_itself() {
    let app = start::<TwiceApp>(|_| {}).await;
    let miss = app.get("/items", &[]).await;
    let hit = app.get("/items", &[]).await;
    assert_eq!((x_cache(&miss), x_cache(&hit)), (Some("MISS"), Some("HIT")));
}

/// Another cache than the plain one.
struct Second;

impl pravel::ModuleOptions for Second {
    type Options = CacheOptions;
    type Imports = ();

    /// Returns the default options.
    async fn create((): ()) -> Result<CacheOptions> {
        Ok(CacheOptions::new())
    }
}

/// Holds the cache of the plain module.
#[injectable]
struct First {
    cache: Arc<Cache>,
}

/// A module of the plain cache.
#[module(imports = [CacheModule], providers = [First], exports = [First])]
struct FirstModule;

/// Holds the cache of the other module.
#[injectable]
struct Other {
    cache: Arc<Cache>,
}

/// A module of the other cache.
#[module(imports = [CacheModule<Second>], providers = [Other], exports = [Other])]
struct OtherModule;

/// Both.
#[module(imports = [FirstModule, OtherModule], exports = [First, Other])]
struct BothApp;

/// CA-20: `CacheModule<A>` and `CacheModule` are two caches.
#[tokio::test]
async fn ca_20_two_modules_are_two_caches() {
    let app = start::<BothApp>(|_| {}).await.app;
    let first = app.get::<First>();
    let other = app.get::<Other>();
    first.cache.set("k", &1, None).await.unwrap();
    assert_eq!(other.cache.get::<u32>("k").await, None);
    other.cache.del("k").await.unwrap();
    assert_eq!(first.cache.get::<u32>("k").await, Some(1));
}

/// CA-21: a test replaces the cache, and the interceptor of the controller uses the replacement.
#[tokio::test]
async fn ca_21_the_cache_can_be_replaced() {
    let (replacement, switch) = flaky_cache();
    let module = Test::create_testing_module::<App>()
        .override_provider::<Cache>()
        .use_value(replacement)
        .compile()
        .await
        .unwrap();
    let mut app = module.create_application();
    app.init().await.unwrap();
    send(request(&app).get("/items")).await;
    assert!(switch.calls().iter().any(|call| call.starts_with("set ")));
}

/// A value that is read back with its own type, to check that the service accepts structs.
#[derive(Debug, PartialEq, Deserialize, serde::Serialize)]
struct Price {
    cents: u32,
}

/// The service stores and reads structured values, and `get` answers from a waiting caller.
#[tokio::test]
async fn structured_values_are_read_back() {
    let cache = cache();
    let price = cache
        .wrap("price", None, || async { Ok(Price { cents: 5 }) })
        .await
        .unwrap();
    assert_eq!(cache.get::<Price>("price").await, Some(price));
    let (done, waiting) = oneshot::channel();
    tokio::spawn(async move { done.send(cache.get::<Price>("price").await) });
    assert_eq!(waiting.await.unwrap(), Some(Price { cents: 5 }));
}

// ---------------------------------------------------------------------------------------------------------------
// Redis
// ---------------------------------------------------------------------------------------------------------------

/// CA-18 and CA-19, and CA-7 with a real client.
#[cfg(feature = "redis")]
mod redis_store {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;
    use crate::{
        RedisCacheStore,
        redis::{pattern, prefix},
    };

    /// CA-18: keys begin with the namespace, names that share a start do not share keys, and the pattern is escaped.
    #[test]
    fn ca_18_keys_and_patterns() {
        assert_eq!(prefix("shop"), format!("{}:cache:shop:", pravel::NAMESPACE));
        assert!(!prefix("a:b").starts_with(&prefix("a")));
        assert_ne!(prefix("a:"), prefix("a%3A"));
        assert_eq!(pattern("a*?[x]\\:"), "a\\*\\?\\[x\\]\\\\:*");
    }

    /// CA-X5: a bad URL fails, and neither text of the error quotes it.
    #[tokio::test]
    async fn ca_x5_a_bad_url() {
        let error = RedisCacheStore::connect("http://user:secret@host", "x")
            .await
            .err()
            .unwrap();
        assert_eq!(error.to_string(), "the URL of the cache is invalid");
        assert!(!format!("{error:?}").contains("secret"), "{error:?}");
    }

    /// A server that does not answer is no failure of `connect`.
    #[tokio::test]
    async fn an_unreachable_server_is_no_error_at_start() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        drop(listener);
        let store = RedisCacheStore::connect(&url, "x").await.unwrap();
        assert!(store.get("k").await.is_err());
    }

    /// With `redis-tls` a `rediss://` URL starts a handshake, which fails as an error against a server that closes,
    /// and does not panic for want of a provider of cryptography.
    #[cfg(feature = "redis-tls")]
    #[tokio::test]
    async fn rediss_has_a_provider_of_cryptography() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("rediss://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { while listener.accept().await.is_ok() {} });
        let store = RedisCacheStore::connect(&url, "x").await.unwrap();
        let failed = store.get("k").await.unwrap_err().to_string();
        // An attempt that panicked leaves no error of its own.
        assert!(!failed.ends_with("no connection"), "{failed}");
    }

    /// A stand-in for Redis that answers the handshake of a connection and nothing else. Returns its URL and the
    /// number of connections it accepted.
    async fn silent_server() -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("redis://{}", listener.local_addr().unwrap());
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = accepted.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut buffer = vec![0; 65536];
                    while let Ok(read) = socket.read(&mut buffer).await {
                        let Some(received) = buffer.get(..read).filter(|_| read > 0) else {
                            break;
                        };
                        let text = String::from_utf8_lossy(received).to_uppercase();
                        let answer = "+OK\r\n".repeat(text.matches("SETINFO").count());
                        if socket.write_all(answer.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (url, accepted)
    }

    /// CA-7 and CA-19: a command that is not answered gives the connection up; reading skips the server for a while,
    /// and the next command that tries makes a new connection.
    #[tokio::test]
    async fn ca_19_a_silent_connection_is_replaced() {
        let (url, accepted) = silent_server().await;
        let store = RedisCacheStore::connect(&url, "x").await.unwrap();
        let limit = Duration::from_millis(100);
        let cache = Cache::new(CacheOptions::new().store(store).store_timeout(limit));
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        assert_eq!(cache.get::<u8>("k").await, None);
        assert_eq!(cache.get::<u8>("k").await, None);
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        // The write always tries, on a connection of its own; whether that one was made within the limit does not
        // matter, because the attempt goes on.
        assert!(cache.del("k").await.is_err());
        while accepted.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
    }

    /// Returns the URL of the Redis of the tests.
    fn url() -> String {
        std::env::var("REDIS_URL").expect("REDIS_URL names the Redis of the tests")
    }

    /// Returns a name no other run uses.
    fn unique_name() -> String {
        let since = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap();
        format!("test-{}-{}", std::process::id(), since.as_nanos())
    }

    /// The Redis store keeps the contract of stores.
    #[tokio::test]
    #[ignore = "needs REDIS_URL"]
    async fn the_redis_store_keeps_the_contract() {
        let store = RedisCacheStore::connect(&url(), &unique_name())
            .await
            .unwrap();
        let ttl = Duration::from_millis(200);
        store_contract(&store, ttl, || sleep(ttl * 3)).await;
    }

    /// CA-18: `clear` removes the keys of its name and no others.
    #[tokio::test]
    #[ignore = "needs REDIS_URL"]
    async fn ca_18_clear_keeps_other_names() {
        let name = unique_name();
        let longer = format!("{name}:more");
        let first = RedisCacheStore::connect(&url(), &name).await.unwrap();
        let second = RedisCacheStore::connect(&url(), &longer).await.unwrap();
        let ttl = Duration::from_secs(30);
        for index in 0..1500 {
            let key = format!("k{index}");
            first
                .set(&key, Bytes::from_static(b"1"), ttl)
                .await
                .unwrap();
        }
        second
            .set("k", Bytes::from_static(b"2"), ttl)
            .await
            .unwrap();
        first.clear().await.unwrap();
        assert_eq!(first.get("k0").await.unwrap(), None);
        assert_eq!(first.get("k1499").await.unwrap(), None);
        assert!(second.get("k").await.unwrap().is_some());
        second.clear().await.unwrap();
    }
}

/// A controller whose class computes a key and whose route fixes one.
#[controller("mixed")]
#[use_interceptors(CacheInterceptor)]
#[apply(cache_key_by(|_| Some("class".to_owned())))]
impl Mixed {
    /// Takes what the routes use.
    fn constructor(runs: Runs);

    /// Takes the fixed key, which tells no callers apart.
    #[get("fixed")]
    #[apply(cache_key("mixed"))]
    fn fixed() -> usize {
        self.runs.next()
    }
}

/// The application of the mixed keys.
#[module(imports = [CacheModule], providers = [Runs], controllers = [Mixed])]
struct MixedApp;

/// CA-9: the computed key of a class does not let requests with credentials into the fixed key of a route.
#[tokio::test]
async fn ca_9_only_the_key_in_use_exempts() {
    let app = start::<MixedApp>(|_| {}).await;
    let ann = app.get("/mixed/fixed", &[("authorization", "ann")]).await;
    let bob = app.get("/mixed/fixed", &[("authorization", "bob")]).await;
    assert_eq!((x_cache(&ann), x_cache(&bob)), (None, None));
    assert_ne!(ann.text(), bob.text());
}
