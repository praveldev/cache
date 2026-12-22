//! The store on Redis or Valkey (feature `redis`; `rediss://` URLs need `redis-tls`).
//!
//! The server is trusted infrastructure: nothing in it is signed. The tests that need a server are
//! ignored (`REDIS_URL`); they pass with Redis 8.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use pravel::{BoxFuture, Bytes};
use redis::{
    Client, RedisResult,
    aio::{ConnectionManager, ConnectionManagerConfig},
};
use tokio::sync::watch;

use crate::{CacheError, CacheStore};

/// How long a connection or an answer is waited for at most. The `store_timeout` of the cache is normally shorter.
const LIMIT: Duration = Duration::from_secs(5);

/// How many keys one `SCAN` looks at.
const SCAN_COUNT: usize = 1000;

/// The connection, and the attempt that makes one.
#[derive(Default)]
struct Link {
    /// The manager and its number, which grows with each new one.
    current: Option<(u64, ConnectionManager)>,
    made: u64,
    /// Set while an attempt runs. It closes when the attempt ends, after its error, if any, was sent.
    attempt: Option<watch::Receiver<Option<String>>>,
}

/// What the store and its connection attempts share.
struct Shared {
    client: Client,
    link: Mutex<Link>,
}

impl Shared {
    /// Locks the link. Poison is ignored: the content stays usable.
    fn link(&self) -> MutexGuard<'_, Link> {
        self.link.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A connection taken for one command. Dropping it before [`Lease::finish`] means that the command was cut short,
/// and the connection is not used again: a connection that was cut without notice would otherwise stay.
struct Lease {
    shared: Arc<Shared>,
    number: u64,
    connection: ConnectionManager,
    answered: bool,
}

impl Lease {
    /// Turns the result of a command into the error of this crate. A timeout gives the connection up.
    fn finish<T>(mut self, result: RedisResult<T>) -> Result<T, CacheError> {
        self.answered = !result.as_ref().is_err_and(redis::RedisError::is_timeout);
        result.map_err(CacheError::new)
    }
}

impl Drop for Lease {
    /// Gives up the connection when the command was not answered.
    fn drop(&mut self) {
        if !self.answered {
            let mut link = self.shared.link();
            if link
                .current
                .as_ref()
                .is_some_and(|(n, _)| *n == self.number)
            {
                link.current = None;
            }
        }
    }
}

/// Keeps entries in Redis or Valkey, for several nodes (`KeyvRedis`).
pub struct RedisCacheStore {
    shared: Arc<Shared>,
    prefix: String,
}

impl RedisCacheStore {
    /// Uses the keys `"<namespace>:cache:<name>:.."` (`new KeyvRedis(url)`). Fails when the URL is invalid. A server
    /// that does not answer is logged, and tried again later.
    pub async fn connect(url: &str, name: &str) -> Result<Self, CacheError> {
        let client = Client::open(url).map_err(|_| CacheError::url())?;
        let store = Self {
            shared: Arc::new(Shared {
                client,
                link: Mutex::default(),
            }),
            prefix: prefix(name),
        };
        // A failure is logged by the attempt. No command runs, so the connection is given back as it is.
        if let Ok(mut lease) = store.lease().await {
            lease.answered = true;
        }
        Ok(store)
    }

    /// Returns the current connection, making one when there is none. The attempt runs in a task of its own, so that
    /// a caller that gives up does not stop it. Fails when no connection can be made.
    async fn lease(&self) -> Result<Lease, CacheError> {
        let mut attempt = {
            let mut link = self.shared.link();
            if let Some((number, connection)) = &link.current {
                return Ok(self.taken(*number, connection.clone()));
            }
            match &link.attempt {
                Some(attempt) => attempt.clone(),
                None => {
                    let (done, attempt) = watch::channel(None);
                    link.attempt = Some(attempt.clone());
                    tokio::spawn(connect(self.shared.clone(), done));
                    attempt
                }
            }
        };
        // Ends when the attempt drops the sender.
        while attempt.changed().await.is_ok() {}
        match &self.shared.link().current {
            Some((number, connection)) => Ok(self.taken(*number, connection.clone())),
            None => {
                let error = attempt.borrow().clone();
                let error = error.unwrap_or_else(|| "no connection".to_owned());
                Err(CacheError::new(error))
            }
        }
    }

    /// Wraps a connection for one command.
    fn taken(&self, number: u64, connection: ConnectionManager) -> Lease {
        Lease {
            shared: self.shared.clone(),
            number,
            connection,
            answered: false,
        }
    }

    /// Returns the key of an entry on the server.
    fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

/// Makes a connection, keeps it or logs why there is none, and tells who waits.
async fn connect(shared: Arc<Shared>, done: watch::Sender<Option<String>>) {
    let config = ConnectionManagerConfig::new()
        .set_number_of_retries(1)
        .set_connection_timeout(Some(LIMIT))
        .set_response_timeout(Some(LIMIT));
    let made = shared
        .client
        .get_connection_manager_with_config(config)
        .await;
    let mut link = shared.link();
    link.attempt = None;
    match made {
        Ok(connection) => {
            link.made += 1;
            link.current = Some((link.made, connection));
        }
        Err(error) => {
            tracing::warn!("cannot connect to the Redis of the cache: {error}");
            done.send_replace(Some(error.to_string()));
        }
    }
}

/// Returns the start of every key of a store. `:` in the name is escaped, so that the keys of `a` and `a:b` differ.
pub(crate) fn prefix(name: &str) -> String {
    let name = name.replace('%', "%25").replace(':', "%3A");
    format!("{}:cache:{name}:", pravel::NAMESPACE)
}

/// Returns the pattern of `SCAN` that matches the keys that start with `prefix` and no others.
pub(crate) fn pattern(prefix: &str) -> String {
    let mut pattern = String::with_capacity(prefix.len() + 1);
    for character in prefix.chars() {
        if matches!(character, '*' | '?' | '[' | ']' | '\\') {
            pattern.push('\\');
        }
        pattern.push(character);
    }
    pattern.push('*');
    pattern
}

impl CacheStore for RedisCacheStore {
    /// `GET key`.
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Bytes>, CacheError>> {
        Box::pin(async move {
            let mut lease = self.lease().await?;
            let value: RedisResult<Option<Vec<u8>>> = redis::cmd("GET")
                .arg(self.key(key))
                .query_async(&mut lease.connection)
                .await;
            Ok(lease.finish(value)?.map(Bytes::from))
        })
    }

    /// `SET key value PX ttl`.
    fn set<'a>(
        &'a self,
        key: &'a str,
        value: Bytes,
        ttl: Duration,
    ) -> BoxFuture<'a, Result<(), CacheError>> {
        Box::pin(async move {
            let millis = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);
            let mut lease = self.lease().await?;
            let stored: RedisResult<()> = redis::cmd("SET")
                .arg(self.key(key))
                .arg(&value[..])
                .arg("PX")
                // Redis refuses zero, and times that overflow its clock.
                .arg(millis.clamp(1, i64::MAX as u64 / 2))
                .query_async(&mut lease.connection)
                .await;
            lease.finish(stored)
        })
    }

    /// `UNLINK key`.
    fn del<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), CacheError>> {
        Box::pin(async move {
            let mut lease = self.lease().await?;
            let removed: RedisResult<()> = redis::cmd("UNLINK")
                .arg(self.key(key))
                .query_async(&mut lease.connection)
                .await;
            lease.finish(removed)
        })
    }

    /// `SCAN` for the keys of this name and `UNLINK` them, never `FLUSHDB`.
    fn clear(&self) -> BoxFuture<'_, Result<(), CacheError>> {
        Box::pin(async move {
            let pattern = pattern(&self.prefix);
            let mut cursor = 0_u64;
            loop {
                let mut lease = self.lease().await?;
                let page: RedisResult<(u64, Vec<Vec<u8>>)> = redis::cmd("SCAN")
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&pattern)
                    .arg("COUNT")
                    .arg(SCAN_COUNT)
                    .query_async(&mut lease.connection)
                    .await;
                let (next, keys) = lease.finish(page)?;
                if !keys.is_empty() {
                    let mut lease = self.lease().await?;
                    let removed: RedisResult<()> = redis::cmd("UNLINK")
                        .arg(keys)
                        .query_async(&mut lease.connection)
                        .await;
                    lease.finish(removed)?;
                }
                cursor = next;
                if cursor == 0 {
                    return Ok(());
                }
            }
        })
    }
}
