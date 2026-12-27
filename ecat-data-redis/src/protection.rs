// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 缓存穿透 / 击穿 / 雪崩防护。
//! - 穿透：[`CacheProtection::get_or_load`] 把 loader 的 `None` 记到 [`NULL_KEY_PREFIX`] 键，`null_ttl` 0 关闭。
//! - 击穿：同进程 singleflight；可选 [`DistributedLock`] 跨进程互斥（超时降级直连回源）。
//! - 雪崩：[`jitter_ttl`] 向下抖动，结果落在 `[ttl*(1-ratio), ttl]`。
use ecat_data::Cache;
use ecat_errors::{Error, ErrorCode};
use ecat_lock::DistributedLock;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

mod bloom;
pub use bloom::BloomFilter;

/// 负缓存键保留前缀；`get_or_load` 拒绝此开头的用户 key，故负缓存键不会与真实键碰撞。
pub const NULL_KEY_PREFIX: &str = "\0ecat:null:";

/// 负缓存标记值；只在保留前缀键下读取，不与真实值比较。
const NULL_MARKER: &[u8] = b"1";

/// 跨进程重建锁 TTL 硬上限，避免持有者崩溃后锁长期残留。
pub const MAX_LOCK_TTL: Duration = Duration::from_secs(60);

/// 跨进程重建锁 TTL 下限，避免 `0` 立即过期导致互斥失效。
pub const MIN_LOCK_TTL: Duration = Duration::from_millis(1);

/// 跨进程锁键前缀。
const LOCK_KEY_PREFIX: &str = "ecat:cache:protect:lock:";

/// 防护配置。`Default`：抖动 0.1、负缓存 30s、等 leader 2s、锁 TTL 10s、等锁 1s、轮询 25ms。
#[derive(Debug, Clone)]
pub struct ProtectConfig {
    /// TTL 抖动比例，实际值 `clamp(0, 1)`；0 关闭。建议不超过 0.5。
    pub ttl_jitter: f64,
    /// 负缓存 TTL；0 关闭负缓存（loader 的 `None` 不落 Redis）。
    pub null_ttl: Duration,
    /// 同进程等待 leader 的上限；超时返回 `DeadlineExceeded`。0 表示不等待。
    pub wait_timeout: Duration,
    /// 跨进程锁 TTL（会被钳制到 [`MIN_LOCK_TTL`, `MAX_LOCK_TTL`]）。
    pub lock_ttl: Duration,
    /// 跨进程等锁上限；超时降级为不持锁直接回源。
    pub lock_wait: Duration,
    /// 跨进程轮询间隔；小于 1ms 会被钳制到 1ms（禁止忙等）。
    pub lock_poll: Duration,
}

impl Default for ProtectConfig {
    fn default() -> Self {
        Self {
            ttl_jitter: 0.1,
            null_ttl: Duration::from_secs(30),
            wait_timeout: Duration::from_secs(2),
            lock_ttl: Duration::from_secs(10),
            lock_wait: Duration::from_secs(1),
            lock_poll: Duration::from_millis(25),
        }
    }
}

fn clamped_ratio(ratio: f64) -> f64 {
    if ratio.is_finite() {
        ratio.clamp(0.0, 1.0)
    } else {
        0.0
    }
}

pub(super) fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h = 0xcbf2_9ce4_8422_2325u64;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

pub(super) fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

/// 基于 key 与当前时间的确定性伪随机 TTL 抖动（splitmix64，不用易失 RNG）。
///
/// 结果在 `[ttl*(1-ratio), ttl]`：`ratio` 钳制到 `[0, 1]`，非有限值按 0 处理；
/// `ttl` 非零时结果至少为 `min(ttl, 1ms)`（避免落成 Redis 的永久键）。
/// 普通 `Cache::set` 也可直接用：`cache.set(k, v, jitter_ttl(k, ttl, 0.1))`。
pub fn jitter_ttl(key: &str, ttl: Duration, ratio: f64) -> Duration {
    let ratio = clamped_ratio(ratio);
    if ttl.is_zero() || ratio == 0.0 {
        return ttl;
    }
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let r = splitmix64(fnv1a(key.as_bytes()) ^ splitmix64(now));
    let frac = (r >> 11) as f64 / (1u64 << 53) as f64;
    let nanos = (ttl.as_nanos() as f64 * (1.0 - ratio * frac)) as u128;
    let out = Duration::new(
        (nanos / 1_000_000_000) as u64,
        (nanos % 1_000_000_000) as u32,
    );
    let floor = ttl.min(Duration::from_millis(1));
    out.min(ttl).max(floor)
}

/// 缓存穿透 / 击穿 / 雪崩防护包装器，适用于任意 [`Cache`] 实现。
pub struct CacheProtection {
    cache: Arc<dyn Cache>,
    lock: Option<Arc<dyn DistributedLock>>,
    config: ProtectConfig,
    flights: Mutex<HashMap<String, Arc<Flight>>>,
}

impl CacheProtection {
    pub fn new(cache: Arc<dyn Cache>, config: ProtectConfig) -> Self {
        Self {
            cache,
            lock: None,
            config,
            flights: Mutex::new(HashMap::new()),
        }
    }

    /// 启用跨进程互斥（例如 `Arc::new(lock)`，`RedisLock` 已实现 [`DistributedLock`]）。
    pub fn with_lock(mut self, lock: Arc<dyn DistributedLock>) -> Self {
        self.lock = Some(lock);
        self
    }

    /// 读缓存；未命中时回源并回填。
    ///
    /// 语义：
    /// - loader 返回 `Ok(Some(v))`：原样写入 `key`（TTL 经抖动）。
    /// - loader 返回 `Ok(None)`：`null_ttl > 0` 时写入独立负缓存键（TTL 经抖动），
    ///   之后的调用直接返回 `Ok(None)`；`null_ttl == 0` 不写。
    /// - loader 返回 `Err`：不写缓存，错误传播给同键等待者（保留 code/reason/message）。
    /// - 同进程同键并发未命中只调用一次 loader；等待者最多等 `wait_timeout`，
    ///   超时返回 `DeadlineExceeded`；leader future 被取消时等待者收到 `Unavailable`。
    /// - 配置了分布式锁时：拿锁后二次检查缓存；拿不到锁则有限等待持有者写缓存，
    ///   超时或锁后端报错时降级为直接回源（可能重复回源，但保证活性）。
    /// - 本函数内缓存读写错误直接返回；key 以 [`NULL_KEY_PREFIX`] 开头返回
    ///   `InvalidArgument`。
    pub async fn get_or_load<F, Fut>(
        &self,
        key: &str,
        ttl: Duration,
        loader: F,
    ) -> Result<Option<Vec<u8>>, Error>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<Option<Vec<u8>>, Error>> + Send,
    {
        if key.starts_with(NULL_KEY_PREFIX) {
            return Err(Error::new(
                ErrorCode::InvalidArgument,
                "cache",
                "key uses reserved negative-cache prefix",
            ));
        }
        match self.lookup(key).await? {
            Lookup::Hit(v) => return Ok(Some(v)),
            Lookup::Negative => return Ok(None),
            Lookup::Miss => {}
        }
        let (flight, is_leader) = {
            let mut map = self.flights_lock();
            match map.get(key) {
                Some(existing) => (Arc::clone(existing), false),
                None => {
                    let flight = Arc::new(Flight::new());
                    map.insert(key.to_owned(), Arc::clone(&flight));
                    (flight, true)
                }
            }
        };
        if !is_leader {
            return self.wait_for_flight(&flight, key).await;
        }
        let guard = LeaderGuard {
            owner: self,
            key: key.to_owned(),
            flight: Arc::clone(&flight),
            done: false,
        };
        let result = self.load_protected(key, ttl, loader).await;
        guard.complete(
            result
                .as_ref()
                .map(Clone::clone)
                .map_err(SharedError::from_error),
        );
        result
    }

    fn flights_lock(&self) -> MutexGuard<'_, HashMap<String, Arc<Flight>>> {
        self.flights.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn finish_flight(&self, key: &str, flight: &Arc<Flight>, outcome: SharedOutcome) {
        {
            let mut map = self.flights_lock();
            if map.get(key).is_some_and(|f| Arc::ptr_eq(f, flight)) {
                map.remove(key);
            }
        }
        flight.tx.send_replace(Some(outcome));
    }

    async fn lookup(&self, key: &str) -> Result<Lookup, Error> {
        if let Some(value) = self.cache.get(key).await? {
            return Ok(Lookup::Hit(value));
        }
        if !self.config.null_ttl.is_zero() && self.cache.get(&null_key(key)).await?.is_some() {
            return Ok(Lookup::Negative);
        }
        Ok(Lookup::Miss)
    }

    async fn wait_for_flight(
        &self,
        flight: &Arc<Flight>,
        key: &str,
    ) -> Result<Option<Vec<u8>>, Error> {
        let mut rx = flight.tx.subscribe();
        let wait = async {
            loop {
                let current = { rx.borrow().clone() };
                if let Some(outcome) = current {
                    return outcome;
                }
                if rx.changed().await.is_err() {
                    return Err(SharedError::new(
                        ErrorCode::Unavailable,
                        "cache",
                        "in-flight load ended without result",
                    ));
                }
            }
        };
        match tokio::time::timeout(self.config.wait_timeout, wait).await {
            Ok(outcome) => outcome.map_err(SharedError::into_error),
            Err(_) => Err(Error::new(
                ErrorCode::DeadlineExceeded,
                "cache",
                format!("timed out waiting for in-flight load of key '{key}'"),
            )),
        }
    }

    async fn load_protected<F, Fut>(
        &self,
        key: &str,
        ttl: Duration,
        loader: F,
    ) -> Result<Option<Vec<u8>>, Error>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<Option<Vec<u8>>, Error>> + Send,
    {
        let Some(lock) = self.lock.as_ref() else {
            return self.load_and_store(key, ttl, loader).await;
        };
        match self.acquire_lock_or_wait(lock, key).await? {
            LockDecision::Cached(value) => Ok(value),
            LockDecision::Acquired(mut guard) => {
                let result = self.load_and_store(key, ttl, loader).await;
                guard.release().await;
                result
            }
            LockDecision::Fallback => self.load_and_store(key, ttl, loader).await,
        }
    }

    async fn acquire_lock_or_wait(
        &self,
        lock: &Arc<dyn DistributedLock>,
        key: &str,
    ) -> Result<LockDecision, Error> {
        let lock_key = lock_key(key);
        let lock_ttl = self.effective_lock_ttl();
        let poll = self.effective_lock_poll();
        let deadline = tokio::time::Instant::now() + self.config.lock_wait;
        loop {
            match lock.acquire(&lock_key, lock_ttl).await {
                Ok(Some(token)) => {
                    let mut guard =
                        LockReleaseGuard::new(Arc::clone(lock), lock_key.clone(), token);
                    return match self.lookup(key).await {
                        Ok(Lookup::Hit(v)) => {
                            guard.release().await;
                            Ok(LockDecision::Cached(Some(v)))
                        }
                        Ok(Lookup::Negative) => {
                            guard.release().await;
                            Ok(LockDecision::Cached(None))
                        }
                        Ok(Lookup::Miss) => Ok(LockDecision::Acquired(guard)),
                        Err(e) => {
                            guard.release().await;
                            Err(e)
                        }
                    };
                }
                Ok(None) => match self.lookup(key).await? {
                    Lookup::Hit(v) => return Ok(LockDecision::Cached(Some(v))),
                    Lookup::Negative => return Ok(LockDecision::Cached(None)),
                    Lookup::Miss => {}
                },
                // 锁后端不可用：降级直接回源，不让锁故障拖垮读路径。
                Err(_) => return Ok(LockDecision::Fallback),
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(LockDecision::Fallback);
            }
            tokio::time::sleep(poll).await;
        }
    }

    fn effective_lock_ttl(&self) -> Duration {
        self.config.lock_ttl.clamp(MIN_LOCK_TTL, MAX_LOCK_TTL)
    }

    fn effective_lock_poll(&self) -> Duration {
        self.config.lock_poll.max(Duration::from_millis(1))
    }

    async fn load_and_store<F, Fut>(
        &self,
        key: &str,
        ttl: Duration,
        loader: F,
    ) -> Result<Option<Vec<u8>>, Error>
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = Result<Option<Vec<u8>>, Error>> + Send,
    {
        match loader().await? {
            Some(bytes) => {
                let effective = jitter_ttl(key, ttl, self.config.ttl_jitter);
                self.cache.set(key, &bytes, effective).await?;
                Ok(Some(bytes))
            }
            None => {
                if !self.config.null_ttl.is_zero() {
                    let effective = jitter_ttl(key, self.config.null_ttl, self.config.ttl_jitter);
                    self.cache
                        .set(&null_key(key), NULL_MARKER, effective)
                        .await?;
                }
                Ok(None)
            }
        }
    }
}

fn null_key(key: &str) -> String {
    format!("{NULL_KEY_PREFIX}{key}")
}

fn lock_key(key: &str) -> String {
    format!("{LOCK_KEY_PREFIX}{key}")
}

enum Lookup {
    Hit(Vec<u8>),
    Negative,
    Miss,
}

enum LockDecision {
    Cached(Option<Vec<u8>>),
    Acquired(LockReleaseGuard),
    Fallback,
}

#[derive(Clone)]
struct SharedError {
    code: ErrorCode,
    reason: String,
    message: String,
}

impl SharedError {
    fn new(code: ErrorCode, reason: &str, message: &str) -> Self {
        Self {
            code,
            reason: reason.to_owned(),
            message: message.to_owned(),
        }
    }

    fn from_error(e: &Error) -> Self {
        Self {
            code: e.code,
            reason: e.reason.clone(),
            message: e.message.clone(),
        }
    }

    fn into_error(self) -> Error {
        Error::new(self.code, self.reason, self.message)
    }
}

type SharedOutcome = Result<Option<Vec<u8>>, SharedError>;

struct Flight {
    tx: watch::Sender<Option<SharedOutcome>>,
}

impl Flight {
    fn new() -> Self {
        let (tx, _rx) = watch::channel(None);
        Self { tx }
    }
}

struct LeaderGuard<'a> {
    owner: &'a CacheProtection,
    key: String,
    flight: Arc<Flight>,
    done: bool,
}

impl LeaderGuard<'_> {
    fn complete(mut self, outcome: SharedOutcome) {
        self.done = true;
        self.owner.finish_flight(&self.key, &self.flight, outcome);
    }
}

impl Drop for LeaderGuard<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.owner.finish_flight(
                &self.key,
                &self.flight,
                Err(SharedError::new(
                    ErrorCode::Unavailable,
                    "cache",
                    "in-flight load leader cancelled",
                )),
            );
        }
    }
}

/// 持锁守卫：出错或 future 被取消时由 `Drop` 异步补发 release；
/// 无 tokio runtime 时依赖有界的 `lock_ttl` 自然过期。
struct LockReleaseGuard {
    lock: Arc<dyn DistributedLock>,
    key: String,
    token: String,
    armed: bool,
}

impl LockReleaseGuard {
    fn new(lock: Arc<dyn DistributedLock>, key: String, token: String) -> Self {
        Self {
            lock,
            key,
            token,
            armed: true,
        }
    }

    async fn release(&mut self) {
        if self.lock.release(&self.key, &self.token).await.is_ok() {
            self.armed = false;
        }
    }
}

impl Drop for LockReleaseGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let lock = Arc::clone(&self.lock);
        let key = std::mem::take(&mut self.key);
        let token = std::mem::take(&mut self.token);
        handle.spawn(async move {
            let _ = lock.release(&key, &token).await;
        });
    }
}

#[cfg(test)]
mod tests;
