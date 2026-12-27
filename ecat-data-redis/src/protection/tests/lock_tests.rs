// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 跨进程锁路径：二次检查、等待、降级、出错与取消时的释放。
use super::super::{CacheProtection, MAX_LOCK_TTL, MIN_LOCK_TTL, ProtectConfig, lock_key};
use super::FakeCache;
use async_trait::async_trait;
use ecat_errors::{Error, ErrorCode};
use ecat_lock::{DistributedLock, LockError};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

type Hook = Box<dyn Fn() + Send + Sync>;

/// 可编排行为的 DistributedLock：脚本化 acquire 返回值，记录 TTL 与 release。
pub(super) struct FakeLock {
    script: Mutex<VecDeque<Result<Option<String>, LockError>>>,
    fallback_contended: bool,
    on_acquire: Mutex<Option<Hook>>,
    on_contend: Mutex<Option<Hook>>,
    acquires: AtomicUsize,
    ttls: Mutex<Vec<Duration>>,
    releases: Mutex<Vec<(String, String)>>,
}

impl FakeLock {
    pub(super) fn acquiring() -> Self {
        Self::scripted(Vec::new(), false)
    }

    pub(super) fn always_contended() -> Self {
        Self::scripted(Vec::new(), true)
    }

    pub(super) fn scripted(
        script: Vec<Result<Option<String>, LockError>>,
        fallback_contended: bool,
    ) -> Self {
        Self {
            script: Mutex::new(script.into()),
            fallback_contended,
            on_acquire: Mutex::new(None),
            on_contend: Mutex::new(None),
            acquires: AtomicUsize::new(0),
            ttls: Mutex::new(Vec::new()),
            releases: Mutex::new(Vec::new()),
        }
    }

    pub(super) fn with_on_acquire(self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        *self.on_acquire.lock().unwrap() = Some(Box::new(hook));
        self
    }

    pub(super) fn with_on_contend(self, hook: impl Fn() + Send + Sync + 'static) -> Self {
        *self.on_contend.lock().unwrap() = Some(Box::new(hook));
        self
    }

    pub(super) fn acquires(&self) -> usize {
        self.acquires.load(Ordering::SeqCst)
    }

    pub(super) fn ttls(&self) -> Vec<Duration> {
        self.ttls.lock().unwrap().clone()
    }

    pub(super) fn releases(&self) -> Vec<(String, String)> {
        self.releases.lock().unwrap().clone()
    }
}

#[async_trait]
impl DistributedLock for FakeLock {
    async fn acquire(&self, _key: &str, ttl: Duration) -> Result<Option<String>, LockError> {
        self.ttls.lock().unwrap().push(ttl);
        let n = self.acquires.fetch_add(1, Ordering::SeqCst) + 1;
        let next = self.script.lock().unwrap().pop_front();
        match next {
            Some(Ok(Some(token))) => {
                if let Some(hook) = self.on_acquire.lock().unwrap().as_ref() {
                    hook();
                }
                Ok(Some(token))
            }
            Some(Ok(None)) => {
                if let Some(hook) = self.on_contend.lock().unwrap().as_ref() {
                    hook();
                }
                Ok(None)
            }
            Some(Err(e)) => Err(e),
            None if self.fallback_contended => {
                if let Some(hook) = self.on_contend.lock().unwrap().as_ref() {
                    hook();
                }
                Ok(None)
            }
            None => {
                if let Some(hook) = self.on_acquire.lock().unwrap().as_ref() {
                    hook();
                }
                Ok(Some(format!("tok-{n}")))
            }
        }
    }

    async fn release(&self, key: &str, token: &str) -> Result<(), LockError> {
        self.releases
            .lock()
            .unwrap()
            .push((key.to_owned(), token.to_owned()));
        Ok(())
    }
}

#[tokio::test]
async fn distributed_lock_releases_on_loader_error() {
    let cache = FakeCache::new();
    let lock = Arc::new(FakeLock::acquiring());
    let p = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            lock_ttl: Duration::from_secs(5),
            ttl_jitter: 0.0,
            ..Default::default()
        },
    )
    .with_lock(lock.clone());
    let err = p
        .get_or_load("k", Duration::from_secs(30), || async {
            Err(Error::new(ErrorCode::Internal, "loader", "boom"))
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Internal);
    assert_eq!(err.message(), "boom");
    assert_eq!(lock.acquires(), 1);
    assert_eq!(lock.ttls(), vec![Duration::from_secs(5)]);
    let releases = lock.releases();
    assert_eq!(releases.len(), 1);
    assert_eq!(releases[0].0, lock_key("k"));
    assert_eq!(releases[0].1, "tok-1");
    assert!(
        cache.stored("k").is_none(),
        "failed load must not write cache"
    );
}

#[tokio::test]
async fn distributed_lock_waits_for_holder_cache_without_loading() {
    let cache = FakeCache::new();
    let holder_cache = Arc::clone(&cache);
    let lock = Arc::new(FakeLock::always_contended().with_on_contend(move || {
        holder_cache.put("hot", b"from-holder", Duration::from_secs(30));
    }));
    let p = CacheProtection::new(
        cache,
        ProtectConfig {
            lock_wait: Duration::from_secs(1),
            lock_poll: Duration::from_millis(5),
            ..Default::default()
        },
    )
    .with_lock(lock.clone());
    let value = p
        .get_or_load("hot", Duration::from_secs(30), || async {
            Err(Error::new(
                ErrorCode::Internal,
                "test",
                "loader must not run",
            ))
        })
        .await
        .unwrap();
    assert_eq!(value, Some(b"from-holder".to_vec()));
    assert_eq!(lock.acquires(), 1);
    assert!(lock.releases().is_empty(), "never acquired -> no release");
}

#[tokio::test]
async fn distributed_lock_falls_back_to_direct_load_after_wait() {
    let cache = FakeCache::new();
    let lock = Arc::new(FakeLock::always_contended());
    let p = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            lock_wait: Duration::from_millis(40),
            lock_poll: Duration::from_millis(10),
            ttl_jitter: 0.0,
            ..Default::default()
        },
    )
    .with_lock(lock.clone());
    let calls = AtomicUsize::new(0);
    let start = Instant::now();
    let value = p
        .get_or_load("k", Duration::from_secs(30), || async {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(b"v".to_vec()))
        })
        .await
        .unwrap();
    assert_eq!(value, Some(b"v".to_vec()));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        lock.acquires() >= 2,
        "must wait/poll before fallback, got {}",
        lock.acquires()
    );
    assert!(
        lock.acquires() < 100,
        "polling must not busy-spin, got {}",
        lock.acquires()
    );
    assert!(start.elapsed() >= Duration::from_millis(30));
    assert!(lock.releases().is_empty());
    assert!(
        cache.stored("k").is_some(),
        "fallback load must still populate cache"
    );
}

#[tokio::test]
async fn distributed_lock_error_falls_back_to_load() {
    let cache = FakeCache::new();
    let lock = Arc::new(FakeLock::scripted(
        vec![Err(LockError::Other("redis down".into()))],
        false,
    ));
    let p = CacheProtection::new(cache.clone(), ProtectConfig::default()).with_lock(lock.clone());
    let value = p
        .get_or_load("k", Duration::from_secs(30), || async {
            Ok(Some(b"v".to_vec()))
        })
        .await
        .unwrap();
    assert_eq!(value, Some(b"v".to_vec()));
    assert_eq!(lock.acquires(), 1);
    assert!(lock.releases().is_empty());
    assert!(cache.stored("k").is_some());
}

#[tokio::test]
async fn distributed_lock_double_checks_cache_after_acquire() {
    let cache = FakeCache::new();
    let writer = Arc::clone(&cache);
    let lock = Arc::new(FakeLock::acquiring().with_on_acquire(move || {
        writer.put("k", b"fresh", Duration::from_secs(30));
    }));
    let p = CacheProtection::new(cache, ProtectConfig::default()).with_lock(lock.clone());
    let value = p
        .get_or_load("k", Duration::from_secs(30), || async {
            Err(Error::new(
                ErrorCode::Internal,
                "test",
                "loader must not run",
            ))
        })
        .await
        .unwrap();
    assert_eq!(value, Some(b"fresh".to_vec()));
    let releases = lock.releases();
    assert_eq!(
        releases.len(),
        1,
        "cache hit after acquire must release lock"
    );
    assert_eq!(releases[0].1, "tok-1");
}

#[tokio::test]
async fn distributed_lock_releases_when_leader_future_cancelled() {
    let cache = FakeCache::new();
    let lock = Arc::new(FakeLock::acquiring());
    let p = Arc::new(
        CacheProtection::new(
            cache,
            ProtectConfig {
                lock_ttl: Duration::from_secs(3),
                ..Default::default()
            },
        )
        .with_lock(lock.clone()),
    );
    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let handle = {
        let p = Arc::clone(&p);
        let started = Arc::clone(&started);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            p.get_or_load("k", Duration::from_secs(30), || async {
                started.notify_one();
                gate.notified().await;
                Ok(Some(b"x".to_vec()))
            })
            .await
        })
    };
    started.notified().await;
    assert_eq!(lock.acquires(), 1);
    handle.abort();
    let _ = handle.await;
    let deadline = Instant::now() + Duration::from_secs(1);
    while lock.releases().is_empty() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let releases = lock.releases();
    assert_eq!(
        releases.len(),
        1,
        "cancellation must trigger async lock release"
    );
    assert_eq!(releases[0], (lock_key("k"), "tok-1".to_string()));
    assert!(p.flights.lock().unwrap().is_empty());
}

#[test]
fn lock_ttl_and_poll_are_bounded() {
    let cache = FakeCache::new();
    let huge = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            lock_ttl: Duration::MAX,
            lock_poll: Duration::ZERO,
            ..Default::default()
        },
    );
    assert_eq!(huge.effective_lock_ttl(), MAX_LOCK_TTL);
    assert_eq!(huge.effective_lock_poll(), Duration::from_millis(1));
    let zero = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            lock_ttl: Duration::ZERO,
            ..Default::default()
        },
    );
    assert_eq!(zero.effective_lock_ttl(), MIN_LOCK_TTL);
    let ok = CacheProtection::new(
        cache,
        ProtectConfig {
            lock_ttl: Duration::from_secs(5),
            lock_poll: Duration::from_millis(7),
            ..Default::default()
        },
    );
    assert_eq!(ok.effective_lock_ttl(), Duration::from_secs(5));
    assert_eq!(ok.effective_lock_poll(), Duration::from_millis(7));
}
