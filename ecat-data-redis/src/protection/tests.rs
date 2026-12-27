// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 防护层单测：全内存假 Cache / 假 DistributedLock，不依赖真实 Redis。
use super::*;
use async_trait::async_trait;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

mod lock_tests;

/// 内存版 Cache：记录原始 key/value/ttl，供断言负缓存键、抖动 TTL。
pub(super) struct FakeCache {
    data: Mutex<HashMap<String, (Vec<u8>, Duration)>>,
}

impl FakeCache {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self {
            data: Mutex::new(HashMap::new()),
        })
    }

    pub(super) fn put(&self, key: &str, value: &[u8], ttl: Duration) {
        self.data
            .lock()
            .unwrap()
            .insert(key.to_owned(), (value.to_vec(), ttl));
    }

    pub(super) fn stored(&self, key: &str) -> Option<(Vec<u8>, Duration)> {
        self.data.lock().unwrap().get(key).cloned()
    }
}

#[async_trait]
impl Cache for FakeCache {
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        Ok(self.stored(key).map(|(v, _)| v))
    }

    async fn set(&self, key: &str, value: &[u8], ttl: Duration) -> Result<(), Error> {
        self.put(key, value, ttl);
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), Error> {
        self.data.lock().unwrap().remove(key);
        Ok(())
    }
}

#[tokio::test]
async fn negative_cache_avoids_reload_and_uses_separate_key_space() {
    let cache = FakeCache::new();
    let p = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            null_ttl: Duration::from_secs(5),
            ttl_jitter: 0.0,
            ..Default::default()
        },
    );
    let calls = AtomicUsize::new(0);
    for _ in 0..2 {
        let out = p
            .get_or_load("user:1", Duration::from_secs(60), || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap();
        assert_eq!(out, None);
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "negative cache must skip loader"
    );
    assert!(
        cache.stored("user:1").is_none(),
        "negative result must not occupy the real cache key"
    );
    let (marker, ttl) = cache
        .stored(&format!("{NULL_KEY_PREFIX}user:1"))
        .expect("negative marker under reserved prefix");
    assert_eq!(marker, NULL_MARKER);
    assert_eq!(ttl, Duration::from_secs(5));
}

#[tokio::test]
async fn null_ttl_zero_disables_negative_caching() {
    let cache = FakeCache::new();
    let p = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            null_ttl: Duration::ZERO,
            ttl_jitter: 0.0,
            ..Default::default()
        },
    );
    let calls = AtomicUsize::new(0);
    for _ in 0..2 {
        let out = p
            .get_or_load("missing", Duration::from_secs(60), || async {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
            .unwrap();
        assert_eq!(out, None);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(cache.stored("missing").is_none());
    assert!(cache.stored(&format!("{NULL_KEY_PREFIX}missing")).is_none());
}

#[tokio::test]
async fn reserved_prefix_key_is_rejected() {
    let cache = FakeCache::new();
    let p = CacheProtection::new(cache, ProtectConfig::default());
    let key = format!("{NULL_KEY_PREFIX}x");
    let err = p
        .get_or_load(&key, Duration::from_secs(1), || async {
            Err(Error::new(
                ErrorCode::Internal,
                "test",
                "loader must not run",
            ))
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
}

#[tokio::test]
async fn positive_entries_stay_raw_and_plain_cache_operations_work() {
    let cache = FakeCache::new();
    let p = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            ttl_jitter: 0.0,
            ..Default::default()
        },
    );
    let value = p
        .get_or_load("k", Duration::from_secs(30), || async {
            Ok(Some(b"raw".to_vec()))
        })
        .await
        .unwrap();
    assert_eq!(value, Some(b"raw".to_vec()));
    assert_eq!(
        cache.stored("k"),
        Some((b"raw".to_vec(), Duration::from_secs(30))),
        "positive entries must stay under the original key with raw bytes"
    );
    cache
        .set("plain", b"v", Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(cache.get("plain").await.unwrap(), Some(b"v".to_vec()));
    let got = p
        .get_or_load("plain", Duration::from_secs(10), || async {
            Err(Error::new(
                ErrorCode::Internal,
                "test",
                "loader must not run",
            ))
        })
        .await
        .unwrap();
    assert_eq!(got, Some(b"v".to_vec()));
}

#[tokio::test]
async fn stored_ttls_are_jittered_within_bounds() {
    let cache = FakeCache::new();
    let p = CacheProtection::new(
        cache.clone(),
        ProtectConfig {
            ttl_jitter: 0.2,
            null_ttl: Duration::from_secs(100),
            ..Default::default()
        },
    );
    p.get_or_load("pos", Duration::from_secs(100), || async {
        Ok(Some(b"v".to_vec()))
    })
    .await
    .unwrap();
    p.get_or_load("neg", Duration::from_secs(100), || async { Ok(None) })
        .await
        .unwrap();
    for key in ["pos", &format!("{NULL_KEY_PREFIX}neg")] {
        let (_, ttl) = cache.stored(key).expect("entry stored");
        assert!(
            ttl <= Duration::from_secs(100) && ttl >= Duration::from_secs(80),
            "{key}: ttl {ttl:?} outside [80s, 100s]"
        );
    }
}

#[tokio::test]
async fn concurrent_misses_coalesce_to_one_loader_call() {
    let cache = FakeCache::new();
    let p = Arc::new(CacheProtection::new(cache, ProtectConfig::default()));
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let mut tasks = Vec::new();
    for _ in 0..8 {
        let p = Arc::clone(&p);
        let calls = Arc::clone(&calls);
        let started = Arc::clone(&started);
        let gate = Arc::clone(&gate);
        tasks.push(tokio::spawn(async move {
            p.get_or_load("hot", Duration::from_secs(60), || async {
                calls.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                gate.notified().await;
                Ok(Some(b"value".to_vec()))
            })
            .await
        }));
    }
    started.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();
    for task in tasks {
        assert_eq!(task.await.unwrap().unwrap(), Some(b"value".to_vec()));
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        p.flights.lock().unwrap().is_empty(),
        "flight map must be cleaned up"
    );
}

#[tokio::test]
async fn leader_error_propagates_to_waiters() {
    let cache = FakeCache::new();
    let p = Arc::new(CacheProtection::new(cache, ProtectConfig::default()));
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let mut tasks = Vec::new();
    for _ in 0..5 {
        let p = Arc::clone(&p);
        let calls = Arc::clone(&calls);
        let started = Arc::clone(&started);
        let gate = Arc::clone(&gate);
        tasks.push(tokio::spawn(async move {
            p.get_or_load("hot", Duration::from_secs(60), || async {
                calls.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                gate.notified().await;
                Err(Error::new(ErrorCode::Internal, "loader", "db down"))
            })
            .await
        }));
    }
    started.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();
    for task in tasks {
        let err = task.await.unwrap().unwrap_err();
        assert_eq!(err.code, ErrorCode::Internal);
        assert!(err.message().contains("db down"), "got: {err}");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(p.flights.lock().unwrap().is_empty());
}

#[tokio::test]
async fn leader_cancellation_notifies_waiters_and_cleans_up() {
    let cache = FakeCache::new();
    let p = Arc::new(CacheProtection::new(
        cache,
        ProtectConfig {
            wait_timeout: Duration::from_secs(5),
            ..Default::default()
        },
    ));
    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let leader = {
        let p = Arc::clone(&p);
        let started = Arc::clone(&started);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            p.get_or_load("k", Duration::from_secs(60), || async {
                started.notify_one();
                gate.notified().await;
                Ok(Some(b"never".to_vec()))
            })
            .await
        })
    };
    started.notified().await;
    let waiter = {
        let p = Arc::clone(&p);
        tokio::spawn(async move {
            p.get_or_load("k", Duration::from_secs(60), || async {
                Err(Error::new(
                    ErrorCode::Internal,
                    "test",
                    "waiter loader must not run",
                ))
            })
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    leader.abort();
    let _ = leader.await;
    let err = tokio::time::timeout(Duration::from_secs(1), waiter)
        .await
        .expect("waiter must not hang")
        .unwrap()
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(err.message().contains("cancelled"), "got: {err}");
    assert!(p.flights.lock().unwrap().is_empty());
}

#[tokio::test]
async fn waiter_times_out_with_bounded_wait() {
    let cache = FakeCache::new();
    let p = Arc::new(CacheProtection::new(
        cache,
        ProtectConfig {
            wait_timeout: Duration::from_millis(50),
            ..Default::default()
        },
    ));
    let started = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let leader = {
        let p = Arc::clone(&p);
        let started = Arc::clone(&started);
        let gate = Arc::clone(&gate);
        tokio::spawn(async move {
            p.get_or_load("k", Duration::from_secs(60), || async {
                started.notify_one();
                gate.notified().await;
                Ok(Some(b"slow".to_vec()))
            })
            .await
        })
    };
    started.notified().await;
    let start = Instant::now();
    let err = p
        .get_or_load("k", Duration::from_secs(60), || async {
            Err(Error::new(
                ErrorCode::Internal,
                "test",
                "waiter loader must not run",
            ))
        })
        .await
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DeadlineExceeded);
    assert!(start.elapsed() >= Duration::from_millis(40));
    assert!(start.elapsed() < Duration::from_secs(1));
    leader.abort();
    let _ = leader.await;
}

#[test]
fn jitter_stays_within_bounds() {
    let ttl = Duration::from_secs(100);
    assert_eq!(jitter_ttl("k", ttl, 0.0), ttl);
    assert_eq!(jitter_ttl("k", ttl, f64::NAN), ttl);
    for i in 0..1000 {
        let out = jitter_ttl(&format!("k{i}"), ttl, 0.2);
        assert!(out <= ttl, "{out:?}");
        assert!(out >= Duration::from_secs(80), "{out:?}");
    }
    let clamped = jitter_ttl("k", Duration::from_millis(10), 5.0);
    assert!(
        clamped <= Duration::from_millis(10) && clamped >= Duration::from_millis(1),
        "{clamped:?}"
    );
    assert_eq!(jitter_ttl("k", Duration::ZERO, 0.2), Duration::ZERO);
    let huge = jitter_ttl("k", Duration::MAX, 0.2);
    assert!(huge <= Duration::MAX && huge > Duration::ZERO);
}

#[test]
fn bloom_filter_has_no_false_negatives_and_bounded_false_positives() {
    let mut filter = BloomFilter::new(100, 0.01);
    for i in 0..100 {
        filter.insert(format!("item-{i}").as_bytes());
    }
    for i in 0..100 {
        assert!(filter.contains(format!("item-{i}").as_bytes()));
    }
    let mut false_positives = 0;
    for i in 0..1000 {
        if filter.contains(format!("other-{i}").as_bytes()) {
            false_positives += 1;
        }
    }
    assert!(
        false_positives < 100,
        "false positive rate too high: {false_positives}/1000"
    );
}
