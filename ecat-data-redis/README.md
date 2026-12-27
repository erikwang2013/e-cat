# ecat-data-redis

Redis cache client for e-cat.

Part of the [e-cat](https://github.com/erikwang2013/e-cat) ecosystem.

## Cache protection

`CacheProtection` wraps any `ecat_data::Cache` and adds:

- **Penetration**: loader `None` results are cached under `NULL_KEY_PREFIX` with
  `ProtectConfig::null_ttl` (0 disables negative caching). Keys starting with
  `NULL_KEY_PREFIX` are rejected, so negative entries cannot collide with real keys.
  `BloomFilter` is a small dependency-free existence filter you can check before
  loading and populate after positive loads.
- **Breakdown**: concurrent misses for one key in the same process coalesce to a
  single loader call. With `.with_lock(Arc<RedisLock>)` (any `DistributedLock`),
  cross-process rebuilds use a SET NX PX lock; waiters poll the cache up to
  `lock_wait`, then fall back to loading directly. Lock TTL is clamped to
  `[1ms, 60s]`, and the lock is released on success, error, and cancellation
  (asynchronous release on drop needs a Tokio runtime; otherwise the bounded lock
  TTL expires it).
- **Avalanche**: `jitter_ttl` (also usable with plain `Cache::set`) spreads TTLs
  downward within `[ttl * (1 - ratio), ttl]`, using key hash + time via splitmix64.

```rust
use std::sync::Arc;
use std::time::Duration;
use ecat_data_redis::{CacheProtection, ProtectConfig, RedisCache, RedisLock};

let cache = Arc::new(RedisCache::connect("redis://127.0.0.1:6379").await?);
let lock = Arc::new(RedisLock::connect("redis://127.0.0.1:6379").await?);
let protected = CacheProtection::new(cache, ProtectConfig::default()).with_lock(lock);

let value = protected
    .get_or_load("user:42", Duration::from_secs(300), || async {
        // load from source; Ok(None) means "does not exist"
        Ok(Some(b"payload".to_vec()))
    })
    .await?;
```

Caveats:

- Positive entries are stored under the original key with raw bytes (no envelope),
  so plain `Cache` reads stay compatible.
- Loader and cache errors propagate to all coalesced waiters (code/reason/message;
  the original error cause chain is not cloned). Failed loads are not cached.
- Waiters time out with `DeadlineExceeded` after `ProtectConfig::wait_timeout`.
- If the distributed lock cannot be acquired or errors, loading falls back to a
  direct un-locked load, so duplicate loads are possible under degradation.
- Negative cache markers are ignored when `null_ttl == 0`.
