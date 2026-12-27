// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// How often the in-memory store sweeps expired entries.
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);
/// Hard cap on in-memory entries; oldest-last-seen entries are evicted.
const MAX_ENTRIES: usize = 100_000;

/// Persisted outcome of a completed idempotent request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredResponse {
    pub status: u16,
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// Result of attempting to claim an idempotency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// Key is now owned by the caller; it may invoke the inner service.
    Acquired,
    /// Another request currently holds a live lease on the key.
    InProgress,
    /// The key already completed; replay the stored response.
    Completed(StoredResponse),
    /// Same key was used with a different request fingerprint.
    FingerprintMismatch,
}

#[async_trait]
pub trait IdempotencyStore: Send + Sync {
    /// Atomically claim `key` for `owner` with an in-progress lease.
    async fn claim(
        &self,
        key: &str,
        owner: &str,
        fingerprint: &str,
        lease: Duration,
    ) -> Result<Claim, String>;
    /// Store the completed response for `key`. Returns `false` if `owner` no
    /// longer holds the claim (expired, released, or taken over).
    async fn complete(
        &self,
        key: &str,
        owner: &str,
        response: &StoredResponse,
        ttl: Duration,
    ) -> Result<bool, String>;
    /// Release an in-progress claim owned by `owner` (no-op otherwise).
    async fn release(&self, key: &str, owner: &str) -> Result<(), String>;
    /// Best-effort release usable from `Drop` (no async context). Owner-token
    /// checked just like [`IdempotencyStore::release`].
    fn release_detached(&self, key: String, owner: String);
}

enum State {
    InProgress { owner: String },
    Completed(StoredResponse),
}

struct Entry {
    fingerprint: String,
    state: State,
    expires_at: Instant,
    last_seen: Instant,
}

struct Inner {
    entries: HashMap<String, Entry>,
    last_sweep: Instant,
}

/// In-memory idempotency store (default). Bounded like `rate limit MemoryStore`:
/// periodic sweep of expired entries plus an LRU cap.
pub struct MemoryIdempotencyStore {
    inner: Mutex<Inner>,
}

impl MemoryIdempotencyStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                last_sweep: Instant::now(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn claim_sync(&self, key: &str, owner: &str, fingerprint: &str, lease: Duration) -> Claim {
        let mut inner = self.lock();
        let now = Instant::now();
        if inner.last_sweep.elapsed() >= SWEEP_INTERVAL {
            inner.entries.retain(|_, e| e.expires_at > now);
            inner.last_sweep = now;
        }
        if let Some(entry) = inner.entries.get_mut(key) {
            if entry.expires_at > now {
                entry.last_seen = now;
                return match &entry.state {
                    State::InProgress { .. } if entry.fingerprint == fingerprint => {
                        Claim::InProgress
                    }
                    State::Completed(resp) if entry.fingerprint == fingerprint => {
                        Claim::Completed(resp.clone())
                    }
                    _ => Claim::FingerprintMismatch,
                };
            }
        }
        // Absent or expired (stale): take over the key atomically.
        inner.entries.remove(key);
        if inner.entries.len() >= MAX_ENTRIES {
            if let Some(oldest) = inner
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_seen)
                .map(|(k, _)| k.clone())
            {
                inner.entries.remove(&oldest);
            }
        }
        inner.entries.insert(
            key.to_string(),
            Entry {
                fingerprint: fingerprint.to_string(),
                state: State::InProgress {
                    owner: owner.to_string(),
                },
                expires_at: now + lease,
                last_seen: now,
            },
        );
        Claim::Acquired
    }

    fn complete_sync(
        &self,
        key: &str,
        owner: &str,
        response: &StoredResponse,
        ttl: Duration,
    ) -> bool {
        let mut inner = self.lock();
        let now = Instant::now();
        let missing_or_expired = matches!(inner.entries.get(key), Some(e) if e.expires_at <= now)
            || !inner.entries.contains_key(key);
        if missing_or_expired {
            inner.entries.remove(key);
            return false;
        }
        let owned = matches!(
            inner.entries.get(key),
            Some(Entry { state: State::InProgress { owner: current }, .. }) if current == owner
        );
        if !owned {
            return false;
        }
        if let Some(entry) = inner.entries.get_mut(key) {
            entry.state = State::Completed(response.clone());
            entry.expires_at = now + ttl;
            entry.last_seen = now;
        }
        true
    }

    fn release_sync(&self, key: &str, owner: &str) {
        let mut inner = self.lock();
        let matches = matches!(
            inner.entries.get(key),
            Some(Entry { state: State::InProgress { owner: current }, .. }) if current == owner
        );
        if matches {
            inner.entries.remove(key);
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lock().entries.len()
    }
}

impl Default for MemoryIdempotencyStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl IdempotencyStore for MemoryIdempotencyStore {
    async fn claim(
        &self,
        key: &str,
        owner: &str,
        fingerprint: &str,
        lease: Duration,
    ) -> Result<Claim, String> {
        Ok(self.claim_sync(key, owner, fingerprint, lease))
    }

    async fn complete(
        &self,
        key: &str,
        owner: &str,
        response: &StoredResponse,
        ttl: Duration,
    ) -> Result<bool, String> {
        Ok(self.complete_sync(key, owner, response, ttl))
    }

    async fn release(&self, key: &str, owner: &str) -> Result<(), String> {
        self.release_sync(key, owner);
        Ok(())
    }

    fn release_detached(&self, key: String, owner: String) {
        self.release_sync(&key, &owner);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resp(body: &str) -> StoredResponse {
        StoredResponse {
            status: 200,
            headers: vec![],
            body: body.as_bytes().to_vec(),
        }
    }

    #[tokio::test]
    async fn memory_claim_complete_release_flow() {
        let store = MemoryIdempotencyStore::new();
        assert_eq!(
            store
                .claim("k", "o1", "fp", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::Acquired
        );
        assert_eq!(
            store
                .claim("k", "o2", "fp", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::InProgress
        );
        assert_eq!(
            store
                .claim("k", "o2", "other", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::FingerprintMismatch
        );
        assert!(
            !store
                .complete("k", "o2", &resp("x"), Duration::from_secs(5))
                .await
                .unwrap(),
            "non-owner complete must be rejected"
        );
        assert!(
            store
                .complete("k", "o1", &resp("ok"), Duration::from_secs(5))
                .await
                .unwrap()
        );
        assert_eq!(
            store
                .claim("k", "o3", "fp", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::Completed(resp("ok"))
        );
        assert_eq!(
            store
                .claim("k", "o3", "other", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::FingerprintMismatch
        );
    }

    #[tokio::test]
    async fn memory_release_allows_reclaim_and_checks_owner() {
        let store = MemoryIdempotencyStore::new();
        assert_eq!(
            store
                .claim("k", "o1", "fp", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::Acquired
        );
        store.release("k", "o2").await.unwrap();
        assert_eq!(
            store
                .claim("k", "o1", "fp", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::InProgress,
            "non-owner release must not free the key"
        );
        store.release("k", "o1").await.unwrap();
        assert_eq!(
            store
                .claim("k", "o2", "fp", Duration::from_secs(5))
                .await
                .unwrap(),
            Claim::Acquired
        );
    }

    #[tokio::test]
    async fn memory_stale_takeover_fences_old_owner() {
        let store = MemoryIdempotencyStore::new();
        let lease = Duration::from_millis(30);
        assert_eq!(
            store.claim("k", "o1", "fp", lease).await.unwrap(),
            Claim::Acquired
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            store.claim("k", "o2", "fp", lease).await.unwrap(),
            Claim::Acquired,
            "expired lease may be taken over"
        );
        assert!(
            !store
                .complete("k", "o1", &resp("old"), Duration::from_secs(5))
                .await
                .unwrap(),
            "original owner's late complete must be fenced"
        );
        store.release("k", "o1").await.unwrap();
        assert_eq!(
            store.claim("k", "o3", "fp", lease).await.unwrap(),
            Claim::InProgress,
            "original owner's late release must not drop new claim"
        );
        assert!(
            store
                .complete("k", "o2", &resp("new"), Duration::from_secs(5))
                .await
                .unwrap()
        );
        assert_eq!(
            store.claim("k", "o3", "fp", lease).await.unwrap(),
            Claim::Completed(resp("new"))
        );
    }

    #[tokio::test]
    async fn memory_completed_ttl_expires() {
        let store = MemoryIdempotencyStore::new();
        let lease = Duration::from_secs(5);
        let ttl = Duration::from_millis(40);
        assert_eq!(
            store.claim("k", "o1", "fp", lease).await.unwrap(),
            Claim::Acquired
        );
        assert!(store.complete("k", "o1", &resp("ok"), ttl).await.unwrap());
        assert_eq!(
            store.claim("k", "o2", "fp", lease).await.unwrap(),
            Claim::Completed(resp("ok"))
        );
        tokio::time::sleep(Duration::from_millis(60)).await;
        assert_eq!(
            store.claim("k", "o3", "fp", lease).await.unwrap(),
            Claim::Acquired,
            "expired completed entry is re-executable"
        );
    }

    #[tokio::test]
    async fn memory_store_caps_entry_count() {
        let store = MemoryIdempotencyStore::new();
        let lease = Duration::from_secs(60);
        for i in 0..(MAX_ENTRIES + 5) {
            let _ = store
                .claim(&format!("k-{i}"), "o", "fp", lease)
                .await
                .unwrap();
        }
        assert_eq!(store.len(), MAX_ENTRIES, "entry cap enforced");
    }

    #[tokio::test]
    async fn memory_release_detached_checks_owner() {
        let store = MemoryIdempotencyStore::new();
        let lease = Duration::from_secs(5);
        assert_eq!(
            store.claim("k", "o1", "fp", lease).await.unwrap(),
            Claim::Acquired
        );
        store.release_detached("k".into(), "o2".into());
        assert_eq!(
            store.claim("k", "o2", "fp", lease).await.unwrap(),
            Claim::InProgress
        );
        store.release_detached("k".into(), "o1".into());
        assert_eq!(
            store.claim("k", "o2", "fp", lease).await.unwrap(),
            Claim::Acquired
        );
    }
}
