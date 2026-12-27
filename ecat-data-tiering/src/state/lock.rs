// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 状态库承载的租约锁（`FencedLock`），供无 Redis 的 CLI/单库部署使用。
//!
//! 表 `tier_archive_locks` 每 key 一行：`token` 持有者、单调 `fence`、`expires_at`
//! （Unix 毫秒）。acquire 每次先原子 `fence = fence + 1`，再在「已过期且 fence
//! 未变」条件下写入 token，防止并发持有者同时成功。
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ecat_data::Dialect;
use ecat_lock::{DistributedLock, FenceGuard, FencedLock, LockError};
use serde_json::Value;
use time::OffsetDateTime;

use super::{ArchiveStateStore, LOCK_TABLE, placeholder};

#[async_trait]
impl FencedLock for ArchiveStateStore {
    async fn acquire_fenced(
        &self,
        key: &str,
        ttl: Duration,
    ) -> Result<Option<FenceGuard>, LockError> {
        self.lock_acquire(key, ttl).await
    }

    async fn validate_fence(&self, key: &str, fence: u64) -> Result<bool, LockError> {
        let dialect = self.dialect().map_err(db_err)?;
        let sql = format!(
            "SELECT fence FROM {LOCK_TABLE} WHERE lock_key = {}",
            placeholder(dialect, 1)
        );
        let rows = self
            .db
            .query_with(&sql, &[Value::String(key.into())])
            .await
            .map_err(db_err)?;
        let current = rows
            .first()
            .and_then(|row| row.get("fence"))
            .and_then(Value::as_i64)
            .ok_or_else(|| LockError::Other("lock row missing".into()))?;
        Ok(u64::try_from(current).ok() == Some(fence))
    }
}

#[async_trait]
impl DistributedLock for ArchiveStateStore {
    async fn acquire(&self, key: &str, ttl: Duration) -> Result<Option<String>, LockError> {
        Ok(self.lock_acquire(key, ttl).await?.map(|guard| guard.token))
    }

    async fn release(&self, key: &str, token: &str) -> Result<(), LockError> {
        let dialect = self.dialect().map_err(db_err)?;
        let sql = format!(
            "UPDATE {LOCK_TABLE} SET token = '', expires_at = 0 \
             WHERE lock_key = {} AND token = {}",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
        );
        let params = [Value::String(key.into()), Value::String(token.into())];
        let affected = self.db.execute_with(&sql, &params).await.map_err(db_err)?;
        if affected == 0 {
            return Err(LockError::Other("lock token mismatch".into()));
        }
        Ok(())
    }

    async fn renew(&self, key: &str, token: &str, ttl: Duration) -> Result<(), LockError> {
        let dialect = self.dialect().map_err(db_err)?;
        let now = now_ms();
        let expires = now.saturating_add(ttl_ms(ttl));
        let sql = format!(
            "UPDATE {LOCK_TABLE} SET expires_at = {} \
             WHERE lock_key = {} AND token = {} AND expires_at > {}",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
            placeholder(dialect, 3),
            placeholder(dialect, 4),
        );
        let params = [
            Value::Number(expires.into()),
            Value::String(key.into()),
            Value::String(token.into()),
            Value::Number(now.into()),
        ];
        let affected = self.db.execute_with(&sql, &params).await.map_err(db_err)?;
        if affected == 0 {
            return Err(LockError::Other("lock is not held or expired".into()));
        }
        Ok(())
    }
}

impl ArchiveStateStore {
    async fn lock_acquire(
        &self,
        key: &str,
        ttl: Duration,
    ) -> Result<Option<FenceGuard>, LockError> {
        let dialect = self.dialect().map_err(db_err)?;
        let now = now_ms();
        let expires = now.saturating_add(ttl_ms(ttl));
        let token = unique_token();
        let p = |n| placeholder(dialect, n);
        let key_value = Value::String(key.into());

        let ensure = match dialect {
            Dialect::MySql => format!(
                "INSERT IGNORE INTO {LOCK_TABLE} (lock_key, token, fence, expires_at) \
                 VALUES ({}, '', 0, 0)",
                p(1)
            ),
            _ => format!(
                "INSERT INTO {LOCK_TABLE} (lock_key, token, fence, expires_at) \
                 VALUES ({}, '', 0, 0) ON CONFLICT (lock_key) DO NOTHING",
                p(1)
            ),
        };
        self.db
            .execute_with(&ensure, &[key_value.clone()])
            .await
            .map_err(db_err)?;
        self.db
            .execute_with(
                &format!(
                    "UPDATE {LOCK_TABLE} SET fence = fence + 1 WHERE lock_key = {}",
                    p(1)
                ),
                &[key_value.clone()],
            )
            .await
            .map_err(db_err)?;

        let rows = self
            .db
            .query_with(
                &format!(
                    "SELECT fence, expires_at FROM {LOCK_TABLE} WHERE lock_key = {}",
                    p(1)
                ),
                &[key_value.clone()],
            )
            .await
            .map_err(db_err)?;
        let row = rows
            .first()
            .ok_or_else(|| LockError::Other("lock row missing".into()))?;
        let fence = row
            .get("fence")
            .and_then(Value::as_i64)
            .ok_or_else(|| LockError::Other("lock fence missing".into()))?;
        let current_expires = row
            .get("expires_at")
            .and_then(Value::as_i64)
            .ok_or_else(|| LockError::Other("lock expires_at missing".into()))?;
        if current_expires > now {
            return Ok(None);
        }

        let sql = format!(
            "UPDATE {LOCK_TABLE} SET token = {}, expires_at = {} \
             WHERE lock_key = {} AND fence = {} AND expires_at <= {}",
            p(1),
            p(2),
            p(3),
            p(4),
            p(5),
        );
        let params = [
            Value::String(token.clone()),
            Value::Number(expires.into()),
            key_value,
            Value::Number(fence.into()),
            Value::Number(now.into()),
        ];
        let affected = self.db.execute_with(&sql, &params).await.map_err(db_err)?;
        if affected == 0 {
            return Ok(None);
        }
        let fence =
            u64::try_from(fence).map_err(|_| LockError::Other("lock fence out of range".into()))?;
        Ok(Some(FenceGuard { token, fence }))
    }
}

fn unique_token() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{}-{nanos}-{seq}", std::process::id())
}

fn now_ms() -> i64 {
    i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX)
}

fn ttl_ms(ttl: Duration) -> i64 {
    i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX).max(0)
}

fn db_err(error: impl std::fmt::Display) -> LockError {
    LockError::Other(error.to_string())
}
