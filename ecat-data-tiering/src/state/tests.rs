// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 状态表与状态机：SQLite 内存库上的回环、幂等 upsert 与迁移拒绝。
use std::sync::Arc;
use std::time::Duration as StdDuration;

use ecat_data::{Dialect, RdbmsError, Row, SqlExecutor};
use ecat_data_sqlx::{PoolParams, SqlxClient};
use ecat_lock::{DistributedLock, FencedLock};
use time::{Duration, OffsetDateTime};

use super::{ArchiveJobState, ArchivePhase, ArchiveStateStore};
use crate::TieringError;

/// 单连接池：`sqlite::memory:` 的库随连接存在，多连接会各看各的空库。
async fn fresh_store() -> ArchiveStateStore {
    let params = PoolParams {
        max_connections: 1,
        ..PoolParams::default()
    };
    let db = SqlxClient::connect_with_params("sqlite::memory:", &params)
        .await
        .unwrap();
    let store = ArchiveStateStore::new(Arc::new(db));
    store.ensure_schema().await.unwrap();
    store
}

fn job(phase: ArchivePhase) -> ArchiveJobState {
    ArchiveJobState {
        table: "events".into(),
        partition: "2026_01".into(),
        chunk: 3,
        low_id: 100,
        high_id: 199,
        rows: 100,
        checksum: None,
        phase,
        updated_at: OffsetDateTime::from_unix_timestamp(1_767_225_600).unwrap(),
    }
}

async fn phase_of(store: &ArchiveStateStore) -> ArchivePhase {
    store
        .load("events", "2026_01", 3)
        .await
        .unwrap()
        .unwrap()
        .phase
}

#[tokio::test]
async fn state_roundtrip_and_idempotent_upsert() {
    let store = fresh_store().await;
    let mut s = job(ArchivePhase::Pending);
    store.upsert(&s).await.unwrap();
    assert_eq!(
        store.load("events", "2026_01", 3).await.unwrap(),
        Some(s.clone())
    );

    s.rows = 42;
    s.checksum = Some("deadbeef".into());
    s.phase = ArchivePhase::Copied;
    s.updated_at += Duration::seconds(60);
    store.upsert(&s).await.unwrap();

    assert_eq!(store.load("events", "2026_01", 3).await.unwrap(), Some(s));
    let count = store
        .db
        .query("SELECT COUNT(*) AS n FROM tier_archive_jobs")
        .await
        .unwrap();
    assert_eq!(
        count[0].get("n"),
        Some(&serde_json::json!(1)),
        "同主键 upsert 不得新增行"
    );
}

#[tokio::test]
async fn state_invalid_transition_is_rejected() {
    let store = fresh_store().await;
    store.upsert(&job(ArchivePhase::Pending)).await.unwrap();

    let err = store
        .advance("events", "2026_01", 3, ArchivePhase::Verified, None)
        .await
        .unwrap_err();
    assert!(matches!(err, TieringError::State(_)), "{err}");
    assert_eq!(phase_of(&store).await, ArchivePhase::Pending);

    // 合法路径上 checksum 可选：Some 写入，None 保留原值。
    store
        .advance("events", "2026_01", 3, ArchivePhase::Copied, Some("sum"))
        .await
        .unwrap();
    store
        .advance("events", "2026_01", 3, ArchivePhase::Verified, None)
        .await
        .unwrap();
    let loaded = store.load("events", "2026_01", 3).await.unwrap().unwrap();
    assert_eq!(loaded.phase, ArchivePhase::Verified);
    assert_eq!(loaded.checksum.as_deref(), Some("sum"));
    assert!(loaded.updated_at > job(ArchivePhase::Pending).updated_at);
}

#[tokio::test]
async fn state_verified_required_before_dropped() {
    let store = fresh_store().await;
    store.upsert(&job(ArchivePhase::Pending)).await.unwrap();

    assert!(
        store
            .advance("events", "2026_01", 3, ArchivePhase::Dropped, None)
            .await
            .is_err(),
        "Pending 不能直接 Dropped"
    );
    assert_eq!(phase_of(&store).await, ArchivePhase::Pending);

    store
        .advance("events", "2026_01", 3, ArchivePhase::Copied, Some("sum"))
        .await
        .unwrap();
    assert!(
        store
            .advance("events", "2026_01", 3, ArchivePhase::Dropped, None)
            .await
            .is_err(),
        "Copied 不能直接 Dropped"
    );
    assert_eq!(phase_of(&store).await, ArchivePhase::Copied);

    store
        .advance("events", "2026_01", 3, ArchivePhase::Verified, None)
        .await
        .unwrap();
    store
        .advance("events", "2026_01", 3, ArchivePhase::Dropped, None)
        .await
        .unwrap();
    assert_eq!(phase_of(&store).await, ArchivePhase::Dropped);
    assert!(
        store
            .advance("events", "2026_01", 3, ArchivePhase::Dropped, None)
            .await
            .is_err(),
        "Dropped 是终态"
    );
}

#[tokio::test]
async fn state_load_missing_returns_none() {
    let store = fresh_store().await;
    assert!(store.load("events", "2026_01", 99).await.unwrap().is_none());
    let err = store
        .advance("events", "2026_01", 99, ArchivePhase::Copied, None)
        .await
        .unwrap_err();
    assert!(matches!(err, TieringError::State(_)), "{err}");
}

#[tokio::test]
async fn state_reset_partition_clears_stale_rows() {
    let store = fresh_store().await;
    store.upsert(&job(ArchivePhase::Verified)).await.unwrap();
    let other = ArchiveJobState {
        partition: "2026_02".into(),
        ..job(ArchivePhase::Verified)
    };
    store.upsert(&other).await.unwrap();

    assert_eq!(store.reset_partition("events", "2026_01").await.unwrap(), 1);
    assert!(store.load("events", "2026_01", 3).await.unwrap().is_none());
    assert!(
        store.load("events", "2026_02", 3).await.unwrap().is_some(),
        "只清目标分区"
    );
}

#[tokio::test]
async fn state_mssql_is_unsupported() {
    struct Mssql;
    #[async_trait::async_trait]
    impl SqlExecutor for Mssql {
        async fn execute(&self, _sql: &str) -> Result<u64, RdbmsError> {
            Ok(0)
        }
        async fn query(&self, _sql: &str) -> Result<Vec<Row>, RdbmsError> {
            Ok(Vec::new())
        }
        fn dialect(&self) -> Dialect {
            Dialect::Mssql
        }
    }

    let store = ArchiveStateStore::new(Arc::new(Mssql));
    assert!(matches!(
        store.ensure_schema().await,
        Err(TieringError::UnsupportedDialect)
    ));
    assert!(matches!(
        store.upsert(&job(ArchivePhase::Pending)).await,
        Err(TieringError::UnsupportedDialect)
    ));
    assert!(matches!(
        store
            .advance("events", "2026_01", 3, ArchivePhase::Copied, None)
            .await,
        Err(TieringError::UnsupportedDialect)
    ));
}

#[tokio::test]
async fn state_latest_updated_at_none_when_empty() {
    let store = fresh_store().await;
    assert_eq!(store.latest_updated_at("events").await.unwrap(), None);
}

#[tokio::test]
async fn state_latest_updated_at_returns_max_for_table() {
    let store = fresh_store().await;
    let base = OffsetDateTime::from_unix_timestamp(1_767_225_600).unwrap();
    let mut first = job(ArchivePhase::Copied);
    first.updated_at = base;
    let mut second = job(ArchivePhase::Copied);
    second.partition = "2026_02".into();
    second.updated_at = base + Duration::hours(2);
    let mut other = job(ArchivePhase::Copied);
    other.table = "other".into();
    other.updated_at = base + Duration::hours(5);
    store.upsert(&first).await.unwrap();
    store.upsert(&second).await.unwrap();
    store.upsert(&other).await.unwrap();

    assert_eq!(
        store.latest_updated_at("events").await.unwrap(),
        Some(second.updated_at)
    );
    assert_eq!(
        store.latest_updated_at("other").await.unwrap(),
        Some(other.updated_at)
    );
}

#[tokio::test]
async fn state_seed_inserts_only_missing_rows() {
    let store = fresh_store().await;
    let mut s = job(ArchivePhase::Pending);
    s.checksum = Some("first".into());
    assert!(store.seed(&s).await.unwrap());
    assert!(!store.seed(&s).await.unwrap(), "同主键重复播种不得插入");
    let count = store
        .db
        .query("SELECT COUNT(*) AS n FROM tier_archive_jobs")
        .await
        .unwrap();
    assert_eq!(count[0].get("n"), Some(&serde_json::json!(1)));

    store
        .advance("events", "2026_01", 3, ArchivePhase::Copied, Some("sum"))
        .await
        .unwrap();
    store
        .advance("events", "2026_01", 3, ArchivePhase::Verified, None)
        .await
        .unwrap();
    let mut stale = job(ArchivePhase::Pending);
    stale.checksum = Some("stale".into());
    assert!(!store.seed(&stale).await.unwrap());
    let loaded = store.load("events", "2026_01", 3).await.unwrap().unwrap();
    assert_eq!(
        loaded.phase,
        ArchivePhase::Verified,
        "seed 不得覆盖后续阶段"
    );
    assert_eq!(loaded.checksum.as_deref(), Some("sum"));
}

#[tokio::test]
async fn state_lock_acquire_fence_renew_and_release() {
    let store = fresh_store().await;
    let ttl = StdDuration::from_secs(30);
    let guard = store
        .acquire_fenced("archive", ttl)
        .await
        .unwrap()
        .expect("free lock");
    assert_eq!(guard.fence, 1);

    // 持有期间竞争者拿不到，且失败尝试也会推进 fence。
    assert!(
        store
            .acquire_fenced("archive", ttl)
            .await
            .unwrap()
            .is_none()
    );
    assert!(!store.validate_fence("archive", guard.fence).await.unwrap());
    assert!(
        store
            .validate_fence("archive", guard.fence + 1)
            .await
            .unwrap()
    );

    store.renew("archive", &guard.token, ttl).await.unwrap();
    assert!(store.renew("archive", "wrong-token", ttl).await.is_err());
    assert!(store.release("archive", "wrong-token").await.is_err());
    store.release("archive", &guard.token).await.unwrap();

    let again = store
        .acquire_fenced("archive", ttl)
        .await
        .unwrap()
        .expect("released lock");
    assert_eq!(again.fence, 3, "release 后重新获取仍单调递增");
    assert_ne!(again.token, guard.token);
}

#[tokio::test]
async fn state_lock_expires_and_plain_acquire_delegates() {
    let store = fresh_store().await;
    let first = store
        .acquire_fenced("expired", StdDuration::ZERO)
        .await
        .unwrap()
        .expect("zero ttl still acquirable");
    assert!(
        store
            .renew("expired", &first.token, StdDuration::from_secs(30))
            .await
            .is_err(),
        "已过期租约不得续租"
    );
    let second = store
        .acquire_fenced("expired", StdDuration::from_secs(30))
        .await
        .unwrap()
        .expect("expired lease is reacquirable");
    assert_eq!(second.fence, first.fence + 1);

    let token = store
        .acquire("plain", StdDuration::from_secs(30))
        .await
        .unwrap()
        .expect("plain acquire");
    assert!(
        store
            .acquire("plain", StdDuration::from_secs(30))
            .await
            .unwrap()
            .is_none()
    );
    store.release("plain", &token).await.unwrap();
}
