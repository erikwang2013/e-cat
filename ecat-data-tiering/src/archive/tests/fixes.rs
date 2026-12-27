// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 评审修复：限速/单次运行预算的注入时钟，以及 `DROP PARTITION` 前的行数对账。

use std::sync::Mutex;
use std::time::Duration as StdDuration;

use async_trait::async_trait;
use time::OffsetDateTime;

use super::*;
use crate::Pacer;
use crate::archive::throttle_delay;
use ecat_data::Row;
use serde_json::json;

/// 可控时钟：每次 `elapsed()` 先返回当前值再走 `step`，测试无需真实等待。
struct FakePacer {
    elapsed: Mutex<StdDuration>,
    step: StdDuration,
    waits: Mutex<Vec<StdDuration>>,
}

impl FakePacer {
    fn new(step: StdDuration) -> Arc<Self> {
        Arc::new(Self {
            elapsed: Mutex::new(StdDuration::ZERO),
            step,
            waits: Mutex::new(Vec::new()),
        })
    }

    fn waits(&self) -> Vec<StdDuration> {
        self.waits.lock().unwrap().clone()
    }
}

#[async_trait]
impl Pacer for FakePacer {
    fn elapsed(&self) -> StdDuration {
        let mut elapsed = self.elapsed.lock().unwrap();
        let now = *elapsed;
        *elapsed += self.step;
        now
    }

    async fn wait(&self, delay: StdDuration) {
        self.waits.lock().unwrap().push(delay);
    }
}

#[test]
fn throttle_delay_keeps_average_rate_under_limit() {
    let secs = StdDuration::from_secs;
    assert_eq!(throttle_delay(3, 1, StdDuration::ZERO), secs(3));
    assert_eq!(
        throttle_delay(3, 1, StdDuration::from_millis(3_500)),
        StdDuration::ZERO,
        "已落后于目标速率时不再等待"
    );
    assert_eq!(throttle_delay(1, 0, StdDuration::ZERO), StdDuration::ZERO);
}

#[tokio::test]
async fn archive_applies_rate_limit() {
    let mut config = config(1);
    config.max_rows_per_sec = Some(1);
    let pacer = FakePacer::new(StdDuration::ZERO);
    let (job, state) = job(
        config,
        FakeHot::new(
            &["p2026_01"],
            vec![event_row(1), event_row(2), event_row(3)],
        ),
        FakeCold::new(true),
        Some(FakeLock::new(false)),
    )
    .await;

    let report = job.with_pacer(pacer.clone()).run_once().await.unwrap();

    assert_eq!(
        pacer.waits(),
        vec![
            StdDuration::from_secs(1),
            StdDuration::from_secs(2),
            StdDuration::from_secs(3)
        ],
        "每写一行都按 max_rows_per_sec 限速"
    );
    assert_eq!(report.chunks, 3);
    assert_eq!(report.rows, 3);
    for chunk in 0..3 {
        assert_eq!(phase_of(&state, chunk).await, ArchivePhase::Verified);
    }
}

#[tokio::test]
async fn archive_zero_rate_means_unlimited() {
    let mut config = config(1);
    config.max_rows_per_sec = Some(0);
    let pacer = FakePacer::new(StdDuration::ZERO);
    let (job, state) = job(
        config,
        FakeHot::new(&["p2026_01"], vec![event_row(1), event_row(2)]),
        FakeCold::new(true),
        Some(FakeLock::new(false)),
    )
    .await;

    let report = job.with_pacer(pacer.clone()).run_once().await.unwrap();

    assert!(pacer.waits().is_empty(), "0 = 不限速");
    assert_eq!(report.chunks, 2);
    assert_eq!(phase_of(&state, 0).await, ArchivePhase::Verified);
}

#[tokio::test]
async fn archive_stops_at_run_deadline_and_resumes() {
    let db = fresh_db().await;
    let state = ArchiveStateStore::new(db.clone());
    state.ensure_schema().await.unwrap();
    let inspect = ArchiveStateStore::new(db.clone());

    let hot = FakeHot::new(
        &["p2026_01"],
        vec![event_row(1), event_row(2), event_row(3)],
    );
    let cold = FakeCold::new(true);
    // elapsed() 第二次调用即 1s：预算到点，只应跑完 chunk 0。
    let pacer = FakePacer::new(StdDuration::from_secs(1));
    let first = ArchiveJob::new(
        hot.clone(),
        cold.clone(),
        state,
        config(1),
        Some(FakeLock::new(false)),
    )
    .with_run_timeout(StdDuration::from_secs(1))
    .with_pacer(pacer.clone());
    let report = first.run_once().await.unwrap();

    assert_eq!(report.chunks, 1);
    assert_eq!(report.dropped_partitions, 0);
    assert_eq!(phase_of(&inspect, 0).await, ArchivePhase::Verified);
    assert!(
        inspect
            .load("events", "p2026_01", 1)
            .await
            .unwrap()
            .is_none()
    );

    // 续跑：同一状态库 + 同一批行；chunk 0 不重复写。
    let cold2 = FakeCold::new(true);
    let second = ArchiveJob::new(
        hot,
        cold2.clone(),
        ArchiveStateStore::new(db),
        config(1),
        Some(FakeLock::new(false)),
    );
    let report = second.run_once().await.unwrap();

    assert_eq!(report.chunks, 2);
    let written: Vec<u64> = cold2.writes.lock().unwrap().iter().map(|w| w.2).collect();
    assert_eq!(written, vec![1, 2]);
    for chunk in 0..3 {
        assert_eq!(phase_of(&inspect, chunk).await, ArchivePhase::Verified);
    }
}

async fn seed_verified_past_retention(state: &ArchiveStateStore) {
    for (chunk, low_id, high_id) in [(0, 1, 2), (1, 3, 4)] {
        let mut job_state = verified(chunk, low_id, high_id);
        job_state.updated_at = OffsetDateTime::now_utc() - time::Duration::days(30);
        state.upsert(&job_state).await.unwrap();
    }
}

fn changed_row(id: i64, payload: &str) -> Row {
    Row::new(
        vec!["id".into(), "ts".into(), "payload".into()],
        vec![json!(id), json!("2025-01-01 00:00:00"), json!(payload)],
    )
}

#[tokio::test]
async fn archive_skips_drop_when_partition_row_count_changed() {
    // 走查后分区里又多了一行（回填/并发写）：两个已归档 chunk 只有 4 行。
    let hot = FakeHot::new(&["p2026_01"], (1..=4).map(event_row).collect())
        .with_gate_rows((1..=5).map(event_row).collect());
    let (job, state) = job(
        config(2),
        hot.clone(),
        FakeCold::new(true),
        Some(FakeLock::new(false)),
    )
    .await;
    seed_verified_past_retention(&state).await;

    let report = job.run_once().await.unwrap();

    assert_eq!(report.dropped_partitions, 0);
    assert_eq!(report.skipped_drops, 1);
    assert!(
        hot.dropped.lock().unwrap().is_empty(),
        "行数不一致不得 DROP"
    );
    assert_eq!(phase_of(&state, 0).await, ArchivePhase::Verified);
    assert_eq!(phase_of(&state, 1).await, ArchivePhase::Verified);
}

#[tokio::test]
async fn archive_skips_drop_when_partition_content_changed_in_place() {
    // 行数不变、id 不变，只有 payload 被原地 UPDATE：内容校验和必须拦住 DROP。
    let rows = vec![
        event_row(1),
        event_row(2),
        changed_row(3, "changed"),
        event_row(4),
    ];
    let hot = FakeHot::new(&["p2026_01"], rows);
    let (job, state) = job(
        config(2),
        hot.clone(),
        FakeCold::new(true),
        Some(FakeLock::new(false)),
    )
    .await;
    seed_verified_past_retention(&state).await;

    let report = job.run_once().await.unwrap();

    assert_eq!(report.dropped_partitions, 0);
    assert_eq!(report.skipped_drops, 1);
    assert!(hot.dropped.lock().unwrap().is_empty());
    assert_eq!(phase_of(&state, 0).await, ArchivePhase::Verified);
    assert_eq!(phase_of(&state, 1).await, ArchivePhase::Verified);
}

#[tokio::test]
async fn archive_skips_drop_when_rows_deleted_and_inserted_same_count() {
    // 删掉 id=4、插入 id=5：总行数仍为 4，但 chunk 1 的边界与校验和都不对。
    let hot = FakeHot::new(&["p2026_01"], (1..=4).map(event_row).collect()).with_gate_rows(vec![
        event_row(1),
        event_row(2),
        event_row(3),
        event_row(5),
    ]);
    let (job, state) = job(
        config(2),
        hot.clone(),
        FakeCold::new(true),
        Some(FakeLock::new(false)),
    )
    .await;
    seed_verified_past_retention(&state).await;

    let report = job.run_once().await.unwrap();

    assert_eq!(report.dropped_partitions, 0);
    assert_eq!(report.skipped_drops, 1);
    assert!(hot.dropped.lock().unwrap().is_empty());
}

#[tokio::test]
async fn archive_skips_drop_when_cold_verify_fails_before_drop() {
    let hot = FakeHot::new(&["p2026_01"], (1..=4).map(event_row).collect());
    let cold = FakeCold::new(false);
    let (job, state) = job(
        config(2),
        hot.clone(),
        cold.clone(),
        Some(FakeLock::new(false)),
    )
    .await;
    seed_verified_past_retention(&state).await;

    let report = job.run_once().await.unwrap();

    assert_eq!(report.dropped_partitions, 0);
    assert_eq!(report.skipped_drops, 1);
    assert_eq!(
        cold.verify_count(),
        1,
        "Verified 状态也必须回读冷层（首个 chunk 失败即短路）"
    );
    assert!(hot.dropped.lock().unwrap().is_empty());
}

#[tokio::test]
async fn archive_non_dry_run_requires_fenced_lock() {
    let cold = FakeCold::new(true);
    let (job, _) = job(
        config(1),
        FakeHot::new(&["p2026_01"], vec![event_row(1)]),
        cold.clone(),
        None,
    )
    .await;

    let err = job.run_once().await.unwrap_err();

    assert!(matches!(err, TieringError::State(_)), "{err}");
    assert_eq!(cold.write_count(), 0);
}

#[tokio::test]
async fn archive_aborts_when_lock_renewal_fails_mid_run() {
    let hot = FakeHot::new(
        &["p2026_01"],
        vec![event_row(1), event_row(2), event_row(3)],
    );
    let cold = FakeCold::new(true);
    let lock = FakeLock::with_fail(false, Some(2));
    let (job, state) = job(config(1), hot, cold.clone(), Some(lock)).await;

    let err = job.run_once().await.unwrap_err();

    assert!(matches!(err, TieringError::State(_)), "{err}");
    assert_eq!(cold.write_count(), 1, "续租失败后不得继续下一个 chunk");
    assert_eq!(phase_of(&state, 0).await, ArchivePhase::Verified);
    assert!(state.load("events", "p2026_01", 1).await.unwrap().is_none());
}

#[tokio::test]
async fn archive_aborts_before_drop_when_lock_renewal_fails() {
    let hot = FakeHot::new(&["p2026_01"], (1..=4).map(event_row).collect());
    // 预置 2 个 Verified chunk：循环内续租 3 次（chunk0/chunk1/空读），第 4 次在 DROP 前。
    let lock = FakeLock::with_fail(false, Some(4));
    let (job, state) = job(
        config(2),
        hot.clone(),
        FakeCold::new(true),
        Some(lock.clone()),
    )
    .await;
    seed_verified_past_retention(&state).await;

    let err = job.run_once().await.unwrap_err();

    assert!(matches!(err, TieringError::State(_)), "{err}");
    assert_eq!(lock.renew_count(), 4);
    assert!(hot.dropped.lock().unwrap().is_empty(), "续租失败不得 DROP");
    assert_eq!(phase_of(&state, 0).await, ArchivePhase::Verified);
}

#[tokio::test]
async fn archive_dry_run_writes_nothing() {
    let mut config = config(1);
    config.dry_run = true;
    let hot = FakeHot::new(&["p2026_01"], vec![event_row(1), event_row(2)]);
    let cold = FakeCold::new(true);
    let (job, state) = job(config, hot, cold.clone(), None).await;

    let report = job.run_once().await.unwrap();

    assert!(report.dry_run);
    assert!(!report.skipped);
    assert_eq!(report.chunks, 2);
    assert_eq!(report.rows, 2);
    assert_eq!(cold.write_count(), 0);
    assert_eq!(cold.verify_count(), 0);
    assert!(state.load("events", "p2026_01", 0).await.unwrap().is_none());
}

#[tokio::test]
async fn archive_rejects_invalid_partition_ident() {
    let hot = FakeHot::new(&["p2026_01; DROP"], vec![event_row(1)]);
    let cold = FakeCold::new(true);
    let (job, _) = job(
        config(1),
        hot.clone(),
        cold.clone(),
        Some(FakeLock::new(false)),
    )
    .await;

    let err = job.run_once().await.unwrap_err();

    assert!(matches!(err, TieringError::Config(_)), "{err}");
    assert!(hot.dropped.lock().unwrap().is_empty());
    assert_eq!(cold.write_count(), 0);
}

#[tokio::test]
async fn archive_rejects_invalid_table_ident() {
    let mut config = config(1);
    config.tables[0].name = "events; DROP".into();
    let (job, _) = job(
        config,
        FakeHot::new(&[], Vec::new()),
        FakeCold::new(true),
        Some(FakeLock::new(false)),
    )
    .await;

    let err = job.run_once().await.unwrap_err();

    assert!(matches!(err, TieringError::Config(_)), "{err}");
}
