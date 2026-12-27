// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 陈旧行清理、越界校验、fence 覆盖与 cutover catalog 校验测试。
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use ecat_data::RdbmsClient;
use serde_json::json;

use super::super::{Phase, move_id};
use super::*;
use crate::ShardRouter;

#[tokio::test]
async fn conditional_phase_transition_rejects_stale_expected_phase() {
    let f = fixture().await;
    f.migrator.backfill().await.unwrap();
    let mv = f.migrator.plan.moves.first().unwrap();
    let id = move_id(mv);

    let err = f
        .migrator
        .transition_job(&id, Phase::Verified, Phase::Done)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("changed phase concurrently"),
        "got: {err}"
    );
    assert_eq!(
        f.migrator.load_job(&id).await.unwrap().unwrap().phase,
        Phase::Backfilling
    );

    f.migrator
        .transition_job(&id, Phase::Backfilling, Phase::Verified)
        .await
        .unwrap();
    assert_eq!(
        f.migrator.load_job(&id).await.unwrap().unwrap().phase,
        Phase::Verified
    );
}

#[tokio::test]
async fn range_split_cutover_removes_stale_source_rows() {
    let old = range_catalog(&[100], &["s0", "s1"]);
    let new = range_catalog(&[100, 200], &["s0", "s1", "s2"]);
    let s0 = db().await;
    let s1 = db().await;
    let s2 = db().await;
    for shard in [&s0, &s1, &s2] {
        schema(shard).await;
    }
    insert_row(&s0, 50, 500).await;
    insert_row(&s1, 150, 1500).await;
    insert_row(&s1, 250, 2500).await;
    insert_row(&s1, 350, 3500).await;
    let state = db().await;
    let mut clients: HashMap<String, Arc<dyn RdbmsClient>> = HashMap::new();
    clients.insert("s0".into(), s0.clone());
    clients.insert("s1".into(), s1.clone());
    clients.insert("s2".into(), s2.clone());
    let plan = ShardPlan::diff(&old, &new).unwrap();
    let migrator = ShardMigrator::new(plan, clients.clone(), state, old.clone(), new.clone())
        .unwrap()
        .with_chunk_size(1);
    let router = ShardRouter::new(old, clients).unwrap();

    migrator.backfill().await.unwrap();
    migrator.verify().await.unwrap();
    migrator.cutover(&router, new).await.unwrap();

    assert_eq!(rows(&s0).await, vec![(50, 500)]);
    assert_eq!(
        rows(&s1).await,
        vec![(150, 1500)],
        "rows moved to s2 must be removed from reused source shard s1"
    );
    assert_eq!(rows(&s2).await, vec![(250, 2500), (350, 3500)]);
}

#[tokio::test]
async fn verify_rejects_out_of_scope_target_rows() {
    let f = fixture().await;
    // 新拓扑 [0] 下 id=-5 应路由到 s0，却出现在目标分片 s1。
    insert_row(&f.target, -5, 10).await;
    f.migrator.backfill().await.unwrap();

    let err = f.migrator.verify().await.unwrap_err();
    assert!(err.to_string().contains("out-of-scope"), "got: {err}");
}

#[tokio::test]
async fn cutover_rejects_foreign_catalog() {
    let f = fixture().await;
    f.migrator.backfill().await.unwrap();
    f.migrator.verify().await.unwrap();

    let foreign = range_catalog(&[50], &["s0", "s1"]);
    let err = f.migrator.cutover(&f.router, foreign).await.unwrap_err();
    assert!(err.to_string().contains("does not match"), "got: {err}");
    assert_eq!(boundaries(&f.router.catalog()), vec![100]);

    f.migrator.cutover(&f.router, f.new.clone()).await.unwrap();
    assert_eq!(boundaries(&f.router.catalog()), vec![0]);
}

#[tokio::test]
async fn verify_cutover_rollback_acquire_fence_and_refuse_when_held() {
    let Fixture {
        migrator,
        router,
        new,
        ..
    } = fixture().await;
    let fence = FakeFence::new();
    let migrator = migrator.with_fence(fence.clone(), "migration:orders", Duration::from_secs(60));
    migrator.backfill().await.unwrap();
    assert!(!fence.held().await);
    assert_eq!(fence.releases().await, 1);

    let guard = fence
        .acquire_fenced("migration:orders", Duration::from_secs(60))
        .await
        .unwrap()
        .expect("external holder");
    let err = migrator.verify().await.unwrap_err();
    assert!(
        err.to_string()
            .contains("another migration holds the fence"),
        "got: {err}"
    );
    fence
        .release("migration:orders", &guard.token)
        .await
        .unwrap();
    migrator.verify().await.unwrap();
    assert!(!fence.held().await);
    assert_eq!(fence.releases().await, 3);

    let guard = fence
        .acquire_fenced("migration:orders", Duration::from_secs(60))
        .await
        .unwrap()
        .expect("external holder");
    let err = migrator.cutover(&router, new.clone()).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("another migration holds the fence"),
        "got: {err}"
    );
    assert_eq!(boundaries(&router.catalog()), vec![100]);
    fence
        .release("migration:orders", &guard.token)
        .await
        .unwrap();
    migrator.cutover(&router, new.clone()).await.unwrap();
    assert!(!fence.held().await);
    assert_eq!(boundaries(&router.catalog()), vec![0]);
    assert_eq!(fence.releases().await, 5);

    let guard = fence
        .acquire_fenced("migration:orders", Duration::from_secs(60))
        .await
        .unwrap()
        .expect("external holder");
    let err = migrator.rollback(&router).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("another migration holds the fence"),
        "got: {err}"
    );
    assert_eq!(boundaries(&router.catalog()), vec![0]);
    fence
        .release("migration:orders", &guard.token)
        .await
        .unwrap();
    migrator.rollback(&router).await.unwrap();
    assert!(!fence.held().await);
    assert_eq!(boundaries(&router.catalog()), vec![100]);
    assert_eq!(fence.releases().await, 7);
}

#[tokio::test]
async fn cutover_rejects_when_fence_token_is_no_longer_held() {
    let Fixture {
        migrator,
        router,
        new,
        ..
    } = fixture().await;
    let fence = FakeFence::new();
    let migrator = migrator.with_fence(fence.clone(), "migration:orders", Duration::from_secs(60));
    migrator.backfill().await.unwrap();
    migrator.verify().await.unwrap();

    fence.reject_renews();
    let err = migrator.cutover(&router, new.clone()).await.unwrap_err();
    assert!(err.to_string().contains("migration lock"), "got: {err}");
    assert_eq!(
        boundaries(&router.catalog()),
        vec![100],
        "router must not reload when ownership check fails"
    );

    fence
        .reject_renew
        .store(false, std::sync::atomic::Ordering::SeqCst);
    migrator.cutover(&router, new).await.unwrap();
    assert_eq!(boundaries(&router.catalog()), vec![0]);
}

#[tokio::test]
async fn hash_remap_cutover_leaves_no_stale_rows() {
    let old = hash_catalog(&["s0", "s1"]);
    let new = hash_catalog(&["s0", "s2"]);
    let s0 = db().await;
    let s1 = db().await;
    let s2 = db().await;
    for shard in [&s0, &s1, &s2] {
        schema(shard).await;
    }
    for id in 1..=30 {
        let index = old.shard_for("orders", &json!(id)).unwrap();
        let shard = if index == 0 { &s0 } else { &s1 };
        insert_row(shard, id, id * 10).await;
    }
    let state = db().await;
    let mut clients: HashMap<String, Arc<dyn RdbmsClient>> = HashMap::new();
    clients.insert("s0".into(), s0.clone());
    clients.insert("s1".into(), s1.clone());
    clients.insert("s2".into(), s2.clone());
    let plan = ShardPlan::diff(&old, &new).unwrap();
    let migrator = ShardMigrator::new(plan, clients.clone(), state, old.clone(), new.clone())
        .unwrap()
        .with_chunk_size(4);
    let router = ShardRouter::new(old, clients).unwrap();

    migrator.backfill().await.unwrap();
    migrator.verify().await.unwrap();
    migrator.cutover(&router, new.clone()).await.unwrap();

    for (name, shard) in [("s0", &s0), ("s2", &s2)] {
        for (id, _) in rows(shard).await {
            let index = new.shard_for("orders", &json!(id)).unwrap();
            assert_eq!(
                new.tables[0].shards[index].name, name,
                "row {id} is stale in shard {name}"
            );
        }
    }
    let total = rows(&s0).await.len() + rows(&s2).await.len();
    assert_eq!(total, 30, "no row lost or duplicated after cleanup");
}

#[tokio::test]
async fn verify_rejects_out_of_scope_rows_in_reused_source_shard() {
    let old = range_catalog(&[100], &["s0", "s1"]);
    let new = range_catalog(&[100, 200], &["s0", "s1", "s2"]);
    let s0 = db().await;
    let s1 = db().await;
    let s2 = db().await;
    for shard in [&s0, &s1, &s2] {
        schema(shard).await;
    }
    insert_row(&s0, 50, 500).await;
    insert_row(&s1, 150, 1500).await;
    // s1 被复用但不在任何 move 的目标组；id=50 在新拓扑下应路由到 s0，
    // 也不在 s1->s2 的搬移区间内，属于越界行。
    insert_row(&s1, 50, 500).await;
    let state = db().await;
    let mut clients: HashMap<String, Arc<dyn RdbmsClient>> = HashMap::new();
    clients.insert("s0".into(), s0.clone());
    clients.insert("s1".into(), s1.clone());
    clients.insert("s2".into(), s2.clone());
    let plan = ShardPlan::diff(&old, &new).unwrap();
    let migrator = ShardMigrator::new(plan, clients, state, old, new).unwrap();

    migrator.backfill().await.unwrap();
    let err = migrator.verify().await.unwrap_err();
    assert!(err.to_string().contains("out-of-scope"), "got: {err}");
}

#[tokio::test]
async fn rollback_restores_rows_cleaned_from_reused_source() {
    let f = fixture().await;
    let before = rows(&f.source).await;
    f.migrator.backfill().await.unwrap();
    f.migrator.verify().await.unwrap();
    f.migrator.cutover(&f.router, f.new.clone()).await.unwrap();
    assert_eq!(
        row_count(&f.source).await,
        0,
        "cutover cleanup must remove moved-out rows from reused source"
    );

    f.migrator.rollback(&f.router).await.unwrap();
    assert_eq!(rows(&f.source).await, before);
    assert_eq!(boundaries(&f.router.catalog()), vec![100]);
}
