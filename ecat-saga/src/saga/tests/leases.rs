// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 租约心跳与续租语义测试：长步骤不被接管、续租不推进版本、失去所有权不覆盖状态。
use super::*;

#[tokio::test]
async fn heartbeat_keeps_lease_during_long_step() {
    let store = Arc::new(MemorySagaStateStore::new());
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let step = Arc::new(BlockingStep {
        started: started.clone(),
        release: release.clone(),
    });
    let lease = Duration::from_millis(80);
    let saga = Arc::new(Saga::new(vec![step], store.clone()).with_lease_timeout(lease));

    let run = {
        let saga = saga.clone();
        tokio::spawn(async move { saga.run("s1", context("s1")).await })
    };
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("run never entered step");
    // 步骤阻塞时间远超 lease_timeout：心跳必须持续续租。
    tokio::time::sleep(lease * 3).await;
    let err = tokio::time::timeout(Duration::from_secs(2), saga.resume("s1"))
        .await
        .expect("resume blocked: lease was stolen while step ran")
        .unwrap_err();
    assert!(
        matches!(err, SagaError::Conflict { .. }),
        "expected Conflict, got {err}"
    );

    release.notify_one();
    run.await.unwrap().unwrap();
    assert_eq!(
        store.load("s1").await.unwrap().unwrap().status,
        SagaStatus::Completed
    );
}

#[tokio::test]
async fn lost_ownership_does_not_overwrite_state() {
    let store = Arc::new(MemorySagaStateStore::new());
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let step = Arc::new(BlockingStep {
        started: started.clone(),
        release: release.clone(),
    });
    let saga = Arc::new(
        Saga::new(vec![step], store.clone()).with_lease_timeout(Duration::from_millis(60)),
    );

    let run = {
        let saga = saga.clone();
        tokio::spawn(async move { saga.run("s1", context("s1")).await })
    };
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("run never entered step");

    let current = store.load("s1").await.unwrap().unwrap();
    assert!(current.owner.is_some());
    // 租约 0 强制接管，模拟所有权丢失（并触发心跳续租返回 false 后停止）。
    assert!(
        store
            .claim("s1", "thief", current.version, Duration::ZERO)
            .await
            .unwrap()
    );

    release.notify_one();
    let err = run.await.unwrap().unwrap_err();
    assert!(
        matches!(err, SagaError::ConcurrentModification { .. }),
        "expected ConcurrentModification, got {err}"
    );
    let state = store.load("s1").await.unwrap().unwrap();
    assert_eq!(state.owner.as_deref(), Some("thief"));
    assert_eq!(
        state.status,
        SagaStatus::Running,
        "stale owner must not complete saga"
    );
}

async fn assert_renew_claim_preserves_version(store: Arc<dyn SagaStateStore>) {
    let state = SagaState {
        saga_id: "s1".into(),
        status: SagaStatus::Running,
        current_step: 0,
        context: json!({}),
        version: 0,
        owner: None,
    };
    assert!(store.create(&state).await.unwrap());
    assert!(
        store
            .claim("s1", "owner-a", 0, Duration::from_secs(60))
            .await
            .unwrap()
    );
    assert_eq!(store.load("s1").await.unwrap().unwrap().version, 1);

    assert!(store.renew_claim("s1", "owner-a").await.unwrap());
    let renewed = store.load("s1").await.unwrap().unwrap();
    assert_eq!(renewed.version, 1, "renewal must not bump version");
    assert_eq!(renewed.owner.as_deref(), Some("owner-a"));
    assert!(!store.renew_claim("s1", "intruder").await.unwrap());
    assert!(!store.renew_claim("missing", "owner-a").await.unwrap());
    assert_eq!(store.load("s1").await.unwrap().unwrap().version, 1);
}

#[tokio::test]
async fn memory_renew_claim_preserves_version() {
    assert_renew_claim_preserves_version(Arc::new(MemorySagaStateStore::new())).await;
}

#[tokio::test]
async fn sql_renew_claim_preserves_version() {
    assert_renew_claim_preserves_version(Arc::new(memory_sql_store().await)).await;
}

async fn assert_renew_claim_extends_lease(store: Arc<dyn SagaStateStore>) {
    let state = SagaState {
        saga_id: "s1".into(),
        status: SagaStatus::Running,
        current_step: 0,
        context: json!({}),
        version: 0,
        owner: None,
    };
    store.create(&state).await.unwrap();
    let lease = Duration::from_millis(100);
    store.claim("s1", "owner-a", 0, lease).await.unwrap();
    tokio::time::sleep(Duration::from_millis(65)).await;
    assert!(store.renew_claim("s1", "owner-a").await.unwrap());
    tokio::time::sleep(Duration::from_millis(65)).await;
    // 距 claim 已 130ms > 100ms，但续租后仅 65ms：租约仍有效。
    assert!(
        !store.claim("s1", "owner-b", 1, lease).await.unwrap(),
        "renewed lease must block takeover"
    );
    // 过期后非 owner 续租返回 false 且不刷新租约。
    tokio::time::sleep(Duration::from_millis(65)).await;
    assert!(!store.renew_claim("s1", "owner-b").await.unwrap());
    assert!(
        store.claim("s1", "owner-b", 1, lease).await.unwrap(),
        "expired lease must be stealable"
    );
}

#[tokio::test]
async fn memory_renew_claim_extends_lease() {
    assert_renew_claim_extends_lease(Arc::new(MemorySagaStateStore::new())).await;
}

#[tokio::test]
async fn sql_renew_claim_extends_lease() {
    assert_renew_claim_extends_lease(Arc::new(memory_sql_store().await)).await;
}
