// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! Saga 行为测试：顺序执行、逆序补偿、持久化续跑、并发认领、补偿重试与重名校验。
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use ecat_data::RdbmsClient;
use ecat_data_sqlx::{PoolParams, SqlxClient};
use serde_json::json;
use tokio::sync::{Mutex, Notify};

mod leases;

use crate::{
    MemorySagaStateStore, Saga, SagaContext, SagaError, SagaState, SagaStateStore, SagaStatus,
    SagaStep, SqlSagaStateStore, StepStatus,
};

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    async fn push(&self, entry: String) {
        self.0.lock().await.push(entry);
    }

    async fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().await)
    }
}

struct TestStep {
    name: &'static str,
    log: Log,
    fail_execute: bool,
    fail_compensate: Arc<AtomicBool>,
}

#[async_trait]
impl SagaStep for TestStep {
    fn name(&self) -> &str {
        self.name
    }

    async fn execute(&self, _ctx: &mut SagaContext) -> Result<(), SagaError> {
        self.log.push(format!("exec:{}", self.name)).await;
        if self.fail_execute {
            return Err(SagaError::State(format!("{} boom", self.name)));
        }
        Ok(())
    }

    async fn compensate(&self, _ctx: &mut SagaContext) -> Result<(), SagaError> {
        self.log.push(format!("comp:{}", self.name)).await;
        if self.fail_compensate.load(Ordering::SeqCst) {
            return Err(SagaError::State(format!("{} compensate boom", self.name)));
        }
        Ok(())
    }
}

fn steps(log: &Log, defs: &[(&'static str, bool, bool)]) -> Vec<Arc<dyn SagaStep>> {
    defs.iter()
        .map(|(name, fail_execute, fail_compensate)| {
            Arc::new(TestStep {
                name,
                log: log.clone(),
                fail_execute: *fail_execute,
                fail_compensate: Arc::new(AtomicBool::new(*fail_compensate)),
            }) as Arc<dyn SagaStep>
        })
        .collect()
}

fn context(saga_id: &str) -> SagaContext {
    SagaContext {
        saga_id: saga_id.to_owned(),
        idempotency_key: format!("key-{saga_id}"),
        data: json!({}),
    }
}

#[tokio::test]
async fn saga_success_runs_steps_in_order() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let saga = Saga::new(
        steps(
            &log,
            &[
                ("a", false, false),
                ("b", false, false),
                ("c", false, false),
            ],
        ),
        store.clone(),
    );
    saga.run("s1", context("s1")).await.unwrap();
    assert_eq!(log.take().await, vec!["exec:a", "exec:b", "exec:c"]);
    let state = store.load("s1").await.unwrap().unwrap();
    assert_eq!(state.status, SagaStatus::Completed);
    assert_eq!(state.current_step, 3);
    assert_eq!(state.owner, None);
    assert_eq!(
        store.step_status("s1", "a").await.unwrap(),
        StepStatus::Done
    );
}

#[tokio::test]
async fn saga_failure_compensates_in_reverse() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let saga = Saga::new(
        steps(
            &log,
            &[("a", false, false), ("b", false, false), ("c", true, false)],
        ),
        store.clone(),
    );
    let err = saga.run("s1", context("s1")).await.unwrap_err();
    assert!(err.to_string().contains("c"), "got: {err}");
    assert_eq!(
        log.take().await,
        vec!["exec:a", "exec:b", "exec:c", "comp:b", "comp:a"]
    );
    let state = store.load("s1").await.unwrap().unwrap();
    assert_eq!(state.status, SagaStatus::Compensated);
    assert_eq!(state.owner, None);
    assert_eq!(
        store.step_status("s1", "a").await.unwrap(),
        StepStatus::Compensated
    );
    assert_eq!(
        store.step_status("s1", "b").await.unwrap(),
        StepStatus::Compensated
    );
    assert_eq!(
        store.step_status("s1", "c").await.unwrap(),
        StepStatus::Failed
    );
}

#[tokio::test]
async fn saga_resume_continues_from_persisted_step() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let ctx = context("s1");
    store
        .create(&SagaState {
            saga_id: "s1".into(),
            status: SagaStatus::Running,
            current_step: 1,
            context: serde_json::to_value(&ctx).unwrap(),
            version: 0,
            owner: None,
        })
        .await
        .unwrap();
    store.set_step("s1", "a", StepStatus::Done).await.unwrap();

    let saga = Saga::new(
        steps(
            &log,
            &[
                ("a", false, false),
                ("b", false, false),
                ("c", false, false),
            ],
        ),
        store.clone(),
    );
    saga.resume("s1").await.unwrap();
    assert_eq!(log.take().await, vec!["exec:b", "exec:c"]);
    assert_eq!(
        store.load("s1").await.unwrap().unwrap().status,
        SagaStatus::Completed
    );
}

#[tokio::test]
async fn compensation_failure_keeps_compensating_for_resume() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let saga = Saga::new(
        steps(
            &log,
            &[("a", false, true), ("b", false, false), ("c", true, false)],
        ),
        store.clone(),
    );
    let err = saga.run("s1", context("s1")).await.unwrap_err();
    match err {
        SagaError::CompensationFailed { step, .. } => assert_eq!(step, "a"),
        other => panic!("expected CompensationFailed, got {other}"),
    }
    assert_eq!(
        log.take().await,
        vec!["exec:a", "exec:b", "exec:c", "comp:b", "comp:a"]
    );
    let state = store.load("s1").await.unwrap().unwrap();
    assert_eq!(state.status, SagaStatus::Compensating);
    assert_eq!(state.owner, None, "failed compensation must release owner");
    assert_eq!(
        store.step_status("s1", "a").await.unwrap(),
        StepStatus::Done,
        "failed compensation step must remain retryable"
    );
}

#[tokio::test]
async fn compensation_failure_can_be_retried_via_resume() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let comp_flag = Arc::new(AtomicBool::new(true));
    let a = Arc::new(TestStep {
        name: "a",
        log: log.clone(),
        fail_execute: false,
        fail_compensate: comp_flag.clone(),
    });
    let b = Arc::new(TestStep {
        name: "b",
        log: log.clone(),
        fail_execute: false,
        fail_compensate: Arc::new(AtomicBool::new(false)),
    });
    let c = Arc::new(TestStep {
        name: "c",
        log: log.clone(),
        fail_execute: true,
        fail_compensate: Arc::new(AtomicBool::new(false)),
    });
    let saga = Saga::new(vec![a, b, c], store.clone());
    let err = saga.run("s1", context("s1")).await.unwrap_err();
    assert!(matches!(err, SagaError::CompensationFailed { step, .. } if step == "a"));
    assert_eq!(
        log.take().await,
        vec!["exec:a", "exec:b", "exec:c", "comp:b", "comp:a"]
    );

    comp_flag.store(false, Ordering::SeqCst);
    saga.resume("s1").await.unwrap();
    assert_eq!(log.take().await, vec!["comp:a"]);
    let state = store.load("s1").await.unwrap().unwrap();
    assert_eq!(state.status, SagaStatus::Compensated);
    assert_eq!(state.owner, None);
    assert_eq!(
        store.step_status("s1", "a").await.unwrap(),
        StepStatus::Compensated
    );
    assert_eq!(
        store.step_status("s1", "b").await.unwrap(),
        StepStatus::Compensated
    );
}

#[tokio::test]
async fn duplicate_run_is_idempotent() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let saga = Saga::new(
        steps(&log, &[("a", false, false), ("b", false, false)]),
        store.clone(),
    );
    saga.run("s1", context("s1")).await.unwrap();
    saga.run("s1", context("s1")).await.unwrap();
    assert_eq!(log.take().await, vec!["exec:a", "exec:b"]);
    assert_eq!(
        store.load("s1").await.unwrap().unwrap().status,
        SagaStatus::Completed
    );
}

struct BlockingStep {
    started: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl SagaStep for BlockingStep {
    fn name(&self) -> &str {
        "slow"
    }

    async fn execute(&self, _ctx: &mut SagaContext) -> Result<(), SagaError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(())
    }

    async fn compensate(&self, _ctx: &mut SagaContext) -> Result<(), SagaError> {
        Ok(())
    }
}

#[tokio::test]
async fn concurrent_run_is_rejected_while_owner_active() {
    let store = Arc::new(MemorySagaStateStore::new());
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let step = Arc::new(BlockingStep {
        started: started.clone(),
        release: release.clone(),
    });
    let saga = Arc::new(Saga::new(vec![step], store.clone()));

    let first = {
        let saga = saga.clone();
        tokio::spawn(async move { saga.run("s1", context("s1")).await })
    };
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("first run never entered step");

    let second = saga.run("s1", context("s1")).await.unwrap_err();
    match second {
        SagaError::Conflict { saga_id, .. } => assert_eq!(saga_id, "s1"),
        other => panic!("expected Conflict, got {other}"),
    }

    release.notify_one();
    first.await.unwrap().unwrap();
    assert_eq!(
        store.load("s1").await.unwrap().unwrap().status,
        SagaStatus::Completed
    );
}

#[tokio::test]
async fn duplicate_step_names_are_rejected() {
    let log = Log::default();
    let store = Arc::new(MemorySagaStateStore::new());
    let saga = Saga::new(
        steps(&log, &[("dup", false, false), ("dup", false, false)]),
        store.clone(),
    );
    let err = saga.run("s1", context("s1")).await.unwrap_err();
    match err {
        SagaError::DuplicateStep { name } => assert_eq!(name, "dup"),
        other => panic!("expected DuplicateStep, got {other}"),
    }
    assert!(log.take().await.is_empty(), "no step may run");
    assert!(store.load("s1").await.unwrap().is_none());
}

async fn memory_sql_store() -> SqlSagaStateStore {
    let params = PoolParams {
        max_connections: 1,
        ..PoolParams::default()
    };
    let db: Arc<dyn RdbmsClient> = Arc::new(
        SqlxClient::connect_with_params("sqlite::memory:", &params)
            .await
            .unwrap(),
    );
    let store = SqlSagaStateStore::new(db);
    store.ensure_schema().await.unwrap();
    store
}

#[tokio::test]
async fn saga_sql_store_roundtrip() {
    let store = Arc::new(memory_sql_store().await);
    let log = Log::default();
    let saga = Saga::new(
        steps(&log, &[("a", false, false), ("b", false, false)]),
        store.clone(),
    );
    saga.run("s1", context("s1")).await.unwrap();
    assert_eq!(log.take().await, vec!["exec:a", "exec:b"]);

    let state = store.load("s1").await.unwrap().unwrap();
    assert_eq!(state.status, SagaStatus::Completed);
    assert_eq!(state.current_step, 2);
    assert_eq!(state.version, 3, "two step saves + completion save");
    assert_eq!(
        store.step_status("s1", "a").await.unwrap(),
        StepStatus::Done
    );
    assert_eq!(
        store.step_status("s1", "b").await.unwrap(),
        StepStatus::Done
    );
}

#[tokio::test]
async fn sql_store_cas_and_claim_reject_stale_writers() {
    let store = memory_sql_store().await;
    let mut state = SagaState {
        saga_id: "s1".into(),
        status: SagaStatus::Running,
        current_step: 0,
        context: json!({}),
        version: 0,
        owner: None,
    };
    assert!(store.create(&state).await.unwrap());
    assert!(!store.create(&state).await.unwrap(), "duplicate create");
    assert!(
        !store.save_if_version(&state, 99).await.unwrap(),
        "stale version save must fail"
    );
    assert!(store.save_if_version(&state, 0).await.unwrap());
    state.version = 1;

    // 认领成功后，另一个 owner 无法在租约内再次认领。
    assert!(
        store
            .claim("s1", "owner-a", 1, Duration::from_secs(60))
            .await
            .unwrap()
    );
    let loaded = store.load("s1").await.unwrap().unwrap();
    assert_eq!(loaded.version, 2);
    assert_eq!(loaded.owner.as_deref(), Some("owner-a"));
    assert!(
        !store
            .claim("s1", "owner-b", 2, Duration::from_secs(60))
            .await
            .unwrap(),
        "active owner must block takeover"
    );

    // 租约为 0 时视为已过期，可以接管并推进版本。
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(
        store
            .claim("s1", "owner-b", 2, Duration::ZERO)
            .await
            .unwrap()
    );
    let loaded = store.load("s1").await.unwrap().unwrap();
    assert_eq!(loaded.version, 3);
    assert_eq!(loaded.owner.as_deref(), Some("owner-b"));
}
