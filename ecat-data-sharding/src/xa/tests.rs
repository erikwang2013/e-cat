// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! XA 分片事务测试：fake 参与者 + SQLite 协调日志；验证分支集合、SQL 改写、
//! 提交/回滚与各类前置校验错误。不连真 MySQL/PG。
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ecat_data::{Dialect, RdbmsClient, RdbmsError, Row, SqlExecutor, Transaction};
use ecat_data_2pc::{TwoPhaseCoordinator, XaError, XaParticipant};
use ecat_data_sqlx::{PoolParams, SqlxClient};
use serde_json::{Value, json};

use super::{ShardXaError, ShardXaTx};
use crate::{ShardAlgorithm, ShardCatalog, ShardEndpoint, ShardError, ShardRouter, ShardTable};

struct DummyClient;

#[async_trait]
impl SqlExecutor for DummyClient {
    async fn execute(&self, _sql: &str) -> Result<u64, RdbmsError> {
        Err(RdbmsError::Database(
            "router client unused by XA tests".into(),
        ))
    }
    async fn query(&self, _sql: &str) -> Result<Vec<Row>, RdbmsError> {
        Err(RdbmsError::Database(
            "router client unused by XA tests".into(),
        ))
    }
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }
}

#[async_trait]
impl RdbmsClient for DummyClient {
    async fn transaction(&self) -> Result<Transaction, RdbmsError> {
        Err(RdbmsError::Database(
            "router client unused by XA tests".into(),
        ))
    }
}

const SHARDS: [&str; 3] = ["s0", "s1", "s2"];

/// 三片区间分片：key < 100 → s0，100..200 → s1，>= 200 → s2。
fn router(physical: [Option<&str>; SHARDS.len()]) -> ShardRouter {
    let shards = SHARDS
        .iter()
        .zip(physical)
        .map(|(name, physical)| ShardEndpoint {
            name: (*name).to_owned(),
            url: None,
            physical_table: physical.map(str::to_owned),
        })
        .collect();
    let catalog = ShardCatalog {
        tables: vec![ShardTable {
            name: "orders".into(),
            key: "id".into(),
            pk: "id".into(),
            algorithm: ShardAlgorithm::Range {
                boundaries: vec![100, 200],
            },
            shards,
        }],
    };
    let clients: HashMap<String, Arc<dyn RdbmsClient>> = SHARDS
        .iter()
        .map(|name| {
            (
                (*name).to_owned(),
                Arc::new(DummyClient) as Arc<dyn RdbmsClient>,
            )
        })
        .collect();
    ShardRouter::new(catalog, clients).unwrap()
}

#[derive(Default)]
struct XaLog {
    started: Vec<String>,
    ended: Vec<String>,
    prepared: Vec<String>,
    committed: Vec<String>,
    rolled_back: Vec<String>,
    /// `(xid, sql, params)`
    executions: Vec<(String, String, Vec<Value>)>,
    in_doubt: Vec<String>,
}

struct FakeXa {
    log: Mutex<XaLog>,
}

#[async_trait]
impl XaParticipant for FakeXa {
    async fn xa_start(&self, xid: &str) -> Result<(), XaError> {
        self.log.lock().unwrap().started.push(xid.to_owned());
        Ok(())
    }
    async fn xa_end(&self, xid: &str) -> Result<(), XaError> {
        self.log.lock().unwrap().ended.push(xid.to_owned());
        Ok(())
    }
    async fn xa_prepare(&self, xid: &str) -> Result<(), XaError> {
        let mut log = self.log.lock().unwrap();
        log.prepared.push(xid.to_owned());
        log.in_doubt.push(xid.to_owned());
        Ok(())
    }
    async fn xa_commit(&self, xid: &str) -> Result<(), XaError> {
        let mut log = self.log.lock().unwrap();
        log.committed.push(xid.to_owned());
        log.in_doubt.retain(|known| known != xid);
        Ok(())
    }
    async fn xa_rollback(&self, xid: &str) -> Result<(), XaError> {
        let mut log = self.log.lock().unwrap();
        log.rolled_back.push(xid.to_owned());
        log.in_doubt.retain(|known| known != xid);
        Ok(())
    }
    async fn xa_recover(&self) -> Result<Vec<String>, XaError> {
        Ok(self.log.lock().unwrap().in_doubt.clone())
    }
    async fn execute(&self, xid: &str, sql: &str, params: &[Value]) -> Result<u64, XaError> {
        self.log
            .lock()
            .unwrap()
            .executions
            .push((xid.to_owned(), sql.to_owned(), params.to_vec()));
        Ok(1)
    }
}

fn fake() -> (Arc<dyn XaParticipant>, Arc<FakeXa>) {
    let fake = Arc::new(FakeXa {
        log: Mutex::new(XaLog::default()),
    });
    (fake.clone(), fake)
}

fn registry(entries: &[(&str, Arc<dyn XaParticipant>)]) -> HashMap<String, Arc<dyn XaParticipant>> {
    entries
        .iter()
        .map(|(name, participant)| ((*name).to_owned(), Arc::clone(participant)))
        .collect()
}

async fn coordinator(registered: HashMap<String, Arc<dyn XaParticipant>>) -> TwoPhaseCoordinator {
    let params = PoolParams {
        max_connections: 1,
        ..PoolParams::default()
    };
    let db: Arc<dyn RdbmsClient> = Arc::new(
        SqlxClient::connect_with_params("sqlite::memory:", &params)
            .await
            .unwrap(),
    );
    TwoPhaseCoordinator::new(db, registered)
}

#[tokio::test]
async fn begin_xa_opens_one_branch_per_target_shard_rewrites_and_commits() {
    let (p0, log0) = fake();
    let (p1, log1) = fake();
    let (p2, log2) = fake();
    let participants = registry(&[("s0", p0), ("s1", p1), ("s2", p2)]);
    let coordinator = coordinator(participants.clone()).await;
    let router = router([Some("orders_0"), Some("shop.orders_1"), None]);

    // key 1/2 同落 s0，只开一个分支；150 落 s1；s2 不在 key 集合内。
    let tx: ShardXaTx = router
        .begin_xa(
            &coordinator,
            &participants,
            "orders",
            &[json!(1), json!(2), json!(150)],
        )
        .await
        .unwrap();
    let xid = tx.id().to_owned();
    assert_eq!(log0.log.lock().unwrap().started, vec![xid.clone()]);
    assert_eq!(log1.log.lock().unwrap().started, vec![xid.clone()]);
    assert!(log2.log.lock().unwrap().started.is_empty());

    tx.execute_for_key(
        "orders",
        &json!(1),
        "INSERT INTO orders (id) VALUES (?)",
        &[json!(1)],
    )
    .await
    .unwrap();
    tx.execute_for_key("orders", &json!(150), "UPDATE orders SET x = 1", &[])
        .await
        .unwrap();

    {
        let log = log0.log.lock().unwrap();
        assert_eq!(log.executions.len(), 1);
        assert_eq!(log.executions[0].0, xid);
        assert_eq!(log.executions[0].1, "INSERT INTO orders_0 (id) VALUES (?)");
        assert_eq!(log.executions[0].2, vec![json!(1)]);
    }
    {
        let log = log1.log.lock().unwrap();
        assert_eq!(log.executions.len(), 1);
        assert_eq!(log.executions[0].1, "UPDATE shop.orders_1 SET x = 1");
    }
    assert!(log2.log.lock().unwrap().executions.is_empty());

    // key 命中未开分支的 s2：执行前拒绝。
    let err = tx
        .execute_for_key("orders", &json!(300), "SELECT 1", &[])
        .await
        .unwrap_err();
    assert!(matches!(err, ShardXaError::Shard(ShardError::Config(_))));
    assert!(log2.log.lock().unwrap().executions.is_empty());

    tx.commit().await.unwrap();
    assert_eq!(log0.log.lock().unwrap().committed, vec![xid.clone()]);
    assert_eq!(log1.log.lock().unwrap().committed, vec![xid.clone()]);
    assert_eq!(log0.log.lock().unwrap().prepared, vec![xid.clone()]);
    assert_eq!(log1.log.lock().unwrap().prepared, vec![xid.clone()]);
    assert!(log2.log.lock().unwrap().prepared.is_empty());
    assert!(log2.log.lock().unwrap().committed.is_empty());
}

#[tokio::test]
async fn rollback_ends_and_rolls_back_branches() {
    let (p0, log0) = fake();
    let participants = registry(&[("s0", p0)]);
    let coordinator = coordinator(participants.clone()).await;
    let router = router([Some("orders_0"), None, None]);

    let tx = router
        .begin_xa(&coordinator, &participants, "orders", &[json!(1)])
        .await
        .unwrap();
    let xid = tx.id().to_owned();
    tx.execute_for_key(
        "orders",
        &json!(1),
        "DELETE FROM orders WHERE id = ?",
        &[json!(1)],
    )
    .await
    .unwrap();
    tx.rollback().await.unwrap();

    let log = log0.log.lock().unwrap();
    assert_eq!(log.rolled_back, vec![xid.clone()]);
    assert_eq!(log.ended, vec![xid]);
    assert!(log.committed.is_empty());
    assert!(log.prepared.is_empty());
}

#[tokio::test]
async fn invalid_begin_inputs_are_rejected_before_any_start() {
    let (p0, log0) = fake();
    let participants = registry(&[("s0", p0)]);
    let coordinator = coordinator(participants.clone()).await;
    let router = router([Some("orders_0"), None, None]);

    let empty = router
        .begin_xa(&coordinator, &participants, "orders", &[])
        .await
        .unwrap_err();
    assert!(matches!(empty, ShardXaError::Shard(ShardError::Config(_))));

    let null = router
        .begin_xa(&coordinator, &participants, "orders", &[Value::Null])
        .await
        .unwrap_err();
    assert!(matches!(null, ShardXaError::Shard(ShardError::MissingKey)));

    let unknown = router
        .begin_xa(&coordinator, &participants, "missing", &[json!(1)])
        .await
        .unwrap_err();
    assert!(matches!(
        unknown,
        ShardXaError::Shard(ShardError::UnknownTable(ref name)) if name == "missing"
    ));

    // 150 落 s1，但 participants 里没有 s1。
    let missing = router
        .begin_xa(
            &coordinator,
            &participants,
            "orders",
            &[json!(1), json!(150)],
        )
        .await
        .unwrap_err();
    assert!(matches!(
        missing,
        ShardXaError::Shard(ShardError::Config(ref message)) if message.contains("s1")
    ));
    assert!(
        log0.log.lock().unwrap().started.is_empty(),
        "no participant may be STARTed before validation succeeds"
    );
}

#[tokio::test]
async fn unregistered_participant_is_rejected_by_coordinator() {
    let (p0, log0) = fake();
    let participants = registry(&[("s0", p0)]);
    let coordinator = coordinator(HashMap::new()).await;
    let router = router([None, None, None]);

    let err = router
        .begin_xa(&coordinator, &participants, "orders", &[json!(1)])
        .await
        .unwrap_err();
    assert!(matches!(err, ShardXaError::Xa(XaError::State(_))));
    assert!(log0.log.lock().unwrap().started.is_empty());
}

#[tokio::test]
async fn execute_for_key_rejects_bad_table_or_key_and_malformed_sql() {
    let (p0, log0) = fake();
    let participants = registry(&[("s0", p0)]);
    let coordinator = coordinator(participants.clone()).await;
    let router = router([Some("orders_0"), None, None]);
    let tx = router
        .begin_xa(&coordinator, &participants, "orders", &[json!(1)])
        .await
        .unwrap();

    let wrong_table = tx
        .execute_for_key("other", &json!(1), "SELECT 1", &[])
        .await
        .unwrap_err();
    assert!(matches!(
        wrong_table,
        ShardXaError::Shard(ShardError::Config(_))
    ));

    let null_key = tx
        .execute_for_key("orders", &Value::Null, "SELECT 1", &[])
        .await
        .unwrap_err();
    assert!(matches!(
        null_key,
        ShardXaError::Shard(ShardError::MissingKey)
    ));

    // 物理表改写遇到未闭合引号：fail closed，不触达参与者。
    let malformed = tx
        .execute_for_key("orders", &json!(1), "SELECT 'oops FROM orders", &[])
        .await
        .unwrap_err();
    assert!(matches!(
        malformed,
        ShardXaError::Shard(ShardError::Config(_))
    ));
    assert!(log0.log.lock().unwrap().executions.is_empty());

    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn no_physical_override_passes_sql_through_unparsed() {
    let (p0, log0) = fake();
    let participants = registry(&[("s0", p0)]);
    let coordinator = coordinator(participants.clone()).await;
    let router = router([None, None, None]);
    let tx = router
        .begin_xa(&coordinator, &participants, "orders", &[json!(1)])
        .await
        .unwrap();

    let sql = "SELECT 'unterminated FROM orders";
    tx.execute_for_key("orders", &json!(1), sql, &[])
        .await
        .unwrap();
    assert_eq!(log0.log.lock().unwrap().executions[0].1, sql);
    tx.rollback().await.unwrap();
}
