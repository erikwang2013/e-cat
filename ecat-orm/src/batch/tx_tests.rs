// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//!
//! 批量写的事务边界：中途失败必须回滚，不得留下半批数据。

use super::*;
use crate::crud::fixtures::*;
use async_trait::async_trait;
use ecat_data::{Dialect, Row, TransactionInner};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// 假 executor：事务内第 `fail_on` 条 `execute_with` 失败，记录事务边界事件。
struct FailTx {
    events: Arc<Mutex<Vec<&'static str>>>,
    executed: Arc<AtomicUsize>,
    fail_on: usize,
}

struct FailTxInner {
    events: Arc<Mutex<Vec<&'static str>>>,
    executed: Arc<AtomicUsize>,
    fail_on: usize,
}

impl FailTxInner {
    fn on_write(&self) -> Result<u64, RdbmsError> {
        let n = self.executed.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.fail_on {
            return Err(RdbmsError::Database("boom".into()));
        }
        Ok(1)
    }
}

#[async_trait]
impl TransactionInner for FailTxInner {
    async fn execute(&mut self, _sql: &str) -> Result<u64, RdbmsError> {
        self.on_write()
    }
    async fn query(&mut self, _sql: &str) -> Result<Vec<Row>, RdbmsError> {
        Ok(vec![])
    }
    async fn execute_with(
        &mut self,
        _sql: &str,
        _p: &[serde_json::Value],
    ) -> Result<u64, RdbmsError> {
        self.on_write()
    }
    async fn query_with(
        &mut self,
        _sql: &str,
        _p: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        Ok(vec![])
    }
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }
    async fn commit(&mut self) -> Result<(), RdbmsError> {
        self.events.lock().unwrap().push("commit");
        Ok(())
    }
    async fn rollback(&mut self) -> Result<(), RdbmsError> {
        self.events.lock().unwrap().push("rollback");
        Ok(())
    }
}

impl FailTx {
    fn new(fail_on: usize) -> (Self, Arc<Mutex<Vec<&'static str>>>, Arc<AtomicUsize>) {
        let events = Arc::new(Mutex::new(Vec::new()));
        let executed = Arc::new(AtomicUsize::new(0));
        (
            Self {
                events: Arc::clone(&events),
                executed: Arc::clone(&executed),
                fail_on,
            },
            events,
            executed,
        )
    }
}

#[async_trait]
impl SqlExecutor for FailTx {
    async fn execute(&self, _sql: &str) -> Result<u64, RdbmsError> {
        Err(RdbmsError::Database("must run inside tx".into()))
    }
    async fn query(&self, _sql: &str) -> Result<Vec<Row>, RdbmsError> {
        Err(RdbmsError::Database("must run inside tx".into()))
    }
    async fn execute_with(&self, _sql: &str, _p: &[serde_json::Value]) -> Result<u64, RdbmsError> {
        Err(RdbmsError::Database("must run inside tx".into()))
    }
    async fn query_with(
        &self,
        _sql: &str,
        _p: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        Err(RdbmsError::Database("must run inside tx".into()))
    }
    fn dialect(&self) -> Dialect {
        Dialect::Sqlite
    }
    async fn begin_transaction(&self) -> Result<Option<Transaction>, RdbmsError> {
        self.events.lock().unwrap().push("transaction");
        Ok(Some(Transaction::with_inner(Box::new(FailTxInner {
            events: Arc::clone(&self.events),
            executed: Arc::clone(&self.executed),
            fail_on: self.fail_on,
        }))))
    }
}

#[tokio::test]
async fn insert_many_rolls_back_when_a_later_chunk_fails() {
    let (db, events, executed) = FailTx::new(2);
    let rows: Vec<U> = (0..1000)
        .map(|i| U {
            id: 0,
            name: format!("u{i}"),
        })
        .collect();
    let err = insert_many(&db, &rows).await.unwrap_err();
    assert!(
        matches!(err, OrmError::Rdbms(RdbmsError::Database(_))),
        "got: {err:?}"
    );
    assert_eq!(executed.load(Ordering::SeqCst), 2, "第二块失败");
    assert_eq!(*events.lock().unwrap(), vec!["transaction", "rollback"]);
}

#[tokio::test]
async fn update_many_rolls_back_when_a_later_chunk_fails() {
    let (db, events, _) = FailTx::new(2);
    let rows: Vec<U> = (0..500)
        .map(|i| U {
            id: i,
            name: format!("u{i}"),
        })
        .collect();
    let err = update_many(&db, &rows).await.unwrap_err();
    assert!(
        matches!(err, OrmError::Rdbms(RdbmsError::Database(_))),
        "got: {err:?}"
    );
    assert_eq!(*events.lock().unwrap(), vec!["transaction", "rollback"]);
}

/// 真 SQLite：第一块已写入、第二块撞 UNIQUE 失败 → 整批回滚，表里一行不剩。
#[tokio::test]
async fn insert_many_rolls_back_earlier_chunks_on_a_real_database() {
    let db = mem_sqlite("batch-tx-rollback").await;
    db.execute("CREATE TABLE manual (id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE)")
        .await
        .unwrap();
    let rows: Vec<P> = (0..500)
        .map(|i| P {
            id: i,
            // 最后一行与第一行同名：它落在第二块（每块 499 行），第一块已经写进去
            name: if i == 499 {
                "n0".into()
            } else {
                format!("n{i}")
            },
        })
        .collect();
    assert!(insert_many(&db, &rows).await.is_err());
    let n = db.query("SELECT COUNT(*) AS n FROM manual").await.unwrap();
    assert_eq!(
        n[0].get("n").and_then(|v| v.as_i64()),
        Some(0),
        "第一块必须随事务回滚"
    );
}

/// 列名校验走错误而不是 panic：`to_values()` 给出了元数据里没有的列。
#[tokio::test]
async fn unknown_columns_from_to_values_are_reported_not_panicked() {
    struct Bad;
    impl Entity for Bad {
        const TABLE: &'static str = "bad";
        const PK: &'static str = "id";
        const META: &'static EntityMeta = <U as Entity>::META;
        fn from_row(_r: &Row) -> Result<Self, OrmError> {
            Ok(Bad)
        }
        fn to_values(&self) -> Vec<(&'static str, serde_json::Value)> {
            vec![("nope", serde_json::json!(1))]
        }
        fn pk_value(&self) -> serde_json::Value {
            serde_json::json!(1)
        }
        fn set_relation(&mut self, _n: &str, _r: Vec<Row>) -> Result<(), OrmError> {
            Ok(())
        }
    }
    let s = spy(Dialect::Sqlite, 0);
    let err = insert_many(&s, &[Bad]).await.unwrap_err();
    assert!(matches!(err, OrmError::UnknownColumn(_)), "got: {err:?}");
}
