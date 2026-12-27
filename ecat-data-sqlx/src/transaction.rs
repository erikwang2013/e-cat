// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz

//! 事务 wrapper：三种驱动的 `Transaction<'static, DB>` 是三种类型，
//! 用宏生成三份同构实现，各自配对应的 `*_rows_to_result`。
//!
//! 独立成文件是因为 `lib.rs` 有 500 行上限（批次 1 计划「已知的 500 行超限」：
//! 若 `lib.rs` 仍超，把事务 wrapper 移到 `src/transaction.rs`）。

use crate::bind::{bind_mysql, bind_pg, bind_sqlite};
use crate::cell::{mysql_rows_to_result, pg_rows_to_result, sqlite_rows_to_result};
use crate::db_err;
use async_trait::async_trait;
use ecat_data::{BackendKind, Dialect, RdbmsError, Row, TransactionInner, run_with_timeout};
use sqlx::Executor as _;
use std::time::Duration;

/// 已结束（提交/回滚过）或已被超时作废的事务再执行 SQL / commit 的错误。
fn tx_finished() -> RdbmsError {
    RdbmsError::Database("transaction already finished/poisoned".into())
}

/// **超时语义**：四个执行方法与客户端一样套 [`run_with_timeout`] —— 事务里挂死的
/// 查询一样会永久占住连接，事务不是例外。超时把查询从半路切断后事务状态不再确定
/// （服务端可能已执行、可能还在执行、也可能已中止），因此本 wrapper **fail-closed**：
/// 立即丢弃底层 `sqlx::Transaction`（其 Drop 会把 ROLLBACK 排进连接，归还池后/下次
/// 使用前执行），并把这之后的状态视为已结束/poisoned —— 后续任何语句、commit、
/// rollback 都返回错误，commit 绝不会静默 `Ok(())`。
macro_rules! tx_wrapper {
    ($name:ident, $db:ty, $rows:ident, $bind:ident) => {
        pub(crate) struct $name {
            pub(crate) inner: Option<sqlx::Transaction<'static, $db>>,
            pub(crate) dialect: Dialect,
            pub(crate) query_timeout: Option<Duration>,
        }

        impl $name {
            /// 超时即作废：丢弃底层事务对象触发驱动排队回滚；之后 `inner` 为
            /// `None`，所有操作（含 commit/rollback）都走 [`tx_finished`] 报错。
            fn poison_if_timeout<T>(
                &mut self,
                res: Result<T, RdbmsError>,
            ) -> Result<T, RdbmsError> {
                if matches!(res, Err(RdbmsError::Timeout(_))) {
                    self.inner = None;
                }
                res
            }
        }

        #[async_trait]
        impl TransactionInner for $name {
            async fn execute(&mut self, sql: &str) -> Result<u64, RdbmsError> {
                let res = run_with_timeout(BackendKind::Rdbms, self.query_timeout, async {
                    let tx = self.inner.as_mut().ok_or_else(tx_finished)?;
                    tx.execute(sql)
                        .await
                        .map(|r| r.rows_affected())
                        .map_err(db_err)
                })
                .await;
                self.poison_if_timeout(res)
            }

            async fn query(&mut self, sql: &str) -> Result<Vec<Row>, RdbmsError> {
                let res = run_with_timeout(BackendKind::Rdbms, self.query_timeout, async {
                    let tx = self.inner.as_mut().ok_or_else(tx_finished)?;
                    let rows = tx.fetch_all(sql).await.map_err(db_err)?;
                    $rows(rows)
                })
                .await;
                self.poison_if_timeout(res)
            }

            async fn execute_with(
                &mut self,
                sql: &str,
                params: &[serde_json::Value],
            ) -> Result<u64, RdbmsError> {
                let res = run_with_timeout(BackendKind::Rdbms, self.query_timeout, async {
                    let tx = self.inner.as_mut().ok_or_else(tx_finished)?;
                    let q = $bind(sqlx::query(sql), params)?;
                    q.execute(&mut **tx)
                        .await
                        .map(|r| r.rows_affected())
                        .map_err(db_err)
                })
                .await;
                self.poison_if_timeout(res)
            }

            async fn query_with(
                &mut self,
                sql: &str,
                params: &[serde_json::Value],
            ) -> Result<Vec<Row>, RdbmsError> {
                let res = run_with_timeout(BackendKind::Rdbms, self.query_timeout, async {
                    let tx = self.inner.as_mut().ok_or_else(tx_finished)?;
                    let q = $bind(sqlx::query(sql), params)?;
                    let rows = q.fetch_all(&mut **tx).await.map_err(db_err)?;
                    $rows(rows)
                })
                .await;
                self.poison_if_timeout(res)
            }

            fn dialect(&self) -> Dialect {
                self.dialect
            }

            async fn commit(&mut self) -> Result<(), RdbmsError> {
                let Some(tx) = self.inner.take() else {
                    return Err(tx_finished());
                };
                tx.commit().await.map_err(db_err)
            }

            async fn rollback(&mut self) -> Result<(), RdbmsError> {
                let Some(tx) = self.inner.take() else {
                    return Err(tx_finished());
                };
                tx.rollback().await.map_err(db_err)
            }
        }
    };
}

tx_wrapper!(PgTx, sqlx::Postgres, pg_rows_to_result, bind_pg);
tx_wrapper!(MyTx, sqlx::MySql, mysql_rows_to_result, bind_mysql);
tx_wrapper!(SqTx, sqlx::Sqlite, sqlite_rows_to_result, bind_sqlite);
