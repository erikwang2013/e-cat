// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! sqlx XA 参与者：整个 XA 生命周期固定在**同一条物理连接**上。
//!
//! `XA START/END/PREPARE/EXECUTE` 与 `LAST_INSERT_ID()` 同类，必须落在同一连接；
//! 这里用 `Mutex<HashMap<xid, Pinned>>` 保存连接 guard，绝不能走池化
//! `execute_with`/`query_with`。
use std::collections::HashMap;

use async_trait::async_trait;
use ecat_data::Dialect;
use ecat_data_sqlx::{Pool, PoolGuard, SqlxClient};
use serde_json::Value;
use sqlx::Row as _;
use tokio::sync::Mutex;

use crate::coordinator::{XaError, XaParticipant};

struct Pinned {
    guard: PoolGuard,
    prepared: bool,
}

/// MySQL/PostgreSQL XA 参与者；其他方言构造时直接拒绝。
pub struct SqlxXaParticipant {
    dialect: Dialect,
    pool: Pool,
    conns: Mutex<HashMap<String, Pinned>>,
}

impl SqlxXaParticipant {
    pub fn new(client: &SqlxClient) -> Result<Self, XaError> {
        let dialect = client.pool().dialect();
        if !matches!(dialect, Dialect::MySql | Dialect::Postgres) {
            return Err(XaError::UnsupportedDialect);
        }
        Ok(Self {
            dialect,
            pool: client.pool().clone(),
            conns: Mutex::new(HashMap::new()),
        })
    }

    async fn acquire(&self) -> Result<PoolGuard, XaError> {
        self.pool.acquire().await.map_err(db_error)
    }

    /// 数据库报 unknown XID 时不能直接当成功：必须用 XA RECOVER 确认该分支
    /// 确实已不在 in-doubt 列表中（否则可能只是假报错/仍在途）。
    async fn confirm_gone(
        &self,
        xid: &str,
        operation: &str,
        original: XaError,
    ) -> Result<(), XaError> {
        confirmation_result(xid, operation, original, self.xa_recover().await)
    }
}

/// unknown XID 的确认判定：只有 XA RECOVER 成功且列表中没有该 XID 才算已解决。
fn confirmation_result(
    xid: &str,
    operation: &str,
    original: XaError,
    recovered: Result<Vec<String>, XaError>,
) -> Result<(), XaError> {
    match recovered {
        Ok(in_doubt) if in_doubt.iter().any(|known| known == xid) => Err(XaError::State(format!(
            "XA {operation} `{xid}` reported unknown xid ({original}), but XA RECOVER still lists it"
        ))),
        Ok(_) => Ok(()),
        Err(recover_error) => Err(XaError::State(format!(
            "XA {operation} `{xid}` failed ({original}) and XA RECOVER confirmation failed: {recover_error}"
        ))),
    }
}

impl Drop for SqlxXaParticipant {
    fn drop(&mut self) {
        let conns = self.conns.get_mut();
        if conns.is_empty() {
            return;
        }
        let dialect = self.dialect;
        let pins: Vec<(String, Pinned)> = conns.drain().collect();
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            // 无运行时无法执行异步清理；guard drop 会归还连接。
            return;
        };
        handle.spawn(async move {
            for (xid, mut pinned) in pins {
                if pinned.prepared {
                    // 已 PREPARE 的分支独立于连接，留给恢复处理。
                    continue;
                }
                if !rollback_active(&mut pinned.guard, dialect, &xid).await {
                    close_on_drop(&mut pinned.guard);
                }
            }
        });
    }
}

#[async_trait]
impl XaParticipant for SqlxXaParticipant {
    async fn xa_start(&self, xid: &str) -> Result<(), XaError> {
        // 不在持有 conns 锁时等连接：池满时 commit 需要拿回连接并回收 guard，
        // 持锁等池会与它互等。
        if self.conns.lock().await.contains_key(xid) {
            return Ok(());
        }
        let mut guard = self.acquire().await?;
        let sql = match self.dialect {
            Dialect::MySql => format!("XA START '{}'", quote_xid(xid)),
            Dialect::Postgres => "BEGIN".to_owned(),
            _ => return Err(XaError::UnsupportedDialect),
        };
        exec_guard(&mut guard, &sql).await?;
        let mut conns = self.conns.lock().await;
        if conns.contains_key(xid) {
            // 另一个调用已为同一 xid 固定了连接；这条新建的活动事务必须回滚。
            let rollback = match self.dialect {
                Dialect::MySql => format!("XA ROLLBACK '{}'", quote_xid(xid)),
                Dialect::Postgres => "ROLLBACK".to_owned(),
                _ => return Err(XaError::UnsupportedDialect),
            };
            let _ = exec_guard(&mut guard, &rollback).await;
            return Err(XaError::UnknownXid(xid.to_owned()));
        }
        conns.insert(
            xid.to_owned(),
            Pinned {
                guard,
                prepared: false,
            },
        );
        Ok(())
    }

    async fn xa_end(&self, xid: &str) -> Result<(), XaError> {
        let mut conns = self.conns.lock().await;
        let pinned = conns
            .get_mut(xid)
            .ok_or_else(|| XaError::UnknownXid(xid.to_owned()))?;
        match self.dialect {
            Dialect::MySql => {
                exec_guard(&mut pinned.guard, &format!("XA END '{}'", quote_xid(xid)))
                    .await
                    .map(|_| ())
            }
            Dialect::Postgres => Ok(()),
            _ => Err(XaError::UnsupportedDialect),
        }
    }

    async fn xa_prepare(&self, xid: &str) -> Result<(), XaError> {
        let mut conns = self.conns.lock().await;
        let pinned = conns
            .get_mut(xid)
            .ok_or_else(|| XaError::UnknownXid(xid.to_owned()))?;
        let sql = match self.dialect {
            Dialect::MySql => format!("XA PREPARE '{}'", quote_xid(xid)),
            Dialect::Postgres => format!("PREPARE TRANSACTION '{}'", quote_xid(xid)),
            _ => return Err(XaError::UnsupportedDialect),
        };
        exec_guard(&mut pinned.guard, &sql).await?;
        pinned.prepared = true;
        Ok(())
    }

    async fn xa_commit(&self, xid: &str) -> Result<(), XaError> {
        // 先取走 guard 并释放锁；池满时等待不能挡住同一参与者的其它命令。
        let pinned = self.conns.lock().await.remove(xid);
        let mut guard = match pinned {
            Some(pinned) => pinned.guard,
            None => self.acquire().await?,
        };
        let sql = match self.dialect {
            Dialect::MySql => format!("XA COMMIT '{}'", quote_xid(xid)),
            Dialect::Postgres => format!("COMMIT PREPARED '{}'", quote_xid(xid)),
            _ => return Err(XaError::UnsupportedDialect),
        };
        match exec_guard(&mut guard, &sql).await {
            Ok(_) => Ok(()),
            Err(error) if unknown_xid(&error) => {
                // 先归还/关闭连接再查 XA RECOVER，避免池只有一条连接时自锁。
                close_on_drop(&mut guard);
                drop(guard);
                self.confirm_gone(xid, "COMMIT", error).await
            }
            Err(error) => {
                close_on_drop(&mut guard);
                Err(error)
            }
        }
    }

    async fn xa_rollback(&self, xid: &str) -> Result<(), XaError> {
        let pinned = self.conns.lock().await.remove(xid);
        let (mut guard, active) = match pinned {
            Some(pinned) => (pinned.guard, !pinned.prepared),
            None => (self.acquire().await?, false),
        };
        let sql = match self.dialect {
            Dialect::MySql => format!("XA ROLLBACK '{}'", quote_xid(xid)),
            Dialect::Postgres if active => "ROLLBACK".to_owned(),
            Dialect::Postgres => format!("ROLLBACK PREPARED '{}'", quote_xid(xid)),
            _ => return Err(XaError::UnsupportedDialect),
        };
        match exec_guard(&mut guard, &sql).await {
            Ok(_) => Ok(()),
            Err(error) if unknown_xid(&error) => {
                close_on_drop(&mut guard);
                drop(guard);
                self.confirm_gone(xid, "ROLLBACK", error).await
            }
            Err(error) => {
                close_on_drop(&mut guard);
                Err(error)
            }
        }
    }

    async fn xa_release(&self, xid: &str) {
        let Some(mut pinned) = self.conns.lock().await.remove(xid) else {
            return;
        };
        if pinned.prepared {
            // 已 PREPARE 的分支独立于连接，直接归还连接，不改分支状态。
            return;
        }
        if !rollback_active(&mut pinned.guard, self.dialect, xid).await {
            close_on_drop(&mut pinned.guard);
        }
    }

    async fn xa_recover(&self) -> Result<Vec<String>, XaError> {
        // 走池连接：pool 必须固定到持有该分支的单台服务器（见 XaParticipant::xa_recover）。
        let mut guard = self.acquire().await?;
        match &mut guard {
            PoolGuard::My(conn) => {
                let rows = sqlx::query("XA RECOVER")
                    .fetch_all(&mut **conn)
                    .await
                    .map_err(db_error)?;
                rows.iter()
                    .map(|row| {
                        let data: String = row.try_get("data").map_err(db_error)?;
                        Ok(mysql_xid(&data))
                    })
                    .collect()
            }
            PoolGuard::Pg(conn) => {
                let rows = sqlx::query("SELECT gid FROM pg_prepared_xacts")
                    .fetch_all(&mut **conn)
                    .await
                    .map_err(db_error)?;
                rows.iter()
                    .map(|row| {
                        let gid: String = row.try_get("gid").map_err(db_error)?;
                        Ok(gid)
                    })
                    .collect()
            }
            PoolGuard::Sq(_) => Err(XaError::UnsupportedDialect),
        }
    }

    async fn execute(&self, xid: &str, sql: &str, params: &[Value]) -> Result<u64, XaError> {
        let mut conns = self.conns.lock().await;
        let pinned = conns
            .get_mut(xid)
            .ok_or_else(|| XaError::UnknownXid(xid.to_owned()))?;
        exec_params(&mut pinned.guard, sql, params).await
    }
}

/// 连接可能处于 mid-XA/失败状态时，drop 时直接关闭而不是归还池。
fn close_on_drop(guard: &mut PoolGuard) {
    match guard {
        PoolGuard::Pg(conn) => conn.close_on_drop(),
        PoolGuard::My(conn) => conn.close_on_drop(),
        PoolGuard::Sq(conn) => conn.close_on_drop(),
    }
}

/// 尽力回滚连接上尚未 PREPARE 的活动分支；成功返回 true。
async fn rollback_active(guard: &mut PoolGuard, dialect: Dialect, xid: &str) -> bool {
    match dialect {
        Dialect::MySql => {
            let _ = exec_guard(guard, &format!("XA END '{}'", quote_xid(xid))).await;
            exec_guard(guard, &format!("XA ROLLBACK '{}'", quote_xid(xid)))
                .await
                .is_ok()
        }
        Dialect::Postgres => exec_guard(guard, "ROLLBACK").await.is_ok(),
        _ => false,
    }
}

async fn exec_guard(guard: &mut PoolGuard, sql: &str) -> Result<u64, XaError> {
    match guard {
        PoolGuard::My(conn) => sqlx::query(sql)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
            .map_err(db_error),
        PoolGuard::Pg(conn) => sqlx::query(sql)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
            .map_err(db_error),
        PoolGuard::Sq(_) => Err(XaError::UnsupportedDialect),
    }
}

async fn exec_params<'q>(
    guard: &mut PoolGuard,
    sql: &'q str,
    params: &'q [Value],
) -> Result<u64, XaError> {
    match guard {
        PoolGuard::My(conn) => {
            let mut query = sqlx::query(sql);
            for value in params {
                query = bind_mysql(query, value)?;
            }
            query
                .execute(&mut **conn)
                .await
                .map(|result| result.rows_affected())
                .map_err(db_error)
        }
        PoolGuard::Pg(conn) => {
            let mut query = sqlx::query(sql);
            for value in params {
                query = bind_postgres(query, value)?;
            }
            query
                .execute(&mut **conn)
                .await
                .map(|result| result.rows_affected())
                .map_err(db_error)
        }
        PoolGuard::Sq(_) => Err(XaError::UnsupportedDialect),
    }
}

type MysqlQuery<'q> = sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>;
type PostgresQuery<'q> = sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>;

fn bind_mysql<'q>(query: MysqlQuery<'q>, value: &'q Value) -> Result<MysqlQuery<'q>, XaError> {
    Ok(match value {
        Value::String(text) => query.bind(text.as_str()),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                query.bind(value)
            } else if let Some(value) = number.as_u64() {
                query.bind(value)
            } else if let Some(value) = number.as_f64() {
                query.bind(value)
            } else {
                return Err(XaError::Database("unsupported XA number".into()));
            }
        }
        Value::Bool(flag) => query.bind(*flag),
        Value::Null => query.bind(None::<String>),
        other => {
            return Err(XaError::Database(format!(
                "unsupported XA parameter type: {other}"
            )));
        }
    })
}

fn bind_postgres<'q>(
    query: PostgresQuery<'q>,
    value: &'q Value,
) -> Result<PostgresQuery<'q>, XaError> {
    Ok(match value {
        Value::String(text) => query.bind(text.as_str()),
        Value::Number(number) => {
            if let Some(value) = number.as_i64() {
                query.bind(value)
            } else if let Some(value) = number.as_f64() {
                query.bind(value)
            } else {
                return Err(XaError::Database(
                    "u64 XA parameters are unsupported on PostgreSQL".into(),
                ));
            }
        }
        Value::Bool(flag) => query.bind(*flag),
        Value::Null => query.bind(None::<String>),
        other => {
            return Err(XaError::Database(format!(
                "unsupported XA parameter type: {other}"
            )));
        }
    })
}

fn quote_xid(xid: &str) -> String {
    xid.replace('\'', "''")
}

fn mysql_xid(data: &str) -> String {
    // XA RECOVER 的 data 形如 `gtrid,bqual,formatID`；UUID 不含逗号。
    data.rsplit_once(',')
        .map_or(data, |(gtrid, _)| gtrid)
        .to_owned()
}

/// 仅匹配明确的 XA 协议错误码/文案；泛化的 "does not exist" 可能来自任意
/// SQL 错误（表/列不存在），不能据此把提交/回滚当成成功。
fn unknown_xid(error: &XaError) -> bool {
    let text = error.to_string().to_ascii_lowercase();
    text.contains("xaer_nota") || text.contains("unknown xid")
}

fn db_error(error: sqlx::Error) -> XaError {
    XaError::Database(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generic_does_not_exist_error_is_not_unknown_xid() {
        let error = XaError::Database("relation \"orders\" does not exist".into());
        assert!(!unknown_xid(&error));
    }

    #[test]
    fn xaer_nota_is_unknown_xid() {
        let error = XaError::Database("ERROR 1397 (XAE04): XAER_NOTA: Unknown XID".into());
        assert!(unknown_xid(&error));
    }

    #[test]
    fn unknown_xid_confirmation_requires_absent_from_xa_recover() {
        let original = || XaError::Database("XAER_NOTA: Unknown XID".into());
        let err =
            confirmation_result("tx-1", "COMMIT", original(), Ok(vec!["tx-1".into()])).unwrap_err();
        assert!(err.to_string().contains("still lists"), "got {err}");

        let err = confirmation_result(
            "tx-1",
            "ROLLBACK",
            original(),
            Err(XaError::Database("connection lost".into())),
        )
        .unwrap_err();
        assert!(err.to_string().contains("confirmation failed"), "got {err}");

        confirmation_result("tx-1", "COMMIT", original(), Ok(vec!["other".into()])).unwrap();
        confirmation_result("tx-1", "ROLLBACK", original(), Ok(Vec::new())).unwrap();
    }
}
