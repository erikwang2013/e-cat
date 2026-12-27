// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 2PC 协调器：协调日志 + XA 参与者状态机。仅显式 API，不接入路由层。
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ecat_data::{Dialect, RdbmsClient, Row};
use ecat_lock::{FenceGuard, FencedLock, LockError};
use serde_json::Value;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

pub(crate) const TX_TABLE: &str = "distributed_tx";
pub(crate) const DEFAULT_LEASE_TIMEOUT: Duration = Duration::from_secs(60);

#[async_trait]
pub trait XaParticipant: Send + Sync {
    async fn xa_start(&self, xid: &str) -> Result<(), XaError>;
    async fn xa_end(&self, xid: &str) -> Result<(), XaError>;
    async fn xa_prepare(&self, xid: &str) -> Result<(), XaError>;
    async fn xa_commit(&self, xid: &str) -> Result<(), XaError>;
    async fn xa_rollback(&self, xid: &str) -> Result<(), XaError>;

    /// 返回该参与者当前 PREPARED 的 in-doubt XID。
    /// 实现必须把 pool 固定到持有这些分支的单台服务器：不要在 XA 参与者前放
    /// 负载均衡代理，除非它保证 XA RECOVER 与 prepared XID 的会话/服务器亲和性。
    /// 否则查询可能落到不持有分支的服务器并返回空列表，恢复会误判为已解决而跳过。
    async fn xa_recover(&self) -> Result<Vec<String>, XaError>;

    /// 释放为该 XID 固定的连接/句柄，但不改变 in-doubt 分支状态。
    /// 用于取消/失败后的固定连接清理；默认 no-op（不固定连接的参与者无需实现）。
    async fn xa_release(&self, _xid: &str) {}

    /// 在该参与者固定的 XA 连接上执行参数化 SQL。
    async fn execute(&self, xid: &str, sql: &str, params: &[Value]) -> Result<u64, XaError>;
}

#[derive(Debug, thiserror::Error)]
pub enum XaError {
    #[error("unsupported dialect for XA")]
    UnsupportedDialect,
    #[error("unknown XA participant `{0}`")]
    UnknownParticipant(String),
    #[error("XA transaction `{0}` is not active")]
    UnknownXid(String),
    #[error("XA state: {0}")]
    State(String),
    #[error("XA database: {0}")]
    Database(String),
    #[error("XA lock: {0}")]
    Lock(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    pub recovered: u32,
    pub failed: u32,
}

struct FenceSetting {
    lock: Arc<dyn FencedLock>,
    key: String,
    ttl: Duration,
}

pub struct TwoPhaseCoordinator {
    db: Arc<dyn RdbmsClient>,
    pub(crate) participants: HashMap<String, Arc<dyn XaParticipant>>,
    fence: Option<FenceSetting>,
    /// 日志行在该时长内无心跳更新则视为持有者仍活跃，恢复跳过。
    pub(crate) lease_timeout: Duration,
}

#[derive(Debug, Clone)]
pub(crate) struct LogRow {
    pub(crate) id: String,
    pub(crate) status: String,
    pub(crate) participants: Vec<String>,
    pub(crate) decision: Option<String>,
    pub(crate) updated_at: Option<String>,
}

impl TwoPhaseCoordinator {
    pub fn new(
        db: Arc<dyn RdbmsClient>,
        participants: HashMap<String, Arc<dyn XaParticipant>>,
    ) -> Self {
        Self {
            db,
            participants,
            fence: None,
            lease_timeout: DEFAULT_LEASE_TIMEOUT,
        }
    }

    /// 恢复 worker 单实例保护；`recover` 持有该 fence。
    pub fn with_fence(
        mut self,
        lock: Arc<dyn FencedLock>,
        key: impl Into<String>,
        ttl: Duration,
    ) -> Self {
        self.fence = Some(FenceSetting {
            lock,
            key: key.into(),
            ttl,
        });
        self
    }

    /// 日志租约超时（恢复只处理 updated_at 早于该时长的行）。
    pub fn with_lease_timeout(mut self, lease_timeout: Duration) -> Self {
        self.lease_timeout = lease_timeout;
        self
    }

    pub async fn ensure_schema(&self) -> Result<(), XaError> {
        let dialect = self.state_dialect()?;
        let id_type = if dialect == Dialect::MySql {
            "VARCHAR(255)"
        } else {
            "TEXT"
        };
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS {TX_TABLE} (
                id {id_type} PRIMARY KEY,
                status TEXT NOT NULL,
                participants TEXT NOT NULL,
                decision TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT
            )"
        );
        self.db.execute(&sql).await.map_err(db_error)?;
        // 旧表迁移：补 updated_at 列（已存在会报错，忽略）。
        let _ = self
            .db
            .execute(&format!(
                "ALTER TABLE {TX_TABLE} ADD COLUMN updated_at TEXT"
            ))
            .await;
        Ok(())
    }

    /// START 全部参与者并写 `started` 日志。
    pub async fn begin(
        &self,
        participants: &[(&str, Arc<dyn XaParticipant>)],
    ) -> Result<crate::DistributedTx, XaError> {
        if participants.is_empty() {
            return Err(XaError::State(
                "2PC requires at least one participant".into(),
            ));
        }
        let mut seen = std::collections::HashSet::new();
        for (name, _) in participants {
            if !seen.insert(*name) {
                return Err(XaError::State(format!("duplicate participant `{name}`")));
            }
            if !self.participants.contains_key(*name) {
                return Err(XaError::State(format!(
                    "participant `{name}` is not registered with the coordinator"
                )));
            }
        }
        self.ensure_schema().await?;
        let id = uuid::Uuid::new_v4().to_string();
        let names: Vec<&str> = participants.iter().map(|(name, _)| *name).collect();
        self.insert_log(&id, "started", &names, None).await?;
        // 心跳与 START/PREPARE/COMMIT 全程并发运行，避免活跃事务的日志行
        // 在慢速数据库操作期间被其他实例的恢复 worker 判为陈旧。
        let heartbeat = spawn_heartbeat(Arc::clone(&self.db), id.clone(), self.lease_timeout);

        let mut started: Vec<(String, Arc<dyn XaParticipant>)> = Vec::new();
        for (name, participant) in participants {
            if let Err(error) = participant.xa_start(&id).await {
                // START 可能部分生效；尽力清理失败者，再回滚已启动的参与者。
                let _ = participant.xa_end(&id).await;
                let _ = participant.xa_rollback(&id).await;
                let _ = participant.xa_release(&id).await;
                let rollback = self.rollback_started(&id, &started).await;
                heartbeat.abort();
                if rollback.is_ok() {
                    let _ = self.set_log(&id, "rolled_back", Some("rollback")).await;
                }
                return Err(XaError::State(format!(
                    "participant `{name}` XA START failed: {error}"
                )));
            }
            started.push(((*name).to_owned(), Arc::clone(participant)));
        }
        Ok(crate::DistributedTx::new(
            id,
            started,
            Arc::clone(&self.db),
            heartbeat,
        ))
    }

    async fn rollback_started(
        &self,
        id: &str,
        started: &[(String, Arc<dyn XaParticipant>)],
    ) -> Result<(), XaError> {
        let mut failure = None;
        for (_, participant) in started.iter().rev() {
            let _ = participant.xa_end(id).await;
            if let Err(error) = participant.xa_rollback(id).await {
                failure.get_or_insert(error);
            }
        }
        // 任何失败路径都不留下固定连接。
        for (_, participant) in started {
            participant.xa_release(id).await;
        }
        match failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn state_dialect(&self) -> Result<Dialect, XaError> {
        dialect_of(&*self.db)
    }

    async fn insert_log(
        &self,
        id: &str,
        status: &str,
        participants: &[&str],
        decision: Option<&str>,
    ) -> Result<(), XaError> {
        let dialect = self.state_dialect()?;
        let participants = serde_json::to_string(participants)
            .map_err(|e| XaError::State(format!("failed to encode participants: {e}")))?;
        let timestamp = now()?;
        let sql = format!(
            "INSERT INTO {TX_TABLE} \
             (id, status, participants, decision, created_at, updated_at) \
             VALUES ({}, {}, {}, {}, {}, {})",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
            placeholder(dialect, 3),
            placeholder(dialect, 4),
            placeholder(dialect, 5),
            placeholder(dialect, 6),
        );
        let params = [
            Value::String(id.to_owned()),
            Value::String(status.to_owned()),
            Value::String(participants),
            decision.map_or(Value::Null, |d| Value::String(d.to_owned())),
            Value::String(timestamp.clone()),
            Value::String(timestamp),
        ];
        self.db
            .execute_with(&sql, &params)
            .await
            .map_err(db_error)?;
        Ok(())
    }

    pub(crate) async fn set_log(
        &self,
        id: &str,
        status: &str,
        decision: Option<&str>,
    ) -> Result<(), XaError> {
        set_log_on(&*self.db, id, status, decision).await
    }

    #[cfg(test)]
    async fn load_log(&self, id: &str) -> Result<Option<LogRow>, XaError> {
        let dialect = self.state_dialect()?;
        let sql = format!(
            "SELECT id, status, participants, decision, updated_at \
             FROM {TX_TABLE} WHERE id = {}",
            placeholder(dialect, 1)
        );
        let rows = self
            .db
            .query_with(&sql, &[Value::String(id.to_owned())])
            .await
            .map_err(db_error)?;
        rows.first().map(row_to_log).transpose()
    }

    /// 让测试中的日志行立即超过恢复租约（模拟进程崩溃后时间流逝）。
    #[cfg(test)]
    pub(crate) async fn expire_log_lease(&self, id: &str) -> Result<(), XaError> {
        let dialect = self.state_dialect()?;
        let sql = format!(
            "UPDATE {TX_TABLE} SET updated_at = {} WHERE id = {}",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
        );
        self.db
            .execute_with(
                &sql,
                &[
                    Value::String("1970-01-01T00:00:00Z".into()),
                    Value::String(id.to_owned()),
                ],
            )
            .await
            .map_err(db_error)?;
        Ok(())
    }

    pub(crate) async fn recoverable_logs(&self) -> Result<Vec<LogRow>, XaError> {
        let dialect = self.state_dialect()?;
        let sql = format!(
            "SELECT id, status, participants, decision, updated_at FROM {TX_TABLE} \
             WHERE status IN ({}, {}, {}, {}) ORDER BY created_at",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
            placeholder(dialect, 3),
            placeholder(dialect, 4),
        );
        let params = [
            Value::String("started".into()),
            Value::String("prepared".into()),
            Value::String("committing".into()),
            Value::String("rolling_back".into()),
        ];
        let rows = self.db.query_with(&sql, &params).await.map_err(db_error)?;
        rows.iter().map(row_to_log).collect()
    }

    pub(crate) async fn acquire_fence(&self) -> Result<Option<FenceGuard>, XaError> {
        let Some(setting) = &self.fence else {
            return Ok(None);
        };
        setting
            .lock
            .acquire_fenced(&setting.key, setting.ttl)
            .await
            .map_err(lock_error)?
            .map(Some)
            .ok_or_else(|| XaError::Lock("another recovery holds the fence".into()))
    }

    pub(crate) async fn release_fence(&self, guard: Option<&FenceGuard>) -> Result<(), XaError> {
        let (Some(setting), Some(guard)) = (&self.fence, guard) else {
            return Ok(());
        };
        setting
            .lock
            .release(&setting.key, &guard.token)
            .await
            .map_err(lock_error)
    }
}

pub(crate) async fn set_log_on(
    db: &dyn RdbmsClient,
    id: &str,
    status: &str,
    decision: Option<&str>,
) -> Result<(), XaError> {
    let dialect = dialect_of(db)?;
    let sql = format!(
        "UPDATE {TX_TABLE} SET status = {}, decision = {}, updated_at = {} WHERE id = {}",
        placeholder(dialect, 1),
        placeholder(dialect, 2),
        placeholder(dialect, 3),
        placeholder(dialect, 4),
    );
    let params = [
        Value::String(status.to_owned()),
        decision.map_or(Value::Null, |d| Value::String(d.to_owned())),
        Value::String(now()?),
        Value::String(id.to_owned()),
    ];
    db.execute_with(&sql, &params).await.map_err(db_error)?;
    Ok(())
}

/// 刷新日志行的租约时间戳（心跳）。
pub(crate) async fn touch_log(db: &dyn RdbmsClient, id: &str) -> Result<(), XaError> {
    let dialect = dialect_of(db)?;
    let sql = format!(
        "UPDATE {TX_TABLE} SET updated_at = {} WHERE id = {}",
        placeholder(dialect, 1),
        placeholder(dialect, 2),
    );
    db.execute_with(&sql, &[Value::String(now()?), Value::String(id.to_owned())])
        .await
        .map_err(db_error)?;
    Ok(())
}

fn spawn_heartbeat(
    db: Arc<dyn RdbmsClient>,
    id: String,
    lease_timeout: Duration,
) -> tokio::task::JoinHandle<()> {
    let interval = heartbeat_interval(lease_timeout);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // 跳过立即触发
        loop {
            ticker.tick().await;
            if let Err(error) = touch_log(&*db, &id).await {
                tracing::warn!(tx = %id, %error, "2PC lease heartbeat failed");
            }
        }
    })
}

fn heartbeat_interval(lease_timeout: Duration) -> Duration {
    // 每个租约周期至少续租两次；下限 1ms 防止 interval(0) panic。
    let third = lease_timeout / 3;
    if third.is_zero() {
        Duration::from_millis(1)
    } else {
        third
    }
}

pub(crate) fn row_to_log(row: &Row) -> Result<LogRow, XaError> {
    let participants = row
        .get("participants")
        .and_then(Value::as_str)
        .ok_or_else(|| XaError::State("distributed_tx.participants missing".into()))?;
    Ok(LogRow {
        id: row
            .get("id")
            .and_then(Value::as_str)
            .ok_or_else(|| XaError::State("distributed_tx.id missing".into()))?
            .to_owned(),
        status: row
            .get("status")
            .and_then(Value::as_str)
            .ok_or_else(|| XaError::State("distributed_tx.status missing".into()))?
            .to_owned(),
        participants: serde_json::from_str(participants)
            .map_err(|e| XaError::State(format!("invalid participants JSON: {e}")))?,
        decision: row
            .get("decision")
            .and_then(Value::as_str)
            .map(str::to_owned),
        updated_at: row
            .get("updated_at")
            .and_then(Value::as_str)
            .map(str::to_owned),
    })
}

pub(crate) fn dialect_of(db: &dyn RdbmsClient) -> Result<Dialect, XaError> {
    match db.dialect() {
        Dialect::Mssql => Err(XaError::UnsupportedDialect),
        dialect => Ok(dialect),
    }
}

pub(crate) fn placeholder(dialect: Dialect, n: usize) -> String {
    match dialect {
        Dialect::Postgres => format!("${n}"),
        _ => "?".into(),
    }
}

pub(crate) fn db_error(error: ecat_data::RdbmsError) -> XaError {
    XaError::Database(error.to_string())
}

fn lock_error(error: LockError) -> XaError {
    XaError::Lock(error.to_string())
}

pub(crate) fn now() -> Result<String, XaError> {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .map_err(|e| XaError::State(format!("failed to format timestamp: {e}")))
}

#[cfg(test)]
mod tests;
