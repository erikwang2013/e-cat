// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! Saga 状态存储的 SQL 实现（SQLite/MySQL/PostgreSQL）。
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use ecat_data::{Dialect, RdbmsClient, Row};
use serde_json::Value;
use time::OffsetDateTime;

use crate::saga::SagaError;
use crate::state::{SagaState, SagaStateStore, SagaStatus, StepStatus};

const INSTANCES: &str = "saga_instances";
const STEPS: &str = "saga_steps";

/// SQL 状态存储；`Saga::run` 前调用 [`SqlSagaStateStore::ensure_schema`]。
pub struct SqlSagaStateStore {
    db: Arc<dyn RdbmsClient>,
}

impl SqlSagaStateStore {
    pub fn new(db: Arc<dyn RdbmsClient>) -> Self {
        Self { db }
    }

    pub async fn ensure_schema(&self) -> Result<(), SagaError> {
        let dialect = self.dialect()?;
        let id_type = if dialect == Dialect::MySql {
            "VARCHAR(255)"
        } else {
            "TEXT"
        };
        self.db
            .execute(&format!(
                "CREATE TABLE IF NOT EXISTS {INSTANCES} (
                    saga_id {id_type} PRIMARY KEY,
                    status TEXT NOT NULL,
                    current_step BIGINT NOT NULL,
                    context TEXT NOT NULL,
                    version BIGINT NOT NULL DEFAULT 0,
                    owner TEXT,
                    updated_at TEXT NOT NULL
                )"
            ))
            .await
            .map_err(db_error)?;
        // 旧表迁移：缺列时补齐（列已存在会报错，忽略即可）。
        let _ = self
            .db
            .execute(&format!(
                "ALTER TABLE {INSTANCES} ADD COLUMN version BIGINT NOT NULL DEFAULT 0"
            ))
            .await;
        let _ = self
            .db
            .execute(&format!("ALTER TABLE {INSTANCES} ADD COLUMN owner TEXT"))
            .await;
        self.db
            .execute(&format!(
                "CREATE TABLE IF NOT EXISTS {STEPS} (
                    saga_id {id_type} NOT NULL,
                    step_name {id_type} NOT NULL,
                    status TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (saga_id, step_name)
                )"
            ))
            .await
            .map_err(db_error)?;
        Ok(())
    }

    fn dialect(&self) -> Result<Dialect, SagaError> {
        match self.db.dialect() {
            Dialect::Mssql => Err(SagaError::State("MSSQL saga store is unsupported".into())),
            dialect => Ok(dialect),
        }
    }
}

#[async_trait]
impl SagaStateStore for SqlSagaStateStore {
    async fn load(&self, saga_id: &str) -> Result<Option<SagaState>, SagaError> {
        let dialect = self.dialect()?;
        let sql = format!(
            "SELECT saga_id, status, current_step, context, version, owner \
             FROM {INSTANCES} WHERE saga_id = {}",
            placeholder(dialect, 1)
        );
        let rows = self
            .db
            .query_with(&sql, &[Value::String(saga_id.to_owned())])
            .await
            .map_err(db_error)?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let current_step = u64::try_from(int(row, "current_step")?)
            .map_err(|_| SagaError::State("saga current_step out of range".into()))?;
        let version = u64::try_from(int(row, "version")?)
            .map_err(|_| SagaError::State("saga version out of range".into()))?;
        let context = text(row, "context")?;
        Ok(Some(SagaState {
            saga_id: text(row, "saga_id")?.to_owned(),
            status: SagaStatus::parse(text(row, "status")?)?,
            current_step: usize::try_from(current_step)
                .map_err(|_| SagaError::State("saga current_step out of range".into()))?,
            context: serde_json::from_str(context)
                .map_err(|e| SagaError::State(format!("saga context is invalid JSON: {e}")))?,
            version,
            owner: row.get("owner").and_then(Value::as_str).map(str::to_owned),
        }))
    }

    async fn create(&self, state: &SagaState) -> Result<bool, SagaError> {
        let dialect = self.dialect()?;
        let current_step = i64::try_from(state.current_step)
            .map_err(|_| SagaError::State("saga current_step out of range".into()))?;
        let context = serde_json::to_string(&state.context)
            .map_err(|e| SagaError::State(format!("failed to encode saga context: {e}")))?;
        let sql = match dialect {
            Dialect::MySql => format!(
                "INSERT IGNORE INTO {INSTANCES} \
                 (saga_id, status, current_step, context, version, owner, updated_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?)"
            ),
            _ => format!(
                "INSERT INTO {INSTANCES} \
                 (saga_id, status, current_step, context, version, owner, updated_at) \
                 VALUES ({}, {}, {}, {}, {}, {}, {}) ON CONFLICT(saga_id) DO NOTHING",
                placeholder(dialect, 1),
                placeholder(dialect, 2),
                placeholder(dialect, 3),
                placeholder(dialect, 4),
                placeholder(dialect, 5),
                placeholder(dialect, 6),
                placeholder(dialect, 7),
            ),
        };
        let params = [
            Value::String(state.saga_id.clone()),
            Value::String(state.status.as_str().into()),
            Value::Number(current_step.into()),
            Value::String(context),
            Value::Number(i64::try_from(state.version).unwrap_or(0).into()),
            state.owner.clone().map_or(Value::Null, Value::String),
            Value::String(now()?),
        ];
        let affected = self
            .db
            .execute_with(&sql, &params)
            .await
            .map_err(db_error)?;
        Ok(affected > 0)
    }

    async fn save_if_version(
        &self,
        state: &SagaState,
        expected_version: u64,
    ) -> Result<bool, SagaError> {
        let dialect = self.dialect()?;
        let current_step = i64::try_from(state.current_step)
            .map_err(|_| SagaError::State("saga current_step out of range".into()))?;
        let context = serde_json::to_string(&state.context)
            .map_err(|e| SagaError::State(format!("failed to encode saga context: {e}")))?;
        let next_version = i64::try_from(expected_version + 1)
            .map_err(|_| SagaError::State("saga version out of range".into()))?;
        let sql = format!(
            "UPDATE {INSTANCES} SET status = {}, current_step = {}, context = {}, \
             version = {}, owner = {}, updated_at = {} WHERE saga_id = {} AND version = {}",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
            placeholder(dialect, 3),
            placeholder(dialect, 4),
            placeholder(dialect, 5),
            placeholder(dialect, 6),
            placeholder(dialect, 7),
            placeholder(dialect, 8),
        );
        let params = [
            Value::String(state.status.as_str().into()),
            Value::Number(current_step.into()),
            Value::String(context),
            Value::Number(next_version.into()),
            state.owner.clone().map_or(Value::Null, Value::String),
            Value::String(now()?),
            Value::String(state.saga_id.clone()),
            Value::Number(
                i64::try_from(expected_version)
                    .map_err(|_| SagaError::State("saga version out of range".into()))?
                    .into(),
            ),
        ];
        let affected = self
            .db
            .execute_with(&sql, &params)
            .await
            .map_err(db_error)?;
        Ok(affected > 0)
    }

    async fn claim(
        &self,
        saga_id: &str,
        owner: &str,
        expected_version: u64,
        lease_timeout: Duration,
    ) -> Result<bool, SagaError> {
        let dialect = self.dialect()?;
        let sql = format!(
            "UPDATE {INSTANCES} SET owner = {}, version = version + 1, updated_at = {} \
             WHERE saga_id = {} AND version = {} \
             AND (owner IS NULL OR owner = {} OR updated_at < {})",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
            placeholder(dialect, 3),
            placeholder(dialect, 4),
            placeholder(dialect, 5),
            placeholder(dialect, 6),
        );
        let params = [
            Value::String(owner.to_owned()),
            Value::String(now()?),
            Value::String(saga_id.to_owned()),
            Value::Number(
                i64::try_from(expected_version)
                    .map_err(|_| SagaError::State("saga version out of range".into()))?
                    .into(),
            ),
            Value::String(owner.to_owned()),
            Value::String(cutoff(lease_timeout)),
        ];
        let affected = self
            .db
            .execute_with(&sql, &params)
            .await
            .map_err(db_error)?;
        Ok(affected == 1)
    }

    async fn renew_claim(&self, saga_id: &str, owner: &str) -> Result<bool, SagaError> {
        let dialect = self.dialect()?;
        let sql = format!(
            "UPDATE {INSTANCES} SET updated_at = {} WHERE saga_id = {} AND owner = {}",
            placeholder(dialect, 1),
            placeholder(dialect, 2),
            placeholder(dialect, 3),
        );
        let params = [
            Value::String(now()?),
            Value::String(saga_id.to_owned()),
            Value::String(owner.to_owned()),
        ];
        let affected = self
            .db
            .execute_with(&sql, &params)
            .await
            .map_err(db_error)?;
        Ok(affected > 0)
    }

    async fn step_status(&self, saga_id: &str, step: &str) -> Result<StepStatus, SagaError> {
        let dialect = self.dialect()?;
        let sql = format!(
            "SELECT status FROM {STEPS} WHERE saga_id = {} AND step_name = {}",
            placeholder(dialect, 1),
            placeholder(dialect, 2)
        );
        let rows = self
            .db
            .query_with(
                &sql,
                &[
                    Value::String(saga_id.to_owned()),
                    Value::String(step.to_owned()),
                ],
            )
            .await
            .map_err(db_error)?;
        match rows.first() {
            Some(row) => StepStatus::parse(text(row, "status")?),
            None => Ok(StepStatus::Pending),
        }
    }

    async fn set_step(
        &self,
        saga_id: &str,
        step: &str,
        status: StepStatus,
    ) -> Result<(), SagaError> {
        let dialect = self.dialect()?;
        let sql = match dialect {
            Dialect::MySql => format!(
                "INSERT INTO {STEPS} (saga_id, step_name, status, updated_at) \
                 VALUES (?, ?, ?, ?) AS ecat_new \
                 ON DUPLICATE KEY UPDATE status = ecat_new.status, \
                 updated_at = ecat_new.updated_at"
            ),
            _ => format!(
                "INSERT INTO {STEPS} (saga_id, step_name, status, updated_at) \
                 VALUES ({}, {}, {}, {}) ON CONFLICT(saga_id, step_name) DO UPDATE SET \
                 status = EXCLUDED.status, updated_at = EXCLUDED.updated_at",
                placeholder(dialect, 1),
                placeholder(dialect, 2),
                placeholder(dialect, 3),
                placeholder(dialect, 4),
            ),
        };
        let params = [
            Value::String(saga_id.to_owned()),
            Value::String(step.to_owned()),
            Value::String(status.as_str().into()),
            Value::String(now()?),
        ];
        self.db
            .execute_with(&sql, &params)
            .await
            .map_err(db_error)?;
        Ok(())
    }
}

fn placeholder(dialect: Dialect, n: usize) -> String {
    match dialect {
        Dialect::Postgres => format!("${n}"),
        _ => "?".into(),
    }
}

fn db_error(error: ecat_data::RdbmsError) -> SagaError {
    SagaError::State(error.to_string())
}

/// 固定精度 UTC 时间戳：保证 SQL 字符串比较与时间先后一致。
fn timestamp(at: OffsetDateTime) -> String {
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
        at.year(),
        u8::from(at.month()),
        at.day(),
        at.hour(),
        at.minute(),
        at.second(),
        at.nanosecond()
    )
}

fn now() -> Result<String, SagaError> {
    Ok(timestamp(OffsetDateTime::now_utc()))
}

fn cutoff(lease_timeout: Duration) -> String {
    let lease = time::Duration::try_from(lease_timeout).unwrap_or(time::Duration::ZERO);
    let cutoff = OffsetDateTime::now_utc()
        .checked_sub(lease)
        .unwrap_or(OffsetDateTime::UNIX_EPOCH);
    timestamp(cutoff)
}

fn text<'a>(row: &'a Row, column: &str) -> Result<&'a str, SagaError> {
    row.get(column)
        .and_then(Value::as_str)
        .ok_or_else(|| SagaError::State(format!("saga row missing text column `{column}`")))
}

fn int(row: &Row, column: &str) -> Result<i64, SagaError> {
    row.get(column)
        .and_then(Value::as_i64)
        .ok_or_else(|| SagaError::State(format!("saga row missing integer column `{column}`")))
}
