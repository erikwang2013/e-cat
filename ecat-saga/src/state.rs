// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! Saga 状态存储：内存实现与 SQL（SQLite/MySQL/PostgreSQL）实现。
//! 所有状态更新都带版本号（乐观并发），执行权通过 `owner` + 租约认领；
//! 执行期间由心跳调用 [`SagaStateStore::renew_claim`] 续租（仅刷新 `updated_at`）。
use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use serde_json::Value;
use time::OffsetDateTime;
use tokio::sync::Mutex;

use crate::saga::SagaError;

mod sql;
pub use sql::SqlSagaStateStore;

/// Saga 生命周期状态。
/// `Running` / `Compensating`（以及旧版本写入的 `Failed`）可通过 `resume` 续跑；
/// `Completed` / `Compensated` 是终态。补偿失败后保持 `Compensating`，以便重试补偿；
/// `Failed` 仅作为历史数据兼容，resume 时同样会重试补偿。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SagaStatus {
    Running,
    Compensating,
    Completed,
    Compensated,
    Failed,
}

impl SagaStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Compensating => "compensating",
            Self::Completed => "completed",
            Self::Compensated => "compensated",
            Self::Failed => "failed",
        }
    }

    fn parse(text: &str) -> Result<Self, SagaError> {
        match text {
            "running" => Ok(Self::Running),
            "compensating" => Ok(Self::Compensating),
            "completed" => Ok(Self::Completed),
            "compensated" => Ok(Self::Compensated),
            "failed" => Ok(Self::Failed),
            other => Err(SagaError::State(format!("unknown saga status `{other}`"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepStatus {
    Pending,
    Done,
    Compensated,
    Failed,
}

impl StepStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Done => "done",
            Self::Compensated => "compensated",
            Self::Failed => "failed",
        }
    }

    fn parse(text: &str) -> Result<Self, SagaError> {
        match text {
            "pending" => Ok(Self::Pending),
            "done" => Ok(Self::Done),
            "compensated" => Ok(Self::Compensated),
            "failed" => Ok(Self::Failed),
            other => Err(SagaError::State(format!("unknown step status `{other}`"))),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct SagaState {
    pub saga_id: String,
    pub status: SagaStatus,
    pub current_step: usize,
    pub context: Value,
    /// 乐观并发版本号：每次 create/claim/save_if_version 递增。
    pub version: u64,
    /// 当前执行者；`None` 表示未被认领。
    pub owner: Option<String>,
}

#[async_trait]
pub trait SagaStateStore: Send + Sync {
    async fn load(&self, saga_id: &str) -> Result<Option<SagaState>, SagaError>;
    /// 插入新状态；已存在返回 `false`。
    async fn create(&self, state: &SagaState) -> Result<bool, SagaError>;
    /// 仅当存储中版本等于 `expected_version` 时写入，并把版本更新为
    /// `expected_version + 1`；否则返回 `false`。
    async fn save_if_version(
        &self,
        state: &SagaState,
        expected_version: u64,
    ) -> Result<bool, SagaError>;
    /// 原子认领执行权：版本匹配且 owner 为空或租约（updated_at）已过期时，
    /// 写入 owner 并把版本 +1。
    async fn claim(
        &self,
        saga_id: &str,
        owner: &str,
        expected_version: u64,
        lease_timeout: Duration,
    ) -> Result<bool, SagaError>;
    /// 续租：仅当当前 owner 匹配时刷新 `updated_at`，绝不改变 `version`
    /// （避免破坏执行中的 `save_if_version` CAS）；返回是否匹配到记录。
    async fn renew_claim(&self, saga_id: &str, owner: &str) -> Result<bool, SagaError>;
    async fn step_status(&self, saga_id: &str, step: &str) -> Result<StepStatus, SagaError>;
    async fn set_step(
        &self,
        saga_id: &str,
        step: &str,
        status: StepStatus,
    ) -> Result<(), SagaError>;
}

/// 进程内状态：测试与单机场景；重启后不保留。
#[derive(Default)]
pub struct MemorySagaStateStore {
    inner: Mutex<Inner>,
}

#[derive(Default)]
struct Inner {
    states: HashMap<String, SagaState>,
    updated_at: HashMap<String, OffsetDateTime>,
    steps: HashMap<(String, String), StepStatus>,
}

impl MemorySagaStateStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl SagaStateStore for MemorySagaStateStore {
    async fn load(&self, saga_id: &str) -> Result<Option<SagaState>, SagaError> {
        Ok(self.inner.lock().await.states.get(saga_id).cloned())
    }

    async fn create(&self, state: &SagaState) -> Result<bool, SagaError> {
        let mut inner = self.inner.lock().await;
        if inner.states.contains_key(&state.saga_id) {
            return Ok(false);
        }
        inner.states.insert(state.saga_id.clone(), state.clone());
        inner
            .updated_at
            .insert(state.saga_id.clone(), OffsetDateTime::now_utc());
        Ok(true)
    }

    async fn save_if_version(
        &self,
        state: &SagaState,
        expected_version: u64,
    ) -> Result<bool, SagaError> {
        let mut inner = self.inner.lock().await;
        let Some(existing) = inner.states.get_mut(&state.saga_id) else {
            return Ok(false);
        };
        if existing.version != expected_version {
            return Ok(false);
        }
        let mut next = state.clone();
        next.version = expected_version + 1;
        *existing = next;
        inner
            .updated_at
            .insert(state.saga_id.clone(), OffsetDateTime::now_utc());
        Ok(true)
    }

    async fn claim(
        &self,
        saga_id: &str,
        owner: &str,
        expected_version: u64,
        lease_timeout: Duration,
    ) -> Result<bool, SagaError> {
        let mut inner = self.inner.lock().await;
        let now = OffsetDateTime::now_utc();
        let lease = time::Duration::try_from(lease_timeout).unwrap_or(time::Duration::ZERO);
        let expired = inner
            .updated_at
            .get(saga_id)
            .is_none_or(|updated| *updated + lease <= now);
        let Some(existing) = inner.states.get_mut(saga_id) else {
            return Ok(false);
        };
        if existing.version != expected_version {
            return Ok(false);
        }
        if let Some(current) = &existing.owner
            && current != owner
            && !expired
        {
            return Ok(false);
        }
        existing.owner = Some(owner.to_owned());
        existing.version = expected_version + 1;
        inner.updated_at.insert(saga_id.to_owned(), now);
        Ok(true)
    }

    async fn renew_claim(&self, saga_id: &str, owner: &str) -> Result<bool, SagaError> {
        let mut inner = self.inner.lock().await;
        let matches = inner
            .states
            .get(saga_id)
            .is_some_and(|state| state.owner.as_deref() == Some(owner));
        if !matches {
            return Ok(false);
        }
        inner
            .updated_at
            .insert(saga_id.to_owned(), OffsetDateTime::now_utc());
        Ok(true)
    }

    async fn step_status(&self, saga_id: &str, step: &str) -> Result<StepStatus, SagaError> {
        Ok(self
            .inner
            .lock()
            .await
            .steps
            .get(&(saga_id.to_owned(), step.to_owned()))
            .copied()
            .unwrap_or(StepStatus::Pending))
    }

    async fn set_step(
        &self,
        saga_id: &str,
        step: &str,
        status: StepStatus,
    ) -> Result<(), SagaError> {
        self.inner
            .lock()
            .await
            .steps
            .insert((saga_id.to_owned(), step.to_owned()), status);
        Ok(())
    }
}
