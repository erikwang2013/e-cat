// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! Saga 执行：顺序执行步骤，失败逆序补偿；状态每步落库，可 resume。
//! 状态更新使用乐观并发（版本号 + owner 租约），同一 saga 同时只有一个执行者。
//! 执行期间后台心跳按 `lease_timeout / 3` 续租（只刷新 updated_at，不推进版本号），
//! 长步骤或补偿超过 lease_timeout 也不会被并发 resume 抢占。
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::state::{SagaState, SagaStateStore, SagaStatus, StepStatus};

const DEFAULT_LEASE: Duration = Duration::from_secs(300);

#[async_trait]
pub trait SagaStep: Send + Sync {
    fn name(&self) -> &str;
    async fn execute(&self, ctx: &mut SagaContext) -> Result<(), SagaError>;
    async fn compensate(&self, ctx: &mut SagaContext) -> Result<(), SagaError>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SagaContext {
    pub saga_id: String,
    pub idempotency_key: String,
    pub data: Value,
}

#[derive(Debug, thiserror::Error)]
pub enum SagaError {
    #[error("saga step `{step}` failed: {message}")]
    StepFailed { step: String, message: String },
    #[error("saga compensation `{step}` failed: {message}")]
    CompensationFailed { step: String, message: String },
    #[error("saga `{saga_id}` not found")]
    NotFound { saga_id: String },
    #[error("saga `{saga_id}` is {status:?}; manual intervention required")]
    InvalidState { saga_id: String, status: SagaStatus },
    #[error("duplicate saga step name `{name}`")]
    DuplicateStep { name: String },
    #[error("saga `{saga_id}` is owned by `{owner}`")]
    Conflict { saga_id: String, owner: String },
    #[error("saga `{saga_id}` state was modified concurrently; refusing to overwrite")]
    ConcurrentModification { saga_id: String },
    #[error("saga state: {0}")]
    State(String),
    #[error("saga context: {0}")]
    Context(String),
}

/// 步骤 + 状态存储。步骤和补偿都必须是幂等的。
pub struct Saga {
    steps: Vec<Arc<dyn SagaStep>>,
    store: Arc<dyn SagaStateStore>,
    lease_timeout: Duration,
}

impl Saga {
    pub fn new(steps: Vec<Arc<dyn SagaStep>>, store: Arc<dyn SagaStateStore>) -> Self {
        Self {
            steps,
            store,
            lease_timeout: DEFAULT_LEASE,
        }
    }

    /// 执行权租约超时：持有者在超过该时间未续租且未落库更新后，resume 可接管。
    /// 执行期间会自动续租（间隔 `lease_timeout / 3`，最小 1ms）；为 0 时禁用续租。
    pub fn with_lease_timeout(mut self, lease_timeout: Duration) -> Self {
        self.lease_timeout = lease_timeout;
        self
    }

    /// 首次运行；已处于终态时幂等返回 Ok，未完成则从持久化状态续跑。
    pub async fn run(&self, saga_id: &str, mut ctx: SagaContext) -> Result<(), SagaError> {
        self.validate_steps()?;
        ctx.saga_id = saga_id.to_owned();
        let owner = new_owner();
        if let Some(state) = self.store.load(saga_id).await? {
            return self.continue_state(state, &owner).await;
        }
        let state = SagaState {
            saga_id: saga_id.to_owned(),
            status: SagaStatus::Running,
            current_step: 0,
            context: encode_context(&ctx)?,
            version: 0,
            owner: Some(owner.clone()),
        };
        if !self.store.create(&state).await? {
            // 并发 run 已创建：读取现有状态，由 owner/版本 CAS 决定冲突或幂等返回。
            let existing = self
                .store
                .load(saga_id)
                .await?
                .ok_or_else(|| SagaError::State(format!("saga `{saga_id}` vanished")))?;
            return self.continue_state(existing, &owner).await;
        }
        let _lease = self.start_heartbeat(saga_id, &owner);
        self.forward(state, ctx).await
    }

    /// 从持久化状态续跑；终态直接返回，`Compensating`/`Failed` 重试补偿。
    pub async fn resume(&self, saga_id: &str) -> Result<(), SagaError> {
        self.validate_steps()?;
        let state = self
            .store
            .load(saga_id)
            .await?
            .ok_or_else(|| SagaError::NotFound {
                saga_id: saga_id.to_owned(),
            })?;
        let owner = new_owner();
        self.continue_state(state, &owner).await
    }

    async fn continue_state(&self, mut state: SagaState, owner: &str) -> Result<(), SagaError> {
        if state.current_step > self.steps.len() {
            return Err(SagaError::State(format!(
                "saga `{}` current_step {} exceeds {} steps",
                state.saga_id,
                state.current_step,
                self.steps.len()
            )));
        }
        if matches!(
            state.status,
            SagaStatus::Completed | SagaStatus::Compensated
        ) {
            return Ok(());
        }
        let expected = state.version;
        if !self
            .store
            .claim(&state.saga_id, owner, expected, self.lease_timeout)
            .await?
        {
            return Err(match state.owner.clone() {
                Some(owner) => SagaError::Conflict {
                    saga_id: state.saga_id.clone(),
                    owner,
                },
                None => SagaError::ConcurrentModification {
                    saga_id: state.saga_id.clone(),
                },
            });
        }
        state.version = expected + 1;
        state.owner = Some(owner.to_owned());
        let _lease = self.start_heartbeat(&state.saga_id, owner);
        match state.status {
            // Failed 是旧版本补偿失败写入的状态，同样按补偿重试处理。
            SagaStatus::Compensating | SagaStatus::Failed => {
                let ctx = decode_context(&state)?;
                let before = state.current_step;
                self.compensate(state, ctx, before, None).await
            }
            SagaStatus::Running => {
                let ctx = decode_context(&state)?;
                self.forward(state, ctx).await
            }
            SagaStatus::Completed | SagaStatus::Compensated => unreachable!(),
        }
    }

    /// 启动后台续租任务；返回的 guard 在 Drop 时中止任务（覆盖 Ok/Err/panic/取消）。
    fn start_heartbeat(&self, saga_id: &str, owner: &str) -> LeaseGuard {
        if self.lease_timeout.is_zero() {
            return LeaseGuard(None);
        }
        let period = (self.lease_timeout / 3).max(Duration::from_millis(1));
        let store = self.store.clone();
        let saga_id = saga_id.to_owned();
        let owner = owner.to_owned();
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ticker.tick().await; // 跳过立即触发的首个 tick
            loop {
                ticker.tick().await;
                match store.renew_claim(&saga_id, &owner).await {
                    Ok(true) => {}
                    Ok(false) => {
                        tracing::warn!(
                            saga_id = %saga_id,
                            owner = %owner,
                            "saga lease lost; stopping renewal"
                        );
                        break;
                    }
                    Err(error) => {
                        tracing::warn!(
                            saga_id = %saga_id,
                            owner = %owner,
                            error = %error,
                            "saga lease renewal failed; stopping renewal"
                        );
                        break;
                    }
                }
            }
        });
        LeaseGuard(Some(handle))
    }

    async fn forward(&self, mut state: SagaState, mut ctx: SagaContext) -> Result<(), SagaError> {
        for index in state.current_step..self.steps.len() {
            let step = &self.steps[index];
            if self.store.step_status(&state.saga_id, step.name()).await? == StepStatus::Done {
                continue;
            }
            match step.execute(&mut ctx).await {
                Ok(()) => {
                    self.store
                        .set_step(&state.saga_id, step.name(), StepStatus::Done)
                        .await?;
                    state.current_step = index + 1;
                    state.context = encode_context(&ctx)?;
                    self.save_state(&mut state).await?;
                }
                Err(error) => {
                    self.store
                        .set_step(&state.saga_id, step.name(), StepStatus::Failed)
                        .await?;
                    state.status = SagaStatus::Compensating;
                    state.context = encode_context(&ctx)?;
                    self.save_state(&mut state).await?;
                    let cause = SagaError::StepFailed {
                        step: step.name().to_owned(),
                        message: error.to_string(),
                    };
                    return self.compensate(state, ctx, index, Some(cause)).await;
                }
            }
        }
        state.status = SagaStatus::Completed;
        state.owner = None;
        state.context = encode_context(&ctx)?;
        self.save_state(&mut state).await?;
        Ok(())
    }

    /// 逆序补偿 `0..before` 中状态为 Done 的步骤；补偿失败时保持
    /// `Compensating` 并释放 owner，resume 会重试失败的补偿步骤。
    async fn compensate(
        &self,
        mut state: SagaState,
        mut ctx: SagaContext,
        before: usize,
        cause: Option<SagaError>,
    ) -> Result<(), SagaError> {
        for index in (0..before.min(self.steps.len())).rev() {
            let step = &self.steps[index];
            if self.store.step_status(&state.saga_id, step.name()).await? != StepStatus::Done {
                continue;
            }
            if let Err(error) = step.compensate(&mut ctx).await {
                tracing::error!(
                    saga_id = %state.saga_id,
                    step = step.name(),
                    error = %error,
                    "saga compensation failed; resume can retry"
                );
                state.status = SagaStatus::Compensating;
                state.owner = None;
                state.context = encode_context(&ctx)?;
                self.save_state(&mut state).await?;
                return Err(SagaError::CompensationFailed {
                    step: step.name().to_owned(),
                    message: error.to_string(),
                });
            }
            self.store
                .set_step(&state.saga_id, step.name(), StepStatus::Compensated)
                .await?;
            state.context = encode_context(&ctx)?;
            self.save_state(&mut state).await?;
        }
        state.status = SagaStatus::Compensated;
        state.owner = None;
        state.context = encode_context(&ctx)?;
        self.save_state(&mut state).await?;
        match cause {
            Some(cause) => Err(cause),
            None => Ok(()),
        }
    }

    async fn save_state(&self, state: &mut SagaState) -> Result<(), SagaError> {
        let expected = state.version;
        if !self.store.save_if_version(state, expected).await? {
            return Err(SagaError::ConcurrentModification {
                saga_id: state.saga_id.clone(),
            });
        }
        state.version = expected + 1;
        Ok(())
    }

    fn validate_steps(&self) -> Result<(), SagaError> {
        let mut seen = std::collections::HashSet::new();
        for step in &self.steps {
            if !seen.insert(step.name()) {
                return Err(SagaError::DuplicateStep {
                    name: step.name().to_owned(),
                });
            }
        }
        Ok(())
    }
}

/// 心跳任务的生命周期守卫：无论正常返回、错误、panic 还是外层 future 被取消，
/// Drop 都会中止后台续租任务。
struct LeaseGuard(Option<tokio::task::JoinHandle<()>>);

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if let Some(handle) = &self.0 {
            handle.abort();
        }
    }
}

fn new_owner() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "{}-{nanos}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

fn encode_context(ctx: &SagaContext) -> Result<Value, SagaError> {
    serde_json::to_value(ctx)
        .map_err(|e| SagaError::Context(format!("failed to encode saga context: {e}")))
}

fn decode_context(state: &SagaState) -> Result<SagaContext, SagaError> {
    serde_json::from_value(state.context.clone())
        .map_err(|e| SagaError::Context(format!("failed to decode saga context: {e}")))
}

#[cfg(test)]
mod tests;
