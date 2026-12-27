// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 已 START 的分布式事务：提交/回滚状态机、租约心跳与固定连接清理。
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ecat_data::RdbmsClient;
use serde_json::Value;
use tokio::task::JoinHandle;

use crate::coordinator::{
    TX_TABLE, XaError, XaParticipant, db_error, dialect_of, placeholder, set_log_on, touch_log,
};

/// 一个已 START 的分布式事务；`commit`/`rollback` 消费它。
/// 被直接 drop（或 commit/rollback future 被取消）时，Drop 会尽力清理：
/// 尚无提交决定则回滚，已有提交决定则只释放固定连接、把分支留给恢复。
pub struct DistributedTx {
    id: String,
    participants: Vec<(String, Arc<dyn XaParticipant>)>,
    db: Arc<dyn RdbmsClient>,
    heartbeat: Option<JoinHandle<()>>,
    commit_decided: Arc<AtomicBool>,
    cleaned: bool,
}

impl DistributedTx {
    pub(crate) fn new(
        id: String,
        participants: Vec<(String, Arc<dyn XaParticipant>)>,
        db: Arc<dyn RdbmsClient>,
        heartbeat: JoinHandle<()>,
    ) -> Self {
        Self {
            id,
            participants,
            db,
            heartbeat: Some(heartbeat),
            commit_decided: Arc::new(AtomicBool::new(false)),
            cleaned: false,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// 在指定参与者的固定 XA 连接上执行一条参数化语句。
    pub async fn execute(
        &self,
        participant: &str,
        sql: &str,
        params: &[Value],
    ) -> Result<u64, XaError> {
        let participant = self
            .participants
            .iter()
            .find(|(name, _)| name == participant)
            .map(|(_, participant)| participant)
            .ok_or_else(|| XaError::UnknownParticipant(participant.to_owned()))?;
        participant.execute(&self.id, sql, params).await
    }

    /// END 全部 → PREPARE 全部 → 写 COMMIT 决策 → COMMIT 全部。
    /// 已 committed 的协调日志直接返回 Ok；COMMIT 中途失败保留 `committing` 供恢复。
    pub async fn commit(mut self) -> Result<(), XaError> {
        match self.status().await {
            Ok(Some(status)) => match status.as_str() {
                "committed" => {
                    self.release_all().await;
                    self.cleaned = true;
                    return Ok(());
                }
                "rolled_back" => {
                    self.release_all().await;
                    self.cleaned = true;
                    return Err(XaError::State(format!(
                        "distributed tx `{}` was rolled back",
                        self.id
                    )));
                }
                _ => {}
            },
            Ok(None) => {}
            Err(error) => {
                // 无法确认日志状态时不能贸然回滚；释放固定连接交给恢复。
                self.release_all().await;
                self.cleaned = true;
                return Err(error);
            }
        }
        self.touch().await;
        for (name, participant) in &self.participants {
            if let Err(error) = participant.xa_end(&self.id).await {
                let original =
                    XaError::State(format!("participant `{name}` XA END failed: {error}"));
                return self.abort(original).await;
            }
        }
        for (name, participant) in &self.participants {
            if let Err(error) = participant.xa_prepare(&self.id).await {
                let original =
                    XaError::State(format!("participant `{name}` XA PREPARE failed: {error}"));
                return self.abort(original).await;
            }
        }
        // 先落 `prepared`：即使写 COMMIT 决策前崩溃，恢复也会按 brief 的
        // crash-after-prepare 语义提交。置位后 Drop 不再回滚。
        self.commit_decided.store(true, Ordering::SeqCst);
        if let Err(error) = self.set_log("prepared", None).await {
            self.release_all().await;
            self.cleaned = true;
            return Err(error);
        }
        if let Err(error) = self.set_log("committing", Some("commit")).await {
            self.release_all().await;
            self.cleaned = true;
            return Err(error);
        }
        for (name, participant) in &self.participants {
            if let Err(error) = participant.xa_commit(&self.id).await {
                // 提交决定已落库：结果交给恢复推进，但必须释放剩余固定连接。
                self.release_all().await;
                self.cleaned = true;
                return Err(XaError::State(format!(
                    "participant `{name}` XA COMMIT failed: {error}"
                )));
            }
        }
        let result = self.set_log("committed", Some("commit")).await;
        self.release_all().await;
        self.cleaned = true;
        result
    }

    /// 全部回滚；已 rolled_back 直接 Ok。
    pub async fn rollback(mut self) -> Result<(), XaError> {
        match self.status().await {
            Ok(Some(status)) => match status.as_str() {
                "rolled_back" => {
                    self.release_all().await;
                    self.cleaned = true;
                    return Ok(());
                }
                "committed" => {
                    self.release_all().await;
                    self.cleaned = true;
                    return Err(XaError::State(format!(
                        "distributed tx `{}` was committed",
                        self.id
                    )));
                }
                _ => {}
            },
            Ok(None) => {}
            Err(error) => {
                self.release_all().await;
                self.cleaned = true;
                return Err(error);
            }
        }
        self.touch().await;
        if let Err(error) = self.set_log("rolling_back", Some("rollback")).await {
            self.release_all().await;
            self.cleaned = true;
            return Err(error);
        }
        for (name, participant) in self.participants.iter().rev() {
            let _ = participant.xa_end(&self.id).await;
            if let Err(error) = participant.xa_rollback(&self.id).await {
                self.release_all().await;
                self.cleaned = true;
                return Err(XaError::State(format!(
                    "participant `{name}` XA ROLLBACK failed: {error}"
                )));
            }
        }
        let result = self.set_log("rolled_back", Some("rollback")).await;
        self.release_all().await;
        self.cleaned = true;
        result
    }

    async fn abort(mut self, original: XaError) -> Result<(), XaError> {
        self.touch().await;
        if let Err(error) = self.set_log("rolling_back", Some("rollback")).await {
            self.release_all().await;
            self.cleaned = true;
            return Err(XaError::State(format!(
                "{original}; rollback state write failed: {error}"
            )));
        }
        for (name, participant) in self.participants.iter().rev() {
            let _ = participant.xa_end(&self.id).await;
            if let Err(error) = participant.xa_rollback(&self.id).await {
                self.release_all().await;
                self.cleaned = true;
                return Err(XaError::State(format!(
                    "{original}; participant `{name}` rollback failed: {error}"
                )));
            }
        }
        let written = self.set_log("rolled_back", Some("rollback")).await;
        self.release_all().await;
        self.cleaned = true;
        match written {
            Ok(()) => Err(original),
            Err(error) => Err(XaError::State(format!(
                "{original}; rollback state write failed: {error}"
            ))),
        }
    }

    async fn status(&self) -> Result<Option<String>, XaError> {
        let dialect = dialect_of(&*self.db)?;
        let sql = format!(
            "SELECT status FROM {TX_TABLE} WHERE id = {}",
            placeholder(dialect, 1)
        );
        let rows = self
            .db
            .query_with(&sql, &[Value::String(self.id.clone())])
            .await
            .map_err(db_error)?;
        Ok(rows
            .first()
            .and_then(|row| row.get("status"))
            .and_then(Value::as_str)
            .map(str::to_owned))
    }

    async fn set_log(&self, status: &str, decision: Option<&str>) -> Result<(), XaError> {
        set_log_on(&*self.db, &self.id, status, decision).await
    }

    async fn touch(&self) {
        if let Err(error) = touch_log(&*self.db, &self.id).await {
            tracing::warn!(tx = %self.id, %error, "2PC log touch failed");
        }
    }

    async fn release_all(&self) {
        release_pins(&self.participants, &self.id).await;
    }
}

impl Drop for DistributedTx {
    fn drop(&mut self) {
        if let Some(handle) = self.heartbeat.take() {
            handle.abort();
        }
        if self.cleaned {
            return;
        }
        self.cleaned = true;
        let id = self.id.clone();
        let participants = self.participants.clone();
        let db = Arc::clone(&self.db);
        let commit_decided = self.commit_decided.load(Ordering::SeqCst);
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(tx = %id, "2PC tx dropped outside tokio runtime; cleanup skipped");
            return;
        };
        handle.spawn(async move {
            if commit_decided {
                release_pins(&participants, &id).await;
            } else {
                tracing::warn!(tx = %id, "2PC tx dropped without commit/rollback; rolling back");
                if let Err(error) = rollback_all(&*db, &id, &participants).await {
                    tracing::warn!(tx = %id, %error, "2PC drop rollback failed");
                }
            }
        });
    }
}

async fn release_pins(participants: &[(String, Arc<dyn XaParticipant>)], id: &str) {
    for (_, participant) in participants {
        participant.xa_release(id).await;
    }
}

/// 清理用回滚：尽力回滚全部分支；任一失败则保留 `rolling_back` 日志供恢复重试。
async fn rollback_all(
    db: &dyn RdbmsClient,
    id: &str,
    participants: &[(String, Arc<dyn XaParticipant>)],
) -> Result<(), XaError> {
    let mut failed = false;
    for (name, participant) in participants.iter().rev() {
        let _ = participant.xa_end(id).await;
        if let Err(error) = participant.xa_rollback(id).await {
            tracing::warn!(tx = %id, participant = %name, %error, "XA rollback failed");
            failed = true;
        }
        participant.xa_release(id).await;
    }
    if failed {
        return Err(XaError::State(format!(
            "distributed tx `{id}` drop rollback incomplete"
        )));
    }
    set_log_on(db, id, "rolled_back", Some("rollback")).await
}
