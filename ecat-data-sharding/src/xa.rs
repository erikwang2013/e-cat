// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 跨分片 XA 事务辅助（feature `2pc`）：按分片键把分支收敛到目标分片，
//! 并在 `execute_for_key` 上应用该分片的物理表名改写。
//!
//! 前置条件（调用方负责）：
//! - **数据库**：只有 MySQL / PostgreSQL 支持 XA；每个分片用
//!   `ecat_data_2pc::SqlxXaParticipant::new(&SqlxClient)` 构造固定连接的参与者
//!   （`ecat-data-sqlx` 由 2pc crate 的 `sqlx` feature 引入，sharding 本身
//!   只依赖通用 `XaParticipant` / `TwoPhaseCoordinator` / `DistributedTx`）；
//!   本 crate 的 dev-dependency 里 `ecat-data-2pc` 关闭了 `sqlx`。
//! - **协调日志库**：`TwoPhaseCoordinator::new(db, registry)` 的 `db` 提供
//!   `distributed_tx` 协调日志（MySQL/PG/SQLite 均可，建议独立于业务分片）。
//! - **参与者映射**：`participants` 的键必须等于目录中的 `ShardEndpoint.name`，
//!   其值必须连接到该分片对应数据库（与路由器给该分片的 `RdbmsClient` 同一
//!   DB）；同时必须已注册进 coordinator 的 registry（`begin` 会校验）。
//! - **分支集合**：`begin_xa` 只对 `keys` 命中的**去重后**目标分片开启分支，
//!   空 `keys`、Null key、未知表、缺参与者都在任何 `XA START` 前拒绝；
//!   `execute_for_key` 的 key 若路由到未开分支的分片同样拒绝。
//!
//! 物理表覆盖与 [`crate::KeyedClient`] 共用保守改写器：不是完整 SQL 解析器，
//! 与逻辑表名同名的列/别名也会被改写。`ShardRouter` 目录在 `begin_xa` 时
//! 取快照；事务存续期间的热更新不影响本次映射。
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use ecat_data_2pc::{DistributedTx, TwoPhaseCoordinator, XaError, XaParticipant};
use serde_json::Value;

#[cfg(test)]
mod tests;

use crate::catalog::{ShardCatalog, ShardError};
use crate::rewrite::rewrite_table;
use crate::router::ShardRouter;

/// XA 事务辅助的错误：分片校验（表/key/参与者/改写）或 2PC 状态机错误。
#[derive(Debug, thiserror::Error)]
pub enum ShardXaError {
    #[error(transparent)]
    Shard(#[from] ShardError),
    #[error(transparent)]
    Xa(#[from] XaError),
}

/// 绑定到一组分片分支的分布式事务包装。
pub struct ShardXaTx {
    tx: DistributedTx,
    catalog: ShardCatalog,
    table: String,
    branches: HashSet<String>,
}

impl std::fmt::Debug for ShardXaTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardXaTx")
            .field("id", &self.tx.id())
            .field("table", &self.table)
            .field("branches", &self.branches)
            .finish()
    }
}

impl ShardRouter {
    /// 对 `table` 上 `keys` 命中的不重复目标分片开启 XA 分支。
    ///
    /// 需要 `participants` 为每个目标分片提供参与者，且这些分片名已注册进
    /// `coordinator`；重复 key 命中同一分片时只开一个分支。
    pub async fn begin_xa(
        &self,
        coordinator: &TwoPhaseCoordinator,
        participants: &HashMap<String, Arc<dyn XaParticipant>>,
        table: &str,
        keys: &[Value],
    ) -> Result<ShardXaTx, ShardXaError> {
        if keys.is_empty() {
            return Err(
                ShardError::Config("begin_xa requires at least one shard key".to_owned()).into(),
            );
        }
        let catalog = self.catalog();
        let shard_table = catalog.table(table)?;
        let mut targets = HashSet::new();
        for key in keys {
            let index = catalog.shard_for(table, key)?;
            targets.insert(shard_table.shards[index].name.clone());
        }

        // 按目录分片顺序构造分支，去重后每个目标分片恰好一个分支。
        let mut branches: Vec<(String, Arc<dyn XaParticipant>)> = Vec::with_capacity(targets.len());
        for shard in &shard_table.shards {
            if !targets.contains(&shard.name) {
                continue;
            }
            let participant = participants.get(&shard.name).cloned().ok_or_else(|| {
                ShardError::Config(format!(
                    "begin_xa: table `{table}` targets shard `{}` but no XA participant was \
                     supplied for it",
                    shard.name
                ))
            })?;
            branches.push((shard.name.clone(), participant));
        }
        let begin_refs: Vec<(&str, Arc<dyn XaParticipant>)> = branches
            .iter()
            .map(|(name, participant)| (name.as_str(), Arc::clone(participant)))
            .collect();
        // `begin` 校验参与者已注册、无重复分支；随后写入协调日志并 START。
        let tx = coordinator.begin(&begin_refs).await?;
        drop(begin_refs);
        let branches = branches.into_iter().map(|(name, _)| name).collect();
        Ok(ShardXaTx {
            tx,
            catalog,
            table: table.to_owned(),
            branches,
        })
    }
}

impl ShardXaTx {
    /// 底层分布式事务 XID。
    pub fn id(&self) -> &str {
        self.tx.id()
    }

    /// 在 `key` 命中的分片分支上执行一条参数化语句，SQL 按该分片的
    /// `physical_table` 改写。`table` 必须等于 `begin_xa` 绑定的表。
    pub async fn execute_for_key(
        &self,
        table: &str,
        key: &Value,
        sql: &str,
        params: &[Value],
    ) -> Result<u64, ShardXaError> {
        if table != self.table {
            return Err(ShardError::Config(format!(
                "XA transaction is bound to table `{}`, not `{table}`",
                self.table
            ))
            .into());
        }
        let index = self.catalog.shard_for(&self.table, key)?;
        let shard = &self.catalog.table(&self.table)?.shards[index];
        if !self.branches.contains(&shard.name) {
            return Err(ShardError::Config(format!(
                "XA transaction has no branch for shard `{}` (key routes outside the declared keys)",
                shard.name
            ))
            .into());
        }
        let rewritten = match shard
            .physical_table
            .as_deref()
            .filter(|physical| *physical != self.table)
        {
            Some(physical) => Some(rewrite_table(sql, &self.table, physical).map_err(|error| {
                ShardError::Config(format!(
                    "XA SQL rewrite failed for table `{}` shard `{}`: {error}",
                    self.table, shard.name
                ))
            })?),
            None => None,
        };
        let sql = rewritten.as_deref().unwrap_or(sql);
        self.tx
            .execute(&shard.name, sql, params)
            .await
            .map_err(Into::into)
    }

    /// 结束全部分支并提交。
    pub async fn commit(self) -> Result<(), ShardXaError> {
        self.tx.commit().await.map_err(Into::into)
    }

    /// 回滚全部分支。
    pub async fn rollback(self) -> Result<(), ShardXaError> {
        self.tx.rollback().await.map_err(Into::into)
    }
}
