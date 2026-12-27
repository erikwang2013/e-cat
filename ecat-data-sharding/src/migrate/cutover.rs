// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 切流与回滚：切流后清理被复用源分片里的陈旧行；回滚把已清理的行拷回旧源分片再切回旧拓扑。
use super::backfill::row_value;
use super::*;
use crate::ShardRouter;

impl ShardMigrator {
    /// 全部 move 已 `verified`（`cutover`/`done` 可续跑）才 reload 新拓扑，
    /// 随后清理被复用源分片里不再属于该分片的陈旧行。
    pub async fn cutover(
        &self,
        router: &ShardRouter,
        new_catalog: ShardCatalog,
    ) -> Result<(), ShardError> {
        // 二进制列无法安全搬移，切流前再挡一次（防止绕过 backfill/verify 的旧状态）。
        self.preflight_schema().await?;
        if new_catalog != self.new_catalog {
            return Err(ShardError::Config(
                "cutover catalog does not match the migrator's verified new catalog".into(),
            ));
        }
        let guard = self.acquire_fence().await?;
        let outcome = self.cutover_inner(router, guard.as_ref()).await;
        let released = self.release_fence(guard.as_ref()).await;
        outcome?;
        released?;
        Ok(())
    }

    async fn cutover_inner(
        &self,
        router: &ShardRouter,
        guard: Option<&FenceGuard>,
    ) -> Result<(), ShardError> {
        self.check_fence(guard).await?;
        let mut jobs = Vec::with_capacity(self.plan.moves.len());
        for mv in &self.plan.moves {
            let job = self.load_job(&move_id(mv)).await?.ok_or_else(|| {
                ShardError::Config(format!(
                    "migration job for {} {}→{} is missing",
                    mv.table, mv.from, mv.to
                ))
            })?;
            if !matches!(job.phase, Phase::Verified | Phase::Cutover | Phase::Done) {
                return Err(ShardError::Config(format!(
                    "migration job for {} {}→{} is not verified (phase `{}`)",
                    mv.table,
                    mv.from,
                    mv.to,
                    job.phase.as_str()
                )));
            }
            jobs.push((mv, job));
        }
        self.check_fence(guard).await?;
        router.reload(self.new_catalog.clone())?;
        // 切流后标记进入 cutover 阶段：此后崩溃/回滚可判断清理可能已发生。
        for (mv, job) in &jobs {
            if job.phase == Phase::Verified {
                self.transition_job(&move_id(mv), Phase::Verified, Phase::Cutover)
                    .await?;
            }
        }
        self.cleanup_stale_rows(guard).await?;
        self.check_fence(guard).await?;
        for (mv, job) in &jobs {
            if matches!(job.phase, Phase::Verified | Phase::Cutover) {
                self.transition_job(&move_id(mv), Phase::Cutover, Phase::Done)
                    .await?;
            }
        }
        Ok(())
    }

    /// 切回旧拓扑并标记 `rolled_back`；被清理过的源分片行先从目标分片恢复。
    pub async fn rollback(&self, router: &ShardRouter) -> Result<(), ShardError> {
        self.preflight_schema().await?;
        let guard = self.acquire_fence().await?;
        let outcome = self.rollback_inner(router, guard.as_ref()).await;
        let released = self.release_fence(guard.as_ref()).await;
        outcome?;
        released?;
        Ok(())
    }

    async fn rollback_inner(
        &self,
        router: &ShardRouter,
        guard: Option<&FenceGuard>,
    ) -> Result<(), ShardError> {
        self.check_fence(guard).await?;
        let mut jobs = Vec::with_capacity(self.plan.moves.len());
        for mv in &self.plan.moves {
            jobs.push((mv, self.load_job(&move_id(mv)).await?));
        }
        for (mv, job) in &jobs {
            if job
                .as_ref()
                .is_some_and(|job| matches!(job.phase, Phase::Cutover | Phase::Done))
            {
                self.restore_cleaned_rows(mv, guard).await?;
            }
        }
        self.check_fence(guard).await?;
        router.reload(self.old_catalog.clone())?;
        for (mv, job) in &jobs {
            if let Some(job) = job
                && job.phase != Phase::RolledBack
            {
                self.transition_job(&move_id(mv), job.phase, Phase::RolledBack)
                    .await?;
            }
        }
        Ok(())
    }

    /// 删除被新拓扑复用的源分片里不再路由到该分片的行（区间删除 / 主键批量删除）。
    async fn cleanup_stale_rows(&self, guard: Option<&FenceGuard>) -> Result<(), ShardError> {
        for mv in &self.plan.moves {
            if mv.from == mv.to {
                continue;
            }
            let table = self.new_catalog.table(&mv.table)?;
            if !table.shards.iter().any(|shard| shard.name == mv.from) {
                continue;
            }
            let source = self.client(&mv.from)?;
            if source.dialect() == Dialect::Mssql {
                return Err(ShardError::UnsupportedDialect);
            }
            self.check_fence(guard).await?;
            match mv.key_range {
                Some(range) => {
                    let dialect = source.dialect();
                    let mut params = Vec::new();
                    let mut clauses = Vec::new();
                    if let Some(low) = range.low {
                        let placeholder = bind(&mut params, dialect, Value::Number(low.into()));
                        clauses.push(format!("{} >= {placeholder}", table.key));
                    }
                    if let Some(high) = range.high {
                        let placeholder = bind(&mut params, dialect, Value::Number(high.into()));
                        clauses.push(format!("{} < {placeholder}", table.key));
                    }
                    let where_sql = if clauses.is_empty() {
                        "1 = 1".to_owned()
                    } else {
                        clauses.join(" AND ")
                    };
                    let sql = format!("DELETE FROM {} WHERE {where_sql}", table.name);
                    source.execute_with(&sql, &params).await?;
                }
                None => {
                    let mut cursor = None;
                    loop {
                        self.check_fence(guard).await?;
                        let batch = self
                            .scan_chunk(&source, table, None, cursor.as_ref())
                            .await?;
                        let Some(last) = batch.last() else {
                            break;
                        };
                        let mut pks = Vec::new();
                        for row in &batch {
                            if self.routes_to(mv, row)? {
                                pks.push(row_value(row, &table.pk)?.clone());
                            }
                        }
                        if !pks.is_empty() {
                            let dialect = source.dialect();
                            let placeholders = (1..=pks.len())
                                .map(|n| placeholder(dialect, n))
                                .collect::<Vec<_>>()
                                .join(", ");
                            let sql = format!(
                                "DELETE FROM {} WHERE {} IN ({placeholders})",
                                table.name, table.pk
                            );
                            source.execute_with(&sql, &pks).await?;
                        }
                        cursor = Some(row_value(last, &table.pk)?.clone());
                    }
                }
            }
        }
        Ok(())
    }

    /// 回滚前把被 `cleanup_stale_rows` 删除的行从新分片拷回旧源分片。
    async fn restore_cleaned_rows(
        &self,
        mv: &ShardMove,
        guard: Option<&FenceGuard>,
    ) -> Result<(), ShardError> {
        if mv.from == mv.to {
            return Ok(());
        }
        let new_table = self.new_catalog.table(&mv.table)?;
        if !new_table.shards.iter().any(|shard| shard.name == mv.from) {
            return Ok(());
        }
        let old_table = self.old_catalog.table(&mv.table)?;
        let source = self.client(&mv.from)?;
        let target = self.client(&mv.to)?;
        let mut cursor = None;
        loop {
            self.check_fence(guard).await?;
            let batch = self
                .scan_chunk(&target, new_table, mv.key_range, cursor.as_ref())
                .await?;
            let Some(last) = batch.last() else {
                break;
            };
            for row in &batch {
                let restore = match mv.key_range {
                    Some(_) => true,
                    None => {
                        if !self.routes_to(mv, row)? {
                            false
                        } else {
                            let key = row_value(row, &old_table.key)?;
                            let index = self.old_catalog.shard_for(&mv.table, key)?;
                            old_table.shards[index].name == mv.from
                        }
                    }
                };
                if restore {
                    self.upsert_row(&source, mv, row).await?;
                }
            }
            cursor = Some(row_value(last, &new_table.pk)?.clone());
        }
        Ok(())
    }
}
