// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 回填校验：按目标分片聚合源/目标行数与 XOR checksum（与顺序无关）。
use std::collections::{BTreeMap, BTreeSet};

use super::backfill::{row_checksum, row_value};
use super::*;

impl ShardMigrator {
    /// 校验所有搬移；任一组不一致即报错且不把该组标为 `verified`。
    pub async fn verify(&self) -> Result<(), ShardError> {
        // 旧版本可能已按 base64 文本回填过；先拒绝有二进制列的源表。
        self.preflight_schema().await?;
        let guard = self.acquire_fence().await?;
        let outcome = self.verify_inner(guard.as_ref()).await;
        let released = self.release_fence(guard.as_ref()).await;
        outcome?;
        released?;
        Ok(())
    }

    async fn verify_inner(&self, guard: Option<&FenceGuard>) -> Result<(), ShardError> {
        self.check_fence(guard).await?;
        let mut groups: BTreeMap<(String, String), Vec<&ShardMove>> = BTreeMap::new();
        for mv in &self.plan.moves {
            groups
                .entry((mv.table.clone(), mv.to.clone()))
                .or_default()
                .push(mv);
        }

        let mut transitions = Vec::new();
        for ((table_name, target_shard), moves) in groups {
            let table = self.new_catalog.table(&table_name)?;
            let mut jobs = Vec::with_capacity(moves.len());
            let mut job_rows = 0u64;
            let mut job_checksum = 0u64;
            let mut all_settled = true;
            for mv in &moves {
                let job = self.load_job(&move_id(mv)).await?.ok_or_else(|| {
                    ShardError::Config(format!(
                        "migration job for {} {}→{} is missing; run backfill first",
                        mv.table, mv.from, mv.to
                    ))
                })?;
                if !matches!(job.phase, Phase::Done | Phase::RolledBack) {
                    all_settled = false;
                }
                job_rows = job_rows.saturating_add(job.rows);
                job_checksum ^= job.checksum;
                jobs.push(job);
            }
            if all_settled {
                continue;
            }

            let mut source_rows = 0u64;
            let mut source_checksum = 0u64;
            for mv in &moves {
                let source = self.client(&mv.from)?;
                let (rows, checksum) = self.scan_move_stats(&source, table, mv, guard).await?;
                source_rows = source_rows.saturating_add(rows);
                source_checksum ^= checksum;
            }
            let target = self.client(&target_shard)?;
            let (target_rows, target_checksum) = self
                .scan_target_stats(&target, table, &target_shard, &moves, guard)
                .await?;

            if source_rows != job_rows || source_checksum != job_checksum {
                return Err(ShardError::Config(format!(
                    "backfill incomplete for table `{table_name}` target `{target_shard}`: \
                     source {source_rows}/{:016x}, job {job_rows}/{:016x}",
                    source_checksum, job_checksum
                )));
            }
            if source_rows != target_rows || source_checksum != target_checksum {
                return Err(ShardError::Config(format!(
                    "verify mismatch for table `{table_name}` target `{target_shard}`: \
                     source {source_rows}/{:016x}, target {target_rows}/{:016x}",
                    source_checksum, target_checksum
                )));
            }

            for (mv, job) in moves.iter().zip(jobs) {
                if matches!(job.phase, Phase::Done | Phase::RolledBack) {
                    continue;
                }
                transitions.push((move_id(mv), job.phase));
            }
        }

        // 被复用的源分片（即便不是任何 move 的目标）同样不能残留越界行。
        let mut scanned_sources = BTreeSet::new();
        for mv in &self.plan.moves {
            let table = self.new_catalog.table(&mv.table)?;
            if !table.shards.iter().any(|shard| shard.name == mv.from)
                || !scanned_sources.insert((mv.table.clone(), mv.from.clone()))
            {
                continue;
            }
            let client = self.client(&mv.from)?;
            self.ensure_shard_in_scope(&client, table, &mv.from, guard)
                .await?;
        }

        self.check_fence(guard).await?;
        for (id, expected) in transitions {
            self.transition_job(&id, expected, Phase::Verified).await?;
        }
        Ok(())
    }

    /// 拒绝分片里按新拓扑应路由到别的分片的行（待清理源行除外）。
    async fn ensure_shard_in_scope(
        &self,
        client: &Arc<dyn RdbmsClient>,
        table: &ShardTable,
        shard: &str,
        guard: Option<&FenceGuard>,
    ) -> Result<(), ShardError> {
        let mut cursor = None;
        loop {
            self.check_fence(guard).await?;
            let batch = self
                .scan_chunk(client, table, None, cursor.as_ref())
                .await?;
            let Some(last) = batch.last() else {
                break;
            };
            for row in &batch {
                let key = row_value(row, &table.key)?;
                let route = self.new_catalog.shard_for(&table.name, key)?;
                let route_name = &table.shards[route].name;
                if route_name != shard && !self.is_pending_source_row(table, shard, row)? {
                    return Err(ShardError::Config(format!(
                        "out-of-scope row in table `{}` shard `{shard}`: \
                         key routes to `{route_name}` under the new topology",
                        table.name
                    )));
                }
            }
            cursor = Some(row_value(last, &table.pk)?.clone());
        }
        Ok(())
    }

    /// 源侧：SQL 区间（若有）+ 新拓扑路由过滤。
    async fn scan_move_stats(
        &self,
        client: &Arc<dyn RdbmsClient>,
        table: &ShardTable,
        mv: &ShardMove,
        guard: Option<&FenceGuard>,
    ) -> Result<(u64, u64), ShardError> {
        let mut cursor = None;
        let mut rows = 0u64;
        let mut checksum = 0u64;
        loop {
            self.check_fence(guard).await?;
            let batch = self
                .scan_chunk(client, table, mv.key_range, cursor.as_ref())
                .await?;
            let Some(last) = batch.last() else {
                break;
            };
            for row in &batch {
                if !self.routes_to(mv, row)? {
                    continue;
                }
                rows = rows.saturating_add(1);
                checksum ^= row_checksum(row)?;
            }
            cursor = Some(row_value(last, &table.pk)?.clone());
        }
        Ok((rows, checksum))
    }

    /// 目标侧：不带 SQL 区间扫全分片，逐行判断是否落在任一 move 的范围内。
    /// 同时拒绝「属于目标分片但按新拓扑应路由到别的分片」的越界行（陈旧数据）；
    /// 只有尚未清理的源侧待搬移行（由 `from` 为当前分片的 move 覆盖）才放行。
    async fn scan_target_stats(
        &self,
        client: &Arc<dyn RdbmsClient>,
        table: &ShardTable,
        target_shard: &str,
        moves: &[&ShardMove],
        guard: Option<&FenceGuard>,
    ) -> Result<(u64, u64), ShardError> {
        let new_table = self.new_catalog.table(&table.name)?;
        let mut cursor = None;
        let mut rows = 0u64;
        let mut checksum = 0u64;
        loop {
            self.check_fence(guard).await?;
            let batch = self
                .scan_chunk(client, table, None, cursor.as_ref())
                .await?;
            let Some(last) = batch.last() else {
                break;
            };
            for row in &batch {
                let key = row_value(row, &table.key)?;
                let route = self.new_catalog.shard_for(&table.name, key)?;
                let route_name = &new_table.shards[route].name;
                if route_name != target_shard {
                    if self.is_pending_source_row(table, target_shard, row)? {
                        continue;
                    }
                    return Err(ShardError::Config(format!(
                        "out-of-scope row in table `{}` shard `{target_shard}`: \
                         key routes to `{route_name}` under the new topology",
                        table.name
                    )));
                }
                if !self.row_in_any_scope(table, moves, row)? {
                    continue;
                }
                rows = rows.saturating_add(1);
                checksum ^= row_checksum(row)?;
            }
            cursor = Some(row_value(last, &table.pk)?.clone());
        }
        Ok((rows, checksum))
    }

    fn row_in_move_scope(
        &self,
        table: &ShardTable,
        mv: &ShardMove,
        row: &Row,
    ) -> Result<bool, ShardError> {
        match mv.key_range {
            None => self.routes_to(mv, row),
            Some(range) => {
                let key = row_value(row, &table.key)?.as_i64().ok_or_else(|| {
                    ShardError::Database(format!(
                        "range migration key in `{}` is not an integer",
                        mv.table
                    ))
                })?;
                Ok(range.low.is_none_or(|low| key >= low)
                    && range.high.is_none_or(|high| key < high))
            }
        }
    }

    /// 该行是否属于「从 `shard` 搬出、等待 cutover 后清理」的源侧行。
    fn is_pending_source_row(
        &self,
        table: &ShardTable,
        shard: &str,
        row: &Row,
    ) -> Result<bool, ShardError> {
        for mv in &self.plan.moves {
            if mv.table != table.name || mv.from != shard {
                continue;
            }
            if self.row_in_move_scope(table, mv, row)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn row_in_any_scope(
        &self,
        table: &ShardTable,
        moves: &[&ShardMove],
        row: &Row,
    ) -> Result<bool, ShardError> {
        for mv in moves {
            if self.row_in_move_scope(table, mv, row)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
