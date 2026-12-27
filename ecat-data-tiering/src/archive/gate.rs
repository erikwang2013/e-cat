// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! `DROP PARTITION` 前的最终闸门：冷层回读 + 热分区内容校验和逐 chunk 对账。
use ecat_data::{RdbmsClient, Row};
use serde_json::Value;
use tracing::warn;

use crate::archive::ColdSink;
use crate::checksum::rows_checksum;
use crate::state::ArchivePhase;
use crate::{ArchiveStateStore, TieringError};

/// 返回 `true` 才允许 DROP；任何不一致都告警并返回 `false`（安全方向：不删热数据）。
#[allow(clippy::too_many_arguments)]
pub(crate) async fn check_pre_drop(
    hot: &dyn RdbmsClient,
    cold: &dyn ColdSink,
    state: &ArchiveStateStore,
    table: &str,
    id_col: &str,
    partition: &str,
    chunks: u64,
) -> Result<bool, TieringError> {
    let mut archived = Vec::with_capacity(usize::try_from(chunks).unwrap_or(0));
    for n in 0..chunks {
        let Some(st) = state.load(table, partition, n).await? else {
            warn!(
                table,
                partition,
                chunk = n,
                "missing state row before DROP; skipping"
            );
            return Ok(false);
        };
        if st.phase != ArchivePhase::Verified {
            warn!(
                table,
                partition,
                chunk = n,
                phase = st.phase.as_str(),
                "chunk not verified before DROP; skipping"
            );
            return Ok(false);
        }
        let Some(checksum) = st.checksum.clone() else {
            warn!(
                table,
                partition,
                chunk = n,
                "verified chunk has no checksum; skipping DROP"
            );
            return Ok(false);
        };
        // 冷层真实回读：状态是 Verified 也不能只信元数据。
        if !cold.verify_chunk(table, partition, n, &checksum).await? {
            warn!(
                table,
                partition,
                chunk = n,
                "cold verification failed before DROP; skipping DROP PARTITION"
            );
            return Ok(false);
        }
        archived.push((st.low_id, st.high_id, st.rows, checksum));
    }

    let sql = format!("SELECT * FROM `{table}` PARTITION (`{partition}`) ORDER BY `{id_col}`");
    let hot_rows = hot.query_with(&sql, &[]).await?;
    let expected_rows: u64 = archived.iter().map(|(_, _, rows, _)| *rows).sum();
    if hot_rows.len() as u64 != expected_rows {
        warn!(
            table,
            partition,
            archived_rows = expected_rows,
            actual_rows = hot_rows.len(),
            "partition row count changed during archive; skipping DROP PARTITION"
        );
        return Ok(false);
    }

    let mut offset = 0usize;
    for (n, (low_id, high_id, rows, checksum)) in archived.iter().enumerate() {
        let len = usize::try_from(*rows).unwrap_or(usize::MAX);
        let Some(end) = offset.checked_add(len) else {
            return Ok(false);
        };
        let Some(slice) = hot_rows.get(offset..end) else {
            warn!(
                table,
                partition,
                chunk = n,
                "partition rows shorter than archived; skipping"
            );
            return Ok(false);
        };
        let bounds_match = slice
            .first()
            .and_then(|row| row_id(row, id_col))
            .zip(slice.last().and_then(|row| row_id(row, id_col)))
            .is_some_and(|(first, last)| first == *low_id && last == *high_id);
        if !bounds_match {
            warn!(
                table,
                partition,
                chunk = n,
                "hot chunk id bounds changed; skipping DROP"
            );
            return Ok(false);
        }
        let recomputed = rows_checksum(slice, id_col)?;
        if recomputed != *checksum {
            warn!(
                table,
                partition,
                chunk = n,
                "hot partition content changed during archive; skipping DROP PARTITION"
            );
            return Ok(false);
        }
        offset = end;
    }
    Ok(true)
}

fn row_id(row: &Row, id_col: &str) -> Option<i64> {
    row.get(id_col).and_then(Value::as_i64)
}
