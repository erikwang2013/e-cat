// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! ClickHouse 冷层 sink：规范化 NDJSON 的 SHA-256、`ecat_tier_checksums` 元数据、抽样/全量回读。
//!
//! 校验和是规范化 NDJSON 的 SHA-256：按主键排序、列名按字典序、逐行
//! `serde_json::to_string`。这样热库 `SELECT *` 的列序与 ClickHouse JSONEachRow
//! 反序列化后的列序（字典序）不会改变结果。
use async_trait::async_trait;
use ecat_data::{Row, SqlExecutor};
use ecat_data_clickhouse::ClickhouseClient;
use serde_json::Value;

use super::{render_sql_value, sql_string};
use crate::archive::ColdSink;
use crate::checksum::{canonical_ndjson, json_i64, sha256_hex, sorted_by_id};
use crate::{TieringError, validate_ident};

/// 每个 chunk 一行：全量校验和 + 抽样回读所需字段。
const CHECKSUM_TABLE: &str = "ecat_tier_checksums";
// `ReplacingMergeTree` + SELECT 里的 `FINAL`：重试写同一 (table, partition, chunk)
// 时只留最新一行（内容相同则两行等价，内容不同则按插入顺序保留后者）。
const CHECKSUM_TABLE_DDL: &str = "CREATE TABLE IF NOT EXISTS ecat_tier_checksums \
     (`table` String, `partition` String, `chunk` UInt64, `checksum` String, \
     `sample_checksum` String, `sample_rows` UInt64, `low_id` Int64, `high_id` Int64) \
     ENGINE = ReplacingMergeTree ORDER BY (`table`, `partition`, `chunk`)";

/// 冷表白名单条目：表名 + 主键列（抽样校验按主键排序与取范围）。
#[derive(Debug, Clone)]
pub struct ClickhouseTable {
    pub name: String,
    pub id_col: String,
}

pub struct ClickhouseSink {
    client: ClickhouseClient,
    tables: Vec<ClickhouseTable>,
    verify_sample: Option<f32>,
    /// 元数据表只建一次；建表失败不缓存，下次写入重试。
    metadata_ready: tokio::sync::OnceCell<()>,
}

impl ClickhouseSink {
    /// `verify_sample` 为 `None`/`0` 时只校验全量 checksum；否则按比例抽样回读。
    pub fn new(
        client: ClickhouseClient,
        tables: Vec<ClickhouseTable>,
        verify_sample: Option<f32>,
    ) -> Result<Self, TieringError> {
        for table in &tables {
            validate_ident(&table.name)?;
            validate_ident(&table.id_col)?;
        }
        let verify_sample = match verify_sample {
            Some(rate) if !rate.is_finite() || !(0.0..=1.0).contains(&rate) => {
                return Err(TieringError::Config(format!(
                    "verify_sample must be in [0, 1], got {rate}"
                )));
            }
            Some(0.0) => None,
            other => other,
        };
        Ok(Self {
            client,
            tables,
            verify_sample,
            metadata_ready: tokio::sync::OnceCell::new(),
        })
    }

    /// 白名单查找 + 二次标识符校验；`ColdSink::write_chunk` 只给表名，主键列只能来自配置。
    fn table_spec(&self, table: &str) -> Result<&ClickhouseTable, TieringError> {
        validate_ident(table)?;
        self.tables.iter().find(|t| t.name == table).ok_or_else(|| {
            TieringError::Cold(format!(
                "table `{table}` is not in the ClickHouse sink whitelist"
            ))
        })
    }

    async fn ensure_metadata_table(&self) -> Result<(), TieringError> {
        self.metadata_ready
            .get_or_try_init(|| async {
                self.client.execute(CHECKSUM_TABLE_DDL).await?;
                Ok::<(), TieringError>(())
            })
            .await?;
        Ok(())
    }

    async fn stored_meta(
        &self,
        table: &str,
        partition: &str,
        chunk: u64,
    ) -> Result<Option<StoredMeta>, TieringError> {
        let rows = self
            .client
            .query(&format!(
                "SELECT `checksum`, `low_id`, `high_id` FROM {CHECKSUM_TABLE} FINAL \
                 WHERE `table` = {} AND `partition` = {} AND `chunk` = {chunk}",
                sql_string(table),
                sql_string(partition),
            ))
            .await?;
        let Some(row) = rows.first() else {
            return Ok(None);
        };
        let checksum = row
            .get("checksum")
            .and_then(Value::as_str)
            .ok_or_else(|| TieringError::Cold("checksum row has no `checksum`".into()))?;
        let low_id = row
            .get("low_id")
            .and_then(json_i64)
            .ok_or_else(|| TieringError::Cold("checksum row has no `low_id`".into()))?;
        let high_id = row
            .get("high_id")
            .and_then(json_i64)
            .ok_or_else(|| TieringError::Cold("checksum row has no `high_id`".into()))?;
        Ok(Some(StoredMeta {
            checksum: checksum.to_owned(),
            low_id,
            high_id,
        }))
    }
}

/// 已提交元数据里用于幂等判断与清理旧行区间的字段。
struct StoredMeta {
    checksum: String,
    low_id: i64,
    high_id: i64,
}

#[async_trait]
impl ColdSink for ClickhouseSink {
    async fn write_chunk(
        &self,
        table: &str,
        partition: &str,
        chunk: u64,
        rows: &[Row],
    ) -> Result<String, TieringError> {
        let spec = self.table_spec(table)?;
        validate_ident(partition)?;
        let digest = chunk_digest(rows, &spec.id_col, self.verify_sample)?;
        self.ensure_metadata_table().await?;
        // 元数据行是提交点：同 checksum 说明上一次已完整写入，重试不重写数据行。
        let stored = self.stored_meta(table, partition, chunk).await?;
        if stored
            .as_ref()
            .is_some_and(|meta| meta.checksum == digest.checksum)
        {
            return Ok(digest.checksum);
        }

        // 先用值拼出 INSERT；所有值都经 render_sql_value，表名已在白名单内。
        let mut values = String::new();
        for (i, row) in rows.iter().enumerate() {
            if i > 0 {
                values.push_str(", ");
            }
            values.push('(');
            for (j, (_, value)) in row.iter().enumerate() {
                if j > 0 {
                    values.push_str(", ");
                }
                values.push_str(&render_sql_value(value)?);
            }
            values.push(')');
        }
        // 上一次可能已写入部分/旧数据行：先按主键区间删掉再整块重写，避免重复行。
        // 区间覆盖旧提交与本次提交的并集，避免旧 chunk 边界更宽时残留行。
        // shortcut: 依赖与 verify_chunk 相同的假设——同表 chunk 的 [low_id, high_id] 不重叠。
        let (delete_low, delete_high) = match &stored {
            Some(meta) => (
                meta.low_id.min(digest.low_id),
                meta.high_id.max(digest.high_id),
            ),
            None => (digest.low_id, digest.high_id),
        };
        let id = &spec.id_col;
        self.client
            .execute(&format!(
                "ALTER TABLE `{table}` DELETE WHERE `{id}` >= {delete_low} AND `{id}` <= {delete_high} \
                 SETTINGS mutations_sync = 1"
            ))
            .await?;
        self.client
            .execute(&format!("INSERT INTO `{table}` VALUES {values}"))
            .await?;

        let metadata = format!(
            "INSERT INTO {CHECKSUM_TABLE} (`table`, `partition`, `chunk`, `checksum`, \
             `sample_checksum`, `sample_rows`, `low_id`, `high_id`) VALUES ({}, {}, {chunk}, {}, {}, {}, {}, {})",
            sql_string(table),
            sql_string(partition),
            sql_string(&digest.checksum),
            sql_string(&digest.sample_checksum),
            digest.sample_rows,
            digest.low_id,
            digest.high_id,
        );
        self.client.execute(&metadata).await?;
        Ok(digest.checksum)
    }

    async fn verify_chunk(
        &self,
        table: &str,
        partition: &str,
        chunk: u64,
        checksum: &str,
    ) -> Result<bool, TieringError> {
        let spec = self.table_spec(table)?;
        validate_ident(partition)?;
        let rows = self
            .client
            .query(&format!(
                "SELECT `checksum`, `sample_checksum`, `sample_rows`, `low_id`, `high_id` \
                 FROM {CHECKSUM_TABLE} FINAL WHERE `table` = {} AND `partition` = {} AND `chunk` = {chunk}",
                sql_string(table),
                sql_string(partition),
            ))
            .await?;
        // 没有元数据行说明该 chunk 从未成功写入：按校验失败处理（不 DROP）。
        let Some(meta) = rows.first() else {
            return Ok(false);
        };
        let stored = meta
            .get("checksum")
            .and_then(Value::as_str)
            .ok_or_else(|| TieringError::Cold("checksum row has no `checksum`".into()))?;
        if stored != checksum {
            return Ok(false);
        }
        let low_id = meta
            .get("low_id")
            .and_then(json_i64)
            .ok_or_else(|| TieringError::Cold("checksum row has no `low_id`".into()))?;
        let high_id = meta
            .get("high_id")
            .and_then(json_i64)
            .ok_or_else(|| TieringError::Cold("checksum row has no `high_id`".into()))?;

        // 元数据只是提交点；无论是否抽样都回读冷表，避免只凭元数据判真。
        // 抽样范围读只按 id 区间，不按冷表分区：归档只拿到热库分区名，冷表分区键
        // 可能不存在或命名不同，没有可安全下推的谓词（deferred limitation）。
        // 假设：chunk 按 `id > cursor ORDER BY id` 切分，同表各 chunk 的 id 区间不重叠，
        // 区间里只有本 chunk 的行。假设不成立（如跨分区回填低 id）时校验返回 false
        // → 不 DROP，安全方向。
        //
        // `FINAL`：数据与元数据两次 INSERT 非原子，重试/替换后可能有旧行残留；
        // 重复行在这里折叠，回读行数才不会多算。
        // `SETTINGS`：JSONEachRow 默认把 64 位整数写成字符串
        // （`output_format_json_quote_64bit_integers=1`），关掉后冷行与写入侧
        // 热行的 NDJSON 形态一致，其他 Int64 列也不会误判。
        let id = &spec.id_col;
        let cold = self
            .client
            .query(&format!(
                "SELECT * FROM `{table}` FINAL WHERE `{id}` >= {low_id} AND `{id}` <= {high_id} \
                 ORDER BY `{id}` SETTINGS output_format_json_quote_64bit_integers = 0"
            ))
            .await?;
        let keyed = sorted_by_id(&cold, id)?;
        let Some(rate) = self.verify_sample else {
            let ordered: Vec<&Row> = keyed.iter().map(|(_, row)| *row).collect();
            let recomputed = sha256_hex(canonical_ndjson(&ordered, id)?.as_bytes());
            return Ok(recomputed == stored);
        };
        let sample_checksum = meta
            .get("sample_checksum")
            .and_then(Value::as_str)
            .ok_or_else(|| TieringError::Cold("checksum row has no `sample_checksum`".into()))?;
        let sample_rows = meta
            .get("sample_rows")
            .and_then(json_u64)
            .ok_or_else(|| TieringError::Cold("checksum row has no `sample_rows`".into()))?;
        let picked = pick_sample(&keyed, sample_step(rate));
        if picked.len() as u64 != sample_rows {
            return Ok(false);
        }
        let recomputed = sha256_hex(canonical_ndjson(&picked, id)?.as_bytes());
        Ok(recomputed == sample_checksum)
    }

    async fn health_check(&self) -> Result<(), TieringError> {
        self.client.query("SELECT 1").await?;
        Ok(())
    }
}

/// 单个 chunk 的校验和 + 抽样回读所需元数据。
#[derive(Debug, Default, PartialEq, Eq)]
struct ChunkDigest {
    checksum: String,
    sample_checksum: String,
    sample_rows: u64,
    low_id: i64,
    high_id: i64,
}

fn chunk_digest(
    rows: &[Row],
    id_col: &str,
    verify_sample: Option<f32>,
) -> Result<ChunkDigest, TieringError> {
    let keyed = sorted_by_id(rows, id_col)?;
    let (Some((low_id, _)), Some((high_id, _))) = (keyed.first(), keyed.last()) else {
        return Err(TieringError::Cold("cannot write an empty chunk".into()));
    };
    let ordered: Vec<&Row> = keyed.iter().map(|(_, row)| *row).collect();
    let checksum = sha256_hex(canonical_ndjson(&ordered, id_col)?.as_bytes());
    let (sample_checksum, sample_rows) = match verify_sample.filter(|rate| *rate > 0.0) {
        Some(rate) => {
            let picked = pick_sample(&keyed, sample_step(rate));
            (
                sha256_hex(canonical_ndjson(&picked, id_col)?.as_bytes()),
                picked.len() as u64,
            )
        }
        None => (String::new(), 0),
    };
    Ok(ChunkDigest {
        checksum,
        sample_checksum,
        sample_rows,
        low_id: *low_id,
        high_id: *high_id,
    })
}

fn json_u64(value: &Value) -> Option<u64> {
    match value {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// 抽样步长 `ceil(1/rate)`；`rate = 1.0` 抽全量。非法 rate 退化为 1（全量）。
fn sample_step(rate: f32) -> u64 {
    let step = (1.0 / f64::from(rate)).ceil();
    if step.is_finite() && step >= 1.0 {
        step as u64
    } else {
        1
    }
}

/// 按 id 取模选样，保证至少 1 行：取模规则只依赖 id 值，冷表里有过滤缺口时
/// 两侧仍选中同一批行；无命中时回退到最小 id 行（该行必然已写入冷层）。
fn pick_sample<'a>(keyed: &[(i64, &'a Row)], step: u64) -> Vec<&'a Row> {
    let step = i64::try_from(step).unwrap_or(i64::MAX);
    let picked: Vec<&Row> = keyed
        .iter()
        .filter(|(id, _)| id.rem_euclid(step) == 0)
        .map(|(_, row)| *row)
        .collect();
    if picked.is_empty() {
        keyed.iter().take(1).map(|(_, row)| *row).collect()
    } else {
        picked
    }
}

#[cfg(test)]
mod tests;
