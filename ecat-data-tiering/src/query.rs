// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 跨边界查询：按 `hot_days` 把区间拆到热/冷两侧，按主键合并去重后分页。
use std::cmp::Ordering;
use std::sync::Arc;

use async_trait::async_trait;
use ecat_data::{Dialect, RdbmsClient, Row};
use serde_json::Value;
use time::macros::format_description;
use time::{Duration, OffsetDateTime, UtcOffset};

use crate::{TieringError, validate_ident};

/// 冷层区间查询抽象；实现方（如 ClickHouse 适配）自己绑定参数。
#[async_trait]
pub trait ColdQuery: Send + Sync {
    /// 返回闭区间 `[from, to]` 内的行。`params` 由冷层实现绑定；`TieredQuery`
    /// 因热层无法应用非空 `params` 会直接拒绝（热层 SQL 只由表元数据与区间构造）。
    ///
    /// 实现必须**按表主键升序**返回，再应用 `limit`/`offset`：跨边界查询按
    /// `limit + offset` 向两侧下推前缀，依赖该顺序才能合并出正确的全局页。
    async fn query_range(
        &self,
        table: &str,
        from: OffsetDateTime,
        to: OffsetDateTime,
        params: &[Value],
        limit: u64,
        offset: u64,
    ) -> Result<Vec<Row>, TieringError>;
}

/// 单表的分层查询元数据。
pub struct TieredTable {
    pub name: String,
    pub time_col: String,
    pub id_col: String,
    pub hot_days: u32,
}

/// 跨热/冷边界的有界区间查询。
pub struct TieredQuery {
    hot: Arc<dyn RdbmsClient>,
    cold: Arc<dyn ColdQuery>,
    tables: Vec<TieredTable>,
}

impl TieredQuery {
    pub fn new(
        hot: Arc<dyn RdbmsClient>,
        cold: Arc<dyn ColdQuery>,
        tables: Vec<TieredTable>,
    ) -> Self {
        Self { hot, cold, tables }
    }

    /// 查询 `[from, to]` 内最多 `limit` 行（跳过 `offset`）。
    ///
    /// 热层是权威数据源：分区可能因热冷混合/归档滞后还留在热层，所以只要区间
    /// 未全在热层保留期内，热层都按完整请求区间查询；冷层（区间与冷区重叠时）
    /// 同取 `limit + offset` 行，按主键合并去重（重复主键保留热层副本）后分页。
    /// 冷层失败直接返回错误。热层本期只支持 MySQL 方言，其他方言返回
    /// [`TieringError::UnsupportedDialect`]。
    ///
    /// `params` 是**冷层绑定值**（如冷层谓词），不是全局行过滤器：热层 SQL 只由
    /// 表元数据与区间构造。热层始终参与（可能仍有未归档旧行），因此传入非空
    /// `params` 一律返回 [`TieringError::Config`]，避免静默返回错结果。
    pub async fn query_range(
        &self,
        table: &str,
        from: OffsetDateTime,
        to: OffsetDateTime,
        params: &[Value],
        limit: u64,
        offset: u64,
    ) -> Result<Vec<Row>, TieringError> {
        // 热层本期只支持 MySQL（archive 同样只支持 MySQL）。其他方言的占位符与
        // 时间列绑定未在真实后端验证过：Postgres 的 `$n` + `&str` 会绑成 TEXT，
        // 对 timestamp 列没有 cast，属未实测路径，直接拒绝。
        if self.hot.dialect() != Dialect::MySql {
            return Err(TieringError::UnsupportedDialect);
        }
        let table = self
            .tables
            .iter()
            .find(|t| t.name == table)
            .ok_or_else(|| TieringError::Config(format!("unknown tiered table `{table}`")))?;
        validate_ident(&table.name)?;
        validate_ident(&table.time_col)?;
        validate_ident(&table.id_col)?;

        let boundary = OffsetDateTime::now_utc() - Duration::days(i64::from(table.hot_days));
        // `params` 只能由冷层绑定；热层 SQL 不接受任意谓词，忽略会造成静默错结果。
        if !params.is_empty() {
            return Err(TieringError::Config(format!(
                "params are cold-side only; the hot side cannot apply them (table `{}`)",
                table.name
            )));
        }
        if from >= boundary {
            return self.hot_range(table, from, to, limit, offset).await;
        }
        // 热层按完整请求区间查（跳过的混合分区/滞后归档里的旧行只能在热层找到），
        // 冷层覆盖与冷区重叠的部分；两侧都按 limit+offset 下推。
        let cold_to = if to < boundary { to } else { boundary };
        let pushdown = limit.saturating_add(offset);
        let mut rows = self.hot_range(table, from, to, pushdown, 0).await?;
        rows.extend(
            self.cold
                .query_range(&table.name, from, cold_to, params, pushdown, 0)
                .await?,
        );
        sort_dedupe_paginate(table, rows, limit, offset)
    }

    async fn hot_range(
        &self,
        table: &TieredTable,
        from: OffsetDateTime,
        to: OffsetDateTime,
        limit: u64,
        offset: u64,
    ) -> Result<Vec<Row>, TieringError> {
        let sql = format!(
            "SELECT * FROM {table} WHERE {ts} >= ? AND {ts} <= ? \
             ORDER BY {id} LIMIT ? OFFSET ?",
            table = quote_ident(&table.name),
            ts = quote_ident(&table.time_col),
            id = quote_ident(&table.id_col),
        );
        let params = [
            Value::String(fmt_time(from)?),
            Value::String(fmt_time(to)?),
            Value::Number(as_i64(limit, "limit")?.into()),
            Value::Number(as_i64(offset, "offset")?.into()),
        ];
        Ok(self.hot.query_with(&sql, &params).await?)
    }
}

/// 合并后按主键排序、去重（相邻同键，稳定序保留热层副本），再切页。
fn sort_dedupe_paginate(
    table: &TieredTable,
    rows: Vec<Row>,
    limit: u64,
    offset: u64,
) -> Result<Vec<Row>, TieringError> {
    let mut keyed = rows
        .into_iter()
        .map(|row| {
            let key = row.get(&table.id_col).cloned().ok_or_else(|| {
                TieringError::State(format!("row has no `{}` column", table.id_col))
            })?;
            // NULL 主键两两相等，去重时会被静默折叠成一行。
            if key.is_null() {
                return Err(TieringError::State(format!(
                    "row has a NULL `{}` primary key",
                    table.id_col
                )));
            }
            Ok((key, row))
        })
        .collect::<Result<Vec<_>, TieringError>>()?;
    keyed.sort_by(|(a, _), (b, _)| cmp_pk(a, b));
    keyed.dedup_by(|(a, _), (b, _)| cmp_pk(a, b) == Ordering::Equal);
    let skip = usize::try_from(offset).unwrap_or(usize::MAX);
    let take = usize::try_from(limit).unwrap_or(usize::MAX);
    Ok(keyed
        .into_iter()
        .skip(skip)
        .take(take)
        .map(|(_, row)| row)
        .collect())
}

/// 主键全序：先按类型分层，同层内数字按数值、字符串按字典序。
fn cmp_pk(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => match (a.as_i64(), b.as_i64()) {
            (Some(a), Some(b)) => a.cmp(&b),
            _ => a
                .as_f64()
                .partial_cmp(&b.as_f64())
                .unwrap_or(Ordering::Equal),
        },
        (Value::String(a), Value::String(b)) => a.cmp(b),
        _ => type_rank(a)
            .cmp(&type_rank(b))
            .then_with(|| a.to_string().cmp(&b.to_string())),
    }
}

fn type_rank(v: &Value) -> u8 {
    match v {
        Value::Number(_) => 0,
        Value::String(_) => 1,
        Value::Bool(_) => 2,
        Value::Null => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

fn quote_ident(ident: &str) -> String {
    format!("`{ident}`")
}

fn as_i64(n: u64, what: &str) -> Result<i64, TieringError> {
    i64::try_from(n).map_err(|_| TieringError::Config(format!("{what} out of range: {n}")))
}

/// UTC 时间字面量；有小数秒时保留全部精度，避免截断后边界偏移。
pub(crate) fn fmt_time(ts: OffsetDateTime) -> Result<String, TieringError> {
    let ts = ts.to_offset(UtcOffset::UTC);
    let mut out = ts
        .format(format_description!(
            "[year]-[month]-[day] [hour]:[minute]:[second]"
        ))
        .map_err(|e| TieringError::State(format!("failed to format timestamp: {e}")))?;
    let nanos = ts.nanosecond();
    if nanos != 0 {
        out.push('.');
        out.push_str(format!("{nanos:09}").trim_end_matches('0'));
    }
    Ok(out)
}

#[cfg(feature = "clickhouse")]
pub mod clickhouse;
#[cfg(feature = "clickhouse")]
pub use clickhouse::{ClickhouseColdQuery, build_range_sql};

#[cfg(test)]
mod tests;
