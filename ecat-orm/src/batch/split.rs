// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//!
//! `delete_where` 的 `IN` 过滤分块：预算分配 + 笛卡尔积展开。
//! 单独成文件是为了守住「每个源文件 < 500 行」的硬规则。

use ecat_data::RdbmsError;
use serde_json::Value;

use super::to_db;
use crate::error::OrmError;
use crate::query::Expr;

/// 非 `In` 条件占用的参数个数（`Cmp` 一个，`Null` / `Raw` 零个）。
fn fixed_param_cost(f: &Expr) -> usize {
    match f {
        Expr::Cmp { .. } => 1,
        Expr::In { .. } | Expr::Null { .. } | Expr::Raw(_) => 0,
    }
}

/// 笛卡尔积分出的语句数上限。超过就报错而非把内存/语句数放大到不可控。
const MAX_SPLIT_STATEMENTS: usize = 1024;

/// 把过滤条件切成若干组，每组做一条语句的参数总量不超 `budget`。
///
/// 非 In 条件在每条语句里都要**原样重复**（它们限定的是同一个集合），所以先从
/// 预算里扣掉；扣不下就报错（永远发不出合法语句）。非空 In 按长度**升序注水**
/// 分配份额（短的 In 占满自己那份后把余量让给长的，避免固定平分在长短悬殊时
/// 浪费预算）；空 In 不占参数、不参与分配。最后做**笛卡尔积** —— 少一个组合
/// 就是少删一批数据，且不报错；组合数超 [`MAX_SPLIT_STATEMENTS`] 报错。
pub(super) fn split_in_filters(
    filters: &[Expr],
    budget: usize,
) -> Result<Vec<Vec<Expr>>, OrmError> {
    let fixed: usize = filters.iter().map(fixed_param_cost).sum();
    if fixed > budget {
        return Err(to_db(RdbmsError::Database(format!(
            "delete_where has {fixed} fixed filter parameters, exceeding the \
             per-statement budget of {budget}"
        ))));
    }
    let nonempty_ins: Vec<usize> = filters
        .iter()
        .enumerate()
        .filter_map(|(i, f)| match f {
            Expr::In { values, .. } if !values.is_empty() => Some(i),
            _ => None,
        })
        .collect();
    if nonempty_ins.is_empty() {
        return Ok(vec![filters.to_vec()]);
    }
    let remaining = budget - fixed;
    if remaining < nonempty_ins.len() {
        return Err(to_db(RdbmsError::Database(format!(
            "delete_where needs at least {} parameters for its IN filters, \
             but only {remaining} fit in one statement",
            nonempty_ins.len()
        ))));
    }

    let len_of = |idx: usize| -> usize {
        match &filters[idx] {
            Expr::In { values, .. } => values.len(),
            _ => unreachable!("nonempty_ins only contains In filters"),
        }
    };
    let mut order = nonempty_ins.clone();
    order.sort_by_key(|&i| len_of(i));
    let mut share: Vec<usize> = vec![0; filters.len()];
    let mut rem = remaining;
    let mut left = order.len();
    for &idx in &order {
        // rem >= left 由上面的 check 与逐步扣除保证；这里至少给 1。
        let cap = (rem / left).max(1);
        let take = len_of(idx).min(cap);
        share[idx] = take;
        rem -= take;
        left -= 1;
    }

    let mut chunk_counts: Vec<usize> = Vec::with_capacity(filters.len());
    let mut statement_count = 1usize;
    for (i, f) in filters.iter().enumerate() {
        let count = match f {
            Expr::In { values, .. } if !values.is_empty() => values.len().div_ceil(share[i]),
            _ => 1,
        };
        statement_count = statement_count.checked_mul(count).unwrap_or(usize::MAX);
        chunk_counts.push(count);
    }
    if statement_count > MAX_SPLIT_STATEMENTS {
        return Err(to_db(RdbmsError::Database(format!(
            "delete_where would split into {statement_count} statements \
             (limit {MAX_SPLIT_STATEMENTS}); narrow the filters or delete in smaller batches"
        ))));
    }

    let mut out: Vec<Vec<Expr>> = vec![filters.to_vec()];
    for &idx in &nonempty_ins {
        let Expr::In { values, .. } = &filters[idx] else {
            unreachable!("nonempty_ins only contains In filters")
        };
        let slices: Vec<Vec<Value>> = values.chunks(share[idx]).map(<[Value]>::to_vec).collect();
        let mut next = Vec::with_capacity(out.len() * slices.len());
        for base in &out {
            for chunk in &slices {
                let mut f = base.clone();
                if let Expr::In { values, .. } = &mut f[idx] {
                    *values = chunk.clone();
                }
                next.push(f);
            }
        }
        out = next;
    }
    Ok(out)
}
