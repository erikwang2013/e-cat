// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 热分区与冷 chunk 共用的规范 NDJSON 序列化与 SHA-256。
//!
//! 校验和是规范化 NDJSON 的 SHA-256：按主键排序、列名按字典序、逐行
//! `serde_json::to_string`。这样热库 `SELECT *` 的列序与 ClickHouse JSONEachRow
//! 反序列化后的列序（字典序）不会改变结果；archive 的 DROP 门禁也用它重算热分区内容。
use ecat_data::Row;
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::TieringError;

/// 行按主键整数升序排序（主键须可解析为 i64）。
pub(crate) fn sorted_by_id<'a>(
    rows: &'a [Row],
    id_col: &str,
) -> Result<Vec<(i64, &'a Row)>, TieringError> {
    let mut keyed: Vec<(i64, &Row)> = rows
        .iter()
        .map(|row| {
            let id = row.get(id_col).and_then(json_i64).ok_or_else(|| {
                TieringError::Cold(format!("cold sink row has no integer `{id_col}`"))
            })?;
            Ok((id, row))
        })
        .collect::<Result<_, TieringError>>()?;
    keyed.sort_by_key(|(id, _)| *id);
    Ok(keyed)
}

/// ClickHouse JSONEachRow 默认把 64 位整数序列化成十进制字符串
/// （`output_format_json_quote_64bit_integers=1`）；数字与字符串两种形态都接受。
pub(crate) fn json_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
}

/// 规范化 NDJSON：列名按字典序，值用 serde_json 序列化（字符串/数值/布尔/NULL 直出）。
/// 主键列若是十进制字符串（见 [`json_i64`]）统一写成数值，与写入侧热行一致。
pub(crate) fn canonical_ndjson(rows: &[&Row], id_col: &str) -> Result<String, TieringError> {
    let mut out = String::new();
    for row in rows {
        out.push('{');
        let mut columns: Vec<(&str, &Value)> = row.iter().collect();
        columns.sort_unstable_by(|a, b| a.0.cmp(b.0));
        for (i, (col, value)) in columns.into_iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            let key = serde_json::to_string(col).map_err(|e| TieringError::Cold(e.to_string()))?;
            let value = canonical_json_value(col, id_col, value)?;
            out.push_str(&key);
            out.push(':');
            out.push_str(&value);
        }
        out.push_str("}\n");
    }
    Ok(out)
}

fn canonical_json_value(col: &str, id_col: &str, value: &Value) -> Result<String, TieringError> {
    if let (true, Value::String(_), Some(id)) = (col == id_col, value, json_i64(value)) {
        return Ok(id.to_string());
    }
    serde_json::to_string(value).map_err(|e| TieringError::Cold(e.to_string()))
}

/// 一组行的规范内容校验和；与 sink 写入返回的 checksum 必须一致。
pub(crate) fn rows_checksum(rows: &[Row], id_col: &str) -> Result<String, TieringError> {
    let keyed = sorted_by_id(rows, id_col)?;
    let ordered: Vec<&Row> = keyed.iter().map(|(_, row)| *row).collect();
    Ok(sha256_hex(canonical_ndjson(&ordered, id_col)?.as_bytes()))
}

pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
