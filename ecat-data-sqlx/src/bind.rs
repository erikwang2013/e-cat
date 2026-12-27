// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz

//! JSON 参数 → sqlx 绑定值的唯一转换点（lib.rs 与 transaction.rs 共用）。

use ecat_data::RdbmsError;
use serde_json::Value;

/// 参数分类。整数绝不回退到 f64（u64 > i64::MAX 会丢精度）。
#[derive(Debug, PartialEq)]
pub(crate) enum Param<'a> {
    Str(&'a str),
    OwnedString(String),
    I64(i64),
    U64(u64),
    F64(f64),
    Bool(bool),
    Null,
}

pub(crate) fn classify(v: &Value) -> Result<Param<'_>, RdbmsError> {
    match v {
        Value::String(s) => Ok(Param::Str(s)),
        Value::Bool(b) => Ok(Param::Bool(*b)),
        Value::Null => Ok(Param::Null),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Param::I64(i))
            } else if let Some(u) = n.as_u64() {
                Ok(Param::U64(u))
            } else if n.is_f64() {
                let f = n
                    .as_f64()
                    .ok_or_else(|| RdbmsError::Database(format!("invalid float parameter: {n}")))?;
                Ok(Param::F64(f))
            } else {
                Err(RdbmsError::Database(format!(
                    "integer parameter out of range: {n}"
                )))
            }
        }
        other => Ok(Param::OwnedString(other.to_string())),
    }
}

fn u64_unsupported(driver: &str, n: u64) -> RdbmsError {
    RdbmsError::Database(format!(
        "unsigned integer {n} exceeds {driver} signed 64-bit integer range"
    ))
}

/// PostgreSQL 不指定类型的 NULL：PARSE 里 OID 0 让服务端按列上下文推断类型。
/// `None::<String>` 会以 TEXT OID 发送，INSERT 进 BIGINT/TIMESTAMPTZ 列被拒。
struct PgUnspecifiedNull;

impl sqlx::Type<sqlx::Postgres> for PgUnspecifiedNull {
    fn type_info() -> sqlx::postgres::PgTypeInfo {
        sqlx::postgres::PgTypeInfo::with_oid(sqlx::postgres::types::Oid(0))
    }
    fn compatible(_: &sqlx::postgres::PgTypeInfo) -> bool {
        true
    }
}

impl sqlx::Encode<'_, sqlx::Postgres> for PgUnspecifiedNull {
    fn encode_by_ref(
        &self,
        _buf: &mut sqlx::postgres::PgArgumentBuffer,
    ) -> Result<sqlx::encode::IsNull, sqlx::error::BoxDynError> {
        Ok(sqlx::encode::IsNull::Yes)
    }
}

pub(crate) type PgQuery<'q> = sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>;
pub(crate) type MyQuery<'q> = sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>;
pub(crate) type SqQuery<'q> =
    sqlx::query::Query<'q, sqlx::Sqlite, sqlx::sqlite::SqliteArguments<'q>>;

pub(crate) fn bind_pg<'q>(
    mut q: PgQuery<'q>,
    params: &'q [Value],
) -> Result<PgQuery<'q>, RdbmsError> {
    for param in params {
        q = match classify(param)? {
            Param::Str(s) => q.bind(s),
            Param::OwnedString(s) => q.bind(s),
            Param::I64(i) => q.bind(i),
            Param::U64(u) => return Err(u64_unsupported("PostgreSQL", u)),
            Param::F64(f) => q.bind(f),
            Param::Bool(b) => q.bind(b),
            Param::Null => q.bind(PgUnspecifiedNull),
        };
    }
    Ok(q)
}

pub(crate) fn bind_mysql<'q>(
    mut q: MyQuery<'q>,
    params: &'q [Value],
) -> Result<MyQuery<'q>, RdbmsError> {
    for param in params {
        q = match classify(param)? {
            Param::Str(s) => q.bind(s),
            Param::OwnedString(s) => q.bind(s),
            Param::I64(i) => q.bind(i),
            Param::U64(u) => q.bind(u),
            Param::F64(f) => q.bind(f),
            Param::Bool(b) => q.bind(b),
            Param::Null => q.bind(None::<String>),
        };
    }
    Ok(q)
}

pub(crate) fn bind_sqlite<'q>(
    mut q: SqQuery<'q>,
    params: &'q [Value],
) -> Result<SqQuery<'q>, RdbmsError> {
    for param in params {
        q = match classify(param)? {
            Param::Str(s) => q.bind(s),
            Param::OwnedString(s) => q.bind(s),
            Param::I64(i) => q.bind(i),
            Param::U64(u) => return Err(u64_unsupported("SQLite", u)),
            Param::F64(f) => q.bind(f),
            Param::Bool(b) => q.bind(b),
            Param::Null => q.bind(None::<String>),
        };
    }
    Ok(q)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn integers_keep_exact_representation() {
        assert_eq!(classify(&json!(42)).unwrap(), Param::I64(42));
        assert_eq!(classify(&json!(-7)).unwrap(), Param::I64(-7));
        assert_eq!(
            classify(&json!(i64::MAX as u64 + 1)).unwrap(),
            Param::U64(i64::MAX as u64 + 1)
        );
        assert_eq!(classify(&json!(u64::MAX)).unwrap(), Param::U64(u64::MAX));
    }

    #[test]
    fn floats_and_other_json_values() {
        assert_eq!(classify(&json!(1.5)).unwrap(), Param::F64(1.5));
        assert_eq!(classify(&json!(true)).unwrap(), Param::Bool(true));
        assert_eq!(classify(&json!(null)).unwrap(), Param::Null);
        assert_eq!(classify(&json!("a")).unwrap(), Param::Str("a"));
        assert_eq!(
            classify(&json!([1, 2])).unwrap(),
            Param::OwnedString("[1,2]".into())
        );
    }
}
