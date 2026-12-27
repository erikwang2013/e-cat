// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//!
//! 查询/过滤路径的类型化占位符断言：PG 的时间/日期/字节转换、MySQL 的
//! FROM_BASE64、SQLite 的裸 `?`，以及 `= NULL` / `<> NULL` 的 IS NULL 翻译。

use ecat_data::{Dialect, Row};
use serde_json::Value;

use crate::entity::{ColType, ColumnMeta, EntityFlags, EntityMeta};
use crate::query::sql::build_select;
use crate::query::{Op, Order};
use crate::{Entity, OrmError};

static COLS: [ColumnMeta; 4] = [
    ColumnMeta {
        name: "id",
        ty: ColType::I64,
        nullable: false,
        pk: true,
        auto_increment: true,
    },
    ColumnMeta {
        name: "ts",
        ty: ColType::Timestamp,
        nullable: true,
        pk: false,
        auto_increment: false,
    },
    ColumnMeta {
        name: "day",
        ty: ColType::Date,
        nullable: true,
        pk: false,
        auto_increment: false,
    },
    ColumnMeta {
        name: "blob",
        ty: ColType::Bytes,
        nullable: true,
        pk: false,
        auto_increment: false,
    },
];
static META: EntityMeta = EntityMeta {
    table: "events",
    pk: "id",
    columns: &COLS,
    relations: &[],
    flags: EntityFlags::NONE,
};

struct Ev;

impl Entity for Ev {
    const TABLE: &'static str = "events";
    const PK: &'static str = "id";
    const META: &'static EntityMeta = &META;
    fn from_row(_r: &Row) -> Result<Self, OrmError> {
        Ok(Ev)
    }
    fn to_values(&self) -> Vec<(&'static str, Value)> {
        vec![]
    }
    fn pk_value(&self) -> Value {
        serde_json::json!(1)
    }
    fn set_relation(&mut self, _n: &str, _r: Vec<Row>) -> Result<(), OrmError> {
        Ok(())
    }
}

fn filtered() -> crate::query::Query<Ev, crate::query::Filtered> {
    Ev::query()
        .filter("ts", Op::Eq, serde_json::json!("2026-01-02T03:04:05Z"))
        .unwrap()
        .filter("day", Op::Eq, serde_json::json!("2026-01-02"))
        .unwrap()
        .filter("blob", Op::Eq, serde_json::json!("AQID"))
        .unwrap()
}

#[test]
fn postgres_filter_casts_typed_columns() {
    let b = build_select(&filtered(), Dialect::Postgres, false);
    assert_eq!(
        b.sql,
        "SELECT \"id\", \"ts\", \"day\", \"blob\" FROM \"events\" \
         WHERE \"ts\" = $1::timestamptz AND \"day\" = $2::date \
         AND \"blob\" = decode($3, 'base64')"
    );
}

#[test]
fn mysql_filter_decodes_bytes() {
    let b = build_select(&filtered(), Dialect::MySql, false);
    assert!(
        b.sql.ends_with("\"blob\" = FROM_BASE64(?)") || b.sql.contains("`blob` = FROM_BASE64(?)"),
        "got: {}",
        b.sql
    );
    assert!(
        !b.sql.contains("::"),
        "MySQL 不接受 PG 的 :: 转换: {}",
        b.sql
    );
}

#[test]
fn sqlite_filter_keeps_plain_placeholders() {
    let b = build_select(&filtered(), Dialect::Sqlite, false);
    assert_eq!(
        b.sql,
        "SELECT \"id\", \"ts\", \"day\", \"blob\" FROM \"events\" \
         WHERE \"ts\" = ? AND \"day\" = ? AND \"blob\" = ?"
    );
}

#[test]
fn postgres_in_filter_casts_every_value() {
    let q = Ev::query()
        .filter(
            "ts",
            Op::In,
            serde_json::json!(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"]),
        )
        .unwrap();
    let b = build_select(&q, Dialect::Postgres, false);
    assert!(
        b.sql
            .contains("\"ts\" IN ($1::timestamptz, $2::timestamptz)"),
        "got: {}",
        b.sql
    );
}

/// `= NULL` / `<> NULL` 在 SQL 里恒为 UNKNOWN；必须翻译成 IS [NOT] NULL，
/// 且不占绑定参数位（否则 `$n` 编号会整体错位）。
#[test]
fn eq_and_ne_null_translate_to_is_null_and_is_not_null() {
    let q = Ev::query()
        .filter("ts", Op::Eq, Value::Null)
        .unwrap()
        .filter("day", Op::Ne, Value::Null)
        .unwrap()
        .order_by("id", Order::Asc)
        .unwrap();
    let b = build_select(&q, Dialect::Postgres, false);
    assert_eq!(
        b.sql,
        "SELECT \"id\", \"ts\", \"day\", \"blob\" FROM \"events\" \
         WHERE \"ts\" IS NULL AND \"day\" IS NOT NULL ORDER BY \"id\" ASC"
    );
    assert!(b.params.is_empty(), "NULL 条件不应绑定参数: {:?}", b.params);
}
