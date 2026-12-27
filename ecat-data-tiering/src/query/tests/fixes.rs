// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 评审修复：热层权威（未归档旧行可见）、跨边界冷层上界、亚秒时间精度。

use super::*;
use ecat_data::Row;
use serde_json::json;
use time::{Duration, OffsetDateTime};

fn row_ts(id: i64, ts: &str) -> Row {
    Row::new(vec!["id".into(), "ts".into()], vec![json!(id), json!(ts)])
}

#[tokio::test]
async fn query_old_range_includes_unarchived_hot_rows_and_prefers_hot_copy() {
    // 旧分区可能因混合热行/归档滞后仍在热层：旧区间必须把热层行合并进来。
    let hot = FakeHot::new(
        Dialect::MySql,
        vec![row_ts(1, "hot"), row_ts(2, "hot-only")],
    );
    let cold = FakeCold::new(vec![row_ts(1, "cold"), row_ts(3, "cold-only")]);
    let q = query(hot.clone(), cold.clone());
    let now = now();
    let from = now - Duration::days(400);
    let to = now - Duration::days(200);

    let rows = q.query_range("events", from, to, &[], 10, 0).await.unwrap();

    assert_eq!(ids(&rows), vec![1, 2, 3]);
    assert_eq!(
        rows[0].get("ts"),
        Some(&json!("hot")),
        "重复主键保留热层副本"
    );
    let queries = hot.queries();
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].1[0], json!(fmt_time(from).unwrap()));
    assert_eq!(queries[0].1[1], json!(fmt_time(to).unwrap()));
    let calls = cold.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].from, from);
    assert_eq!(calls[0].to, to);
}

#[tokio::test]
async fn query_crossing_caps_cold_at_boundary_and_queries_full_hot_range() {
    let hot = FakeHot::new(Dialect::MySql, vec![row(1)]);
    let cold = FakeCold::new(vec![row(2)]);
    let q = query(hot.clone(), cold.clone());
    let now = now();
    let from = now - Duration::days(400);
    let to = now - Duration::days(1);

    q.query_range("events", from, to, &[], 10, 0).await.unwrap();

    let queries = hot.queries();
    assert_eq!(queries[0].1[0], json!(fmt_time(from).unwrap()));
    assert_eq!(
        queries[0].1[1],
        json!(fmt_time(to).unwrap()),
        "热层按完整请求区间查，不截断到边界"
    );
    let boundary = now - Duration::days(i64::from(HOT_DAYS));
    let calls = cold.calls();
    assert_eq!(calls[0].from, from);
    assert!(
        calls[0].to >= boundary - Duration::seconds(1)
            && calls[0].to <= boundary + Duration::seconds(1),
        "冷层上界应为 hot_days 边界，实际 {}",
        calls[0].to
    );
}

#[tokio::test]
async fn query_old_range_rejects_cold_only_params() {
    let hot = FakeHot::new(Dialect::MySql, vec![row(1)]);
    let cold = FakeCold::new(vec![row(2)]);
    let q = query(hot.clone(), cold.clone());
    let now = now();

    let err = q
        .query_range(
            "events",
            now - Duration::days(400),
            now - Duration::days(200),
            &[json!({"tenant": 1})],
            10,
            0,
        )
        .await;

    assert!(matches!(err, Err(TieringError::Config(_))), "got: {err:?}");
    assert!(hot.queries().is_empty());
    assert!(cold.calls().is_empty());
}

fn ts(base: i128, nanos: i128) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp_nanos(base + nanos).unwrap()
}

#[test]
fn fmt_time_preserves_subsecond_precision() {
    let base = 1_767_225_600_000_000_000i128; // 2026-01-01T00:00:00Z
    assert_eq!(fmt_time(ts(base, 0)).unwrap(), "2026-01-01 00:00:00");
    assert_eq!(
        fmt_time(ts(base, 500_000_000)).unwrap(),
        "2026-01-01 00:00:00.5"
    );
    assert_eq!(
        fmt_time(ts(base, 123_456_789)).unwrap(),
        "2026-01-01 00:00:00.123456789"
    );
    assert_eq!(
        fmt_time(ts(base, 40_000_000)).unwrap(),
        "2026-01-01 00:00:00.04"
    );
}

#[tokio::test]
async fn query_hot_range_preserves_subsecond_bounds() {
    let hot = FakeHot::new(Dialect::MySql, vec![row(1)]);
    let cold = FakeCold::new(vec![]);
    let table = TieredTable {
        name: "events".into(),
        time_col: "ts".into(),
        id_col: "id".into(),
        hot_days: 100_000,
    };
    let q = TieredQuery::new(hot.clone(), cold, vec![table]);
    let base = 1_767_225_600_000_000_000i128;
    let from = ts(base, 123_456_000);
    let to = ts(base, 123_456_987);

    let rows = q.query_range("events", from, to, &[], 10, 0).await.unwrap();

    assert_eq!(ids(&rows), vec![1]);
    let queries = hot.queries();
    assert_eq!(queries[0].1[0], json!("2026-01-01 00:00:00.123456"));
    assert_eq!(queries[0].1[1], json!("2026-01-01 00:00:00.123456987"));
}

#[tokio::test]
async fn query_boundary_rows_appear_once() {
    let hot = FakeHot::new(Dialect::MySql, vec![row(42)]);
    let cold = FakeCold::new(vec![row(42)]);
    let q = query(hot, cold);
    let now = now();

    let rows = q
        .query_range(
            "events",
            now - Duration::days(400),
            now - Duration::days(1),
            &[],
            10,
            0,
        )
        .await
        .unwrap();

    assert_eq!(ids(&rows), vec![42]);
}
