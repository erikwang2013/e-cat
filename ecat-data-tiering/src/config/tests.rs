// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 配置解析与校验：默认值、未知键拒绝、标识符白名单、每表保留期。
use serde_json::json;

use super::{ColdTarget, TieringConfig, TieringError, validate_ident};

fn table(name: &str, time_col: &str, id_col: &str) -> serde_json::Value {
    json!({
        "name": name,
        "time_col": time_col,
        "id_col": id_col,
        "target": "clickhouse",
    })
}

#[test]
fn config_defaults_are_off_and_180_days() {
    let cfg: TieringConfig = serde_json::from_value(json!({})).unwrap();

    assert!(!cfg.enabled);
    assert_eq!(cfg.hot_days, 180);
    assert_eq!(cfg.partition_months, 1);
    assert_eq!(cfg.batch_size, 1000);
    assert_eq!(cfg.retain_s3_days, 7);
    assert!(!cfg.dry_run);
    assert!(cfg.tables.is_empty());
    assert!(cfg.max_rows_per_sec.is_none());
    assert!(cfg.window.is_none());
    cfg.validate().unwrap();
}

#[test]
fn config_window_accepts_hh_mm_ranges_and_rejects_bad_ones() {
    for ok in ["22:00-02:00", "00:00-23:59"] {
        let cfg: TieringConfig = serde_json::from_value(json!({"window": ok})).unwrap();
        cfg.validate().unwrap();
    }
    for bad in [
        "22:00",
        "25:00-26:00",
        "22:60-23:00",
        "22:00-22:00",
        "-",
        "2:00-3:00",
        "aa:00-bb:00",
    ] {
        let cfg: TieringConfig = serde_json::from_value(json!({"window": bad})).unwrap();
        assert!(
            matches!(cfg.validate(), Err(TieringError::Config(_))),
            "{bad}"
        );
    }
}

#[test]
fn config_rejects_unknown_key() {
    let err = serde_json::from_value::<TieringConfig>(json!({"hotdays": 180})).unwrap_err();
    assert!(err.to_string().contains("unknown field"), "{err}");
}

#[test]
fn config_rejects_zero_hot_days() {
    let cfg: TieringConfig = serde_json::from_value(json!({"hot_days": 0})).unwrap();
    assert!(matches!(cfg.validate(), Err(TieringError::Config(_))));
}

#[test]
fn config_rejects_zero_partition_months() {
    let cfg: TieringConfig = serde_json::from_value(json!({"partition_months": 0})).unwrap();
    assert!(matches!(cfg.validate(), Err(TieringError::Config(_))));
}

#[test]
fn config_rejects_empty_table_name_or_columns() {
    for t in [
        table("", "ts", "id"),
        table("events", "", "id"),
        table("events", "ts", ""),
    ] {
        let cfg: TieringConfig = serde_json::from_value(json!({"tables": [t]})).unwrap();
        assert!(matches!(cfg.validate(), Err(TieringError::Config(_))));
    }
}

#[test]
fn config_rejects_unsupported_retention_days() {
    for days in [json!(179), json!(365), json!(0)] {
        let mut t = table("events", "ts", "id");
        t["retention_days"] = days;
        let cfg: TieringConfig =
            serde_json::from_value(json!({"hot_days": 180, "tables": [t]})).unwrap();
        let err = cfg.validate().unwrap_err();
        assert!(matches!(err, TieringError::Config(_)), "{err}");
        assert!(err.to_string().contains("not supported"), "{err}");
    }

    // 省略或显式 null 都可以：没有配置就不存在「静默不生效」。
    let mut t = table("events", "ts", "id");
    t["retention_days"] = json!(null);
    for t in [table("events", "ts", "id"), t] {
        let cfg: TieringConfig =
            serde_json::from_value(json!({"hot_days": 180, "tables": [t]})).unwrap();
        assert_eq!(cfg.tables[0].retention_days, None);
        cfg.validate().unwrap();
    }
}

#[test]
fn config_accepts_clickhouse_and_s3_targets() {
    let mut s3 = table("audit", "created_at", "id");
    s3["target"] = json!("s3");
    let cfg: TieringConfig = serde_json::from_value(json!({
        "hot_days": 30,
        "tables": [table("events", "ts", "id"), s3],
    }))
    .unwrap();

    cfg.validate().unwrap();
    assert_eq!(cfg.tables[0].target, ColdTarget::Clickhouse);
    assert_eq!(cfg.tables[1].target, ColdTarget::S3);
}

#[test]
fn config_validate_ident_enforces_ascii_pattern() {
    for ok in ["t", "_t", "events_2024", "A1"] {
        validate_ident(ok).unwrap();
    }
    for bad in ["", "1t", "a-b", "a;DROP", "表", "a b"] {
        assert!(matches!(validate_ident(bad), Err(TieringError::Config(_))));
    }
}
