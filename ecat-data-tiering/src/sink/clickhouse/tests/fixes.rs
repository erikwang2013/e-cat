// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 评审修复：ClickHouse 写入幂等（同 checksum 跳过、变更时先删旧区间再写元数据）。

use super::super::chunk_digest;
use super::{Fake, ID_COL, row, rows};
use crate::archive::ColdSink;

#[tokio::test]
async fn clickhouse_write_skips_rewrite_when_metadata_checksum_matches() {
    let fake = Fake::spawn().await;
    let chunk = rows(&[3, 1, 2]);
    let digest = chunk_digest(&chunk, ID_COL, None).unwrap();
    fake.set_metadata(&digest);
    let sink = fake.sink(None);

    let checksum = sink
        .write_chunk("events", "p202601", 0, &chunk)
        .await
        .unwrap();
    assert_eq!(checksum, digest.checksum);
    let sql = fake.sql();
    assert!(
        sql.iter().any(|s| s.contains("FROM ecat_tier_checksums")),
        "先查已有元数据: {sql:?}"
    );
    assert!(
        !sql.iter().any(|s| s.contains("INSERT INTO `events`")),
        "{sql:?}"
    );
    assert!(
        !sql.iter().any(|s| s.contains("ALTER TABLE `events`")),
        "{sql:?}"
    );
    assert!(
        !sql.iter()
            .any(|s| s.contains("INSERT INTO ecat_tier_checksums")),
        "同 checksum 不重写元数据: {sql:?}"
    );
}

#[tokio::test]
async fn clickhouse_write_replaces_old_rows_then_writes_metadata() {
    let fake = Fake::spawn().await;
    let old = chunk_digest(&rows(&[1, 2, 3]), ID_COL, None).unwrap();
    fake.set_metadata(&old);
    let chunk = vec![row(1, "new"), row(2, "p2")];
    let digest = chunk_digest(&chunk, ID_COL, None).unwrap();
    assert_ne!(digest.checksum, old.checksum);
    let sink = fake.sink(None);

    let checksum = sink
        .write_chunk("events", "p202601", 0, &chunk)
        .await
        .unwrap();
    assert_eq!(checksum, digest.checksum);
    let sql = fake.sql();
    let delete_at = sql
        .iter()
        .position(|s| {
            s.starts_with("ALTER TABLE `events` DELETE")
                && s.contains(&format!(">= {}", old.low_id))
                && s.contains(&format!("<= {}", old.high_id))
                && s.contains("mutations_sync = 1")
        })
        .unwrap_or_else(|| panic!("missing range DELETE: {sql:?}"));
    let insert_at = sql
        .iter()
        .position(|s| s.starts_with("INSERT INTO `events` VALUES ("))
        .expect("data INSERT");
    let meta_at = sql
        .iter()
        .position(|s| s.starts_with("INSERT INTO ecat_tier_checksums "))
        .expect("metadata INSERT");
    assert!(delete_at < insert_at, "先删旧行再插新行: {sql:?}");
    assert!(insert_at < meta_at, "元数据是提交点，最后写: {sql:?}");
}
