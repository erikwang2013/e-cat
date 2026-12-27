// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 物理表名覆盖测试：`for_key` 六个方法与事务内语句都按分片改写，
//! 未配置覆盖时原样直通，改写失败在任何底层调用前报错。
use std::collections::HashMap;
use std::sync::Arc;

use ecat_data::{RdbmsClient, SqlExecutor};
use serde_json::json;

use super::{DIALECTS, FakeClient, Log, SHARDS};
use crate::{ShardAlgorithm, ShardCatalog, ShardEndpoint, ShardRouter, ShardTable};

const PHYSICAL: [Option<&str>; 4] = [
    Some("users_0"),
    Some("users_1"),
    Some("users_2"),
    Some("users_3"),
];

fn router_with_physical(log: &Log, physical: [Option<&str>; 4]) -> (ShardRouter, ShardCatalog) {
    let clients: HashMap<String, Arc<dyn RdbmsClient>> = SHARDS
        .iter()
        .zip(DIALECTS)
        .map(|(name, dialect)| ((*name).to_owned(), FakeClient::shared(name, dialect, log)))
        .collect();
    let catalog = ShardCatalog {
        tables: vec![ShardTable {
            name: "users".to_owned(),
            key: "id".to_owned(),
            pk: "id".to_owned(),
            algorithm: ShardAlgorithm::HashMod {
                shards: SHARDS.len() as u32,
            },
            shards: SHARDS
                .iter()
                .zip(physical)
                .map(|(name, physical)| ShardEndpoint {
                    name: (*name).to_owned(),
                    url: None,
                    physical_table: physical.map(str::to_owned),
                })
                .collect(),
        }],
    };
    (ShardRouter::new(catalog.clone(), clients).unwrap(), catalog)
}

#[tokio::test]
async fn for_key_rewrites_all_methods_and_both_execute_then_query_statements() {
    let log = Log::new();
    let (router, catalog) = router_with_physical(&log, PHYSICAL);
    let key = json!("alice");
    let index = catalog.shard_for("users", &key).unwrap();
    let physical = PHYSICAL[index].unwrap();

    let keyed = router.for_key("users", &key).unwrap();
    assert_eq!(keyed.physical_table(), Some(physical));

    keyed
        .execute("INSERT INTO users (id) VALUES (1)")
        .await
        .unwrap();
    keyed.query("SELECT * FROM users").await.unwrap();
    keyed
        .execute_with("DELETE FROM users WHERE id = ?", &[json!(1)])
        .await
        .unwrap();
    keyed
        .query_with("SELECT * FROM users WHERE id = ?", &[json!(1)])
        .await
        .unwrap();
    keyed
        .query_write(
            "UPDATE users SET name = ? WHERE id = ?",
            &[json!("a"), json!(1)],
        )
        .await
        .unwrap();
    keyed
        .execute_then_query(
            "INSERT INTO users (id) VALUES (?)",
            &[json!(1)],
            "SELECT * FROM users WHERE id = ?",
        )
        .await
        .unwrap();

    let sqls: Vec<String> = log.sqls().into_iter().map(|(_, _, sql)| sql).collect();
    assert_eq!(
        sqls,
        vec![
            format!("INSERT INTO {physical} (id) VALUES (1)"),
            format!("SELECT * FROM {physical}"),
            format!("DELETE FROM {physical} WHERE id = ?"),
            format!("SELECT * FROM {physical} WHERE id = ?"),
            format!("UPDATE {physical} SET name = ? WHERE id = ?"),
            format!("INSERT INTO {physical} (id) VALUES (?)"),
            format!("SELECT * FROM {physical} WHERE id = ?"),
        ]
    );
}

#[tokio::test]
async fn no_override_passes_sql_through_without_lexing() {
    let log = Log::new();
    let (router, _) = super::router(&log);
    let key = json!("alice");
    let keyed = router.for_key("users", &key).unwrap();
    assert_eq!(keyed.physical_table(), None);

    let sql = "SELECT 'unterminated FROM users";
    keyed.execute(sql).await.unwrap();
    let recorded = log.sqls();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].2, sql);
}

#[tokio::test]
async fn rewrite_failure_is_error_before_any_call() {
    let log = Log::new();
    let (router, _) = router_with_physical(&log, PHYSICAL);
    let keyed = router.for_key("users", &json!("alice")).unwrap();

    let err = keyed
        .execute("SELECT 'unterminated FROM users")
        .await
        .unwrap_err();
    assert!(matches!(err, ecat_data::RdbmsError::Database(ref m) if m.contains("rewrite failed")));
    assert!(
        log.entries().is_empty(),
        "no shard call may happen on rewrite failure"
    );

    let err = keyed
        .execute_then_query("SELECT * FROM users", &[], "SELECT 'oops FROM users")
        .await
        .unwrap_err();
    assert!(matches!(err, ecat_data::RdbmsError::Database(_)));
    assert!(
        log.entries().is_empty(),
        "both statements are rewritten before executing either"
    );
}

#[tokio::test]
async fn transaction_rewrites_statements_and_forwards_commit_and_rollback() {
    let log = Log::new();
    let (router, catalog) = router_with_physical(&log, PHYSICAL);
    let key = json!("bob");
    let index = catalog.shard_for("users", &key).unwrap();
    let physical = PHYSICAL[index].unwrap();
    let shard = SHARDS[index];

    let keyed = router.for_key("users", &key).unwrap();
    let tx = keyed.transaction().await.unwrap();
    tx.execute("INSERT INTO users (id) VALUES (1)")
        .await
        .unwrap();
    tx.query("SELECT * FROM users").await.unwrap();
    tx.execute_with("DELETE FROM users WHERE id = ?", &[json!(1)])
        .await
        .unwrap();
    tx.query_with("SELECT * FROM users WHERE id = ?", &[json!(1)])
        .await
        .unwrap();
    tx.execute_then_query(
        "INSERT INTO users (id) VALUES (?)",
        &[json!(1)],
        "SELECT * FROM users WHERE id = ?",
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    assert_eq!(
        log.entries(),
        vec![
            format!("{shard}:transaction"),
            format!("{shard}:tx:execute"),
            format!("{shard}:tx:query"),
            format!("{shard}:tx:execute_with"),
            format!("{shard}:tx:query_with"),
            format!("{shard}:tx:execute_with"),
            format!("{shard}:tx:query"),
            format!("{shard}:tx:commit"),
        ]
    );
    assert!(
        log.sqls()
            .iter()
            .all(|(_, _, sql)| !sql.contains(" users ")),
        "every transaction statement must be rewritten: {:?}",
        log.sqls()
    );
    assert_eq!(
        log.sqls().last().unwrap().2,
        format!("SELECT * FROM {physical} WHERE id = ?")
    );

    // 事务内改写失败：底层不执行；回滚仍转发。
    let before = log.entries().len();
    let tx = keyed.transaction().await.unwrap();
    let err = tx.execute("SELECT 'oops FROM users").await.unwrap_err();
    assert!(matches!(err, ecat_data::RdbmsError::Database(_)));
    tx.rollback().await.unwrap();
    let new_entries: Vec<String> = log.entries().into_iter().skip(before).collect();
    assert_eq!(
        new_entries,
        vec![
            format!("{shard}:transaction"),
            format!("{shard}:tx:rollback"),
        ]
    );
}
