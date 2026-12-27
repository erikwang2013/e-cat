// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! scatter 每分片物理表名改写测试。
use std::collections::HashMap;
use std::sync::Arc;

use ecat_data::RdbmsClient;
use serde_json::json;

use super::{Behavior, Calls, FakeClient, SHARDS, SQL, request};
use crate::{ShardAlgorithm, ShardCatalog, ShardEndpoint, ShardError, ShardRouter, ShardTable};

fn router_with_physical(physical: [Option<&str>; SHARDS.len()]) -> (ShardRouter, Calls) {
    let calls: Calls = Arc::default();
    let clients: HashMap<String, Arc<dyn RdbmsClient>> = SHARDS
        .into_iter()
        .zip(physical)
        .map(|(name, _physical)| {
            let client: Arc<dyn RdbmsClient> = Arc::new(FakeClient {
                behavior: Behavior::Rows(Vec::new()),
                calls: Arc::clone(&calls),
            });
            (name.to_owned(), client)
        })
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
                .into_iter()
                .zip(physical)
                .map(|(name, physical)| ShardEndpoint {
                    name: name.to_owned(),
                    url: None,
                    physical_table: physical.map(str::to_owned),
                })
                .collect(),
        }],
    };
    (ShardRouter::new(catalog, clients).unwrap(), calls)
}

#[tokio::test]
async fn scatter_rewrites_sql_per_shard_physical_table() {
    let (router, calls) = router_with_physical([
        Some("users_0"),
        Some("shop.users_1"),
        None,
        // 覆盖与逻辑表名相同等价于无覆盖。
        Some("users"),
    ]);

    let rows = router.scatter(&request()).await.unwrap();
    assert!(rows.is_empty());

    let calls = calls.lock().unwrap();
    assert_eq!(calls.len(), SHARDS.len());
    let mut sqls: Vec<&str> = calls.iter().map(|(sql, _)| sql.as_str()).collect();
    sqls.sort_unstable();
    let mut expected = vec![
        "SELECT id, shard FROM users_0",
        "SELECT id, shard FROM shop.users_1",
        SQL,
        SQL,
    ];
    expected.sort_unstable();
    assert_eq!(sqls, expected);
    for (_, params) in calls.iter() {
        assert_eq!(params.as_slice(), &[json!(7)]);
    }
}

#[tokio::test]
async fn scatter_rewrite_failure_rejects_before_any_shard_call() {
    let (router, calls) = router_with_physical([Some("users_0"), None, None, None]);
    let mut req = request();
    req.sql = "SELECT 'unterminated FROM users".to_owned();

    let err = router.scatter(&req).await.unwrap_err();
    assert!(matches!(
        err,
        ShardError::Config(ref message) if message.contains("rewrite failed")
    ));
    assert!(calls.lock().unwrap().is_empty());
}
