// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 事务中断/取消与超时作废（fail-closed）测试。独立成文件守 500 行上限。

use super::tests::{mem_sqlite, mem_sqlite_url};
use super::*;

/// 持有事务的请求 future 被取消（drop）时，事务随之 drop，底层 sqlx 事务
/// 回滚：未提交写入不可见，连接回池后可继续使用。
#[tokio::test]
async fn cancelled_future_drops_transaction_and_rolls_back() {
    let db = mem_sqlite("tx_cancel").await;
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .unwrap();

    let tx = db.transaction().await.unwrap();
    tx.execute("INSERT INTO t (id, v) VALUES (1, 'x')")
        .await
        .unwrap();

    // 请求中途挂起时被取消：select! 先 poll 一次 request（Pending），
    // 随即因第二条分支就绪而结束并 drop 未完成的 request —— 连同其中的 tx。
    let request = Box::pin(async move {
        let _tx = tx;
        std::future::pending::<()>().await;
    });
    tokio::select! {
        biased;
        _ = request => unreachable!("挂起的请求不应自行完成"),
        _ = std::future::ready(()) => {}
    }

    let rows = db.query("SELECT id FROM t").await.unwrap();
    assert!(rows.is_empty(), "被取消 future 持有的未提交事务必须回滚");

    // 连接回池后仍可用，且不会把后续语句吸进旧事务。
    db.execute("INSERT INTO t (id, v) VALUES (2, 'y')")
        .await
        .unwrap();
    let rows = db.query("SELECT id FROM t").await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("id"), Some(&serde_json::json!(2)));
}

/// 事务内语句超时后必须 fail-closed：底层 sqlx 事务被丢弃（驱动把 ROLLBACK
/// 排队到连接上），后续语句与 commit 都返回 poisoned 错误，commit 绝不 Ok。
#[tokio::test]
async fn transaction_timeout_poisons_wrapper() {
    const SLOW: &str = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x < 5000000) SELECT count(*) FROM c";
    let params = PoolParams {
        max_connections: 1,
        query_timeout: Some(Duration::from_millis(100)),
        ..PoolParams::default()
    };
    let db = SqlxClient::connect_with_params(&mem_sqlite_url("tx_poison"), &params)
        .await
        .unwrap();
    db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        .await
        .unwrap();

    let tx = db.transaction().await.unwrap();
    let err = tx.query(SLOW).await.expect_err("事务内查询必须超时");
    assert!(matches!(err, RdbmsError::Timeout(_)), "got: {err:?}");

    let err = tx
        .execute("SELECT 1")
        .await
        .expect_err("超时后事务必须作废");
    assert!(err.to_string().contains("poisoned"), "got: {err}");
    let err = tx.query("SELECT 1").await.expect_err("超时后事务必须作废");
    assert!(err.to_string().contains("poisoned"), "got: {err}");
    let err = tx.commit().await.expect_err("超时后 commit 绝不能 Ok");
    assert!(err.to_string().contains("poisoned"), "got: {err}");
}
