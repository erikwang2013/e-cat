// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//!
//! 迁移的跨进程互斥锁（按方言）。锁都在迁移事务内取得，所以进程崩溃时
//! PG 的 advisory xact lock / SQLite 的库写锁会随连接/事务释放。

use ecat_data::{Dialect, RdbmsError, SqlExecutor};

use crate::error::OrmError;

/// 任取的稳定应用锁键（PostgreSQL advisory lock 是库级 64 位整数命名空间）。
const PG_LOCK_KEY: i64 = 7_474_680_111;
const MYSQL_LOCK_NAME: &str = "ecat_migrations";

/// 在事务内取迁移锁。
///
/// shortcut: MSSQL / Standard 不做跨进程锁（无事务能力时也跳过），并发迁移由部署流程保证串行；需要时接 sp_getapplock。
pub(crate) async fn acquire<X: SqlExecutor + ?Sized>(db: &X) -> Result<(), OrmError> {
    match db.dialect() {
        Dialect::Postgres => {
            let sql = format!("SELECT pg_advisory_xact_lock({PG_LOCK_KEY})");
            db.query(&sql).await?;
        }
        Dialect::MySql => {
            let sql = format!("SELECT GET_LOCK('{MYSQL_LOCK_NAME}', 30) AS acquired");
            let rows = db.query(&sql).await?;
            let got = rows
                .first()
                .and_then(|r| r.get("acquired"))
                .and_then(|v| v.as_i64());
            if got != Some(1) {
                return Err(OrmError::Rdbms(RdbmsError::Database(
                    "could not acquire MySQL migration lock within 30s".into(),
                )));
            }
        }
        Dialect::Sqlite => {
            // SQLite 没有命名锁：事务内先执行一条不命中任何行的写语句，
            // 把事务升级为 RESERVED 写事务（≈ BEGIN IMMEDIATE），实现库级串行。
            db.execute("DELETE FROM \"_ecat_migrations\" WHERE 0")
                .await?;
        }
        Dialect::Mssql | Dialect::Standard => {}
    }
    Ok(())
}

/// 释放会话级锁（MySQL 的 GET_LOCK 不随事务提交释放，必须在同一连接上显式释放；
/// PostgreSQL 的 xact lock 随事务提交/回滚自动释放，无需处理）。
pub(crate) async fn release<X: SqlExecutor + ?Sized>(db: &X) -> Result<(), OrmError> {
    if db.dialect() == Dialect::MySql {
        db.query(&format!("SELECT RELEASE_LOCK('{MYSQL_LOCK_NAME}')"))
            .await?;
    }
    Ok(())
}
