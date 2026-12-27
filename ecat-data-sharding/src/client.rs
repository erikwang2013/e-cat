// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 键绑定的单分片客户端：六个 `SqlExecutor` 方法与 `transaction` 委托给分片客户端；
//! 若端点配置了 `physical_table`，所有 SQL（含事务内语句）先经过保守表名改写。
use std::borrow::Cow;
use std::sync::Arc;

use async_trait::async_trait;
use ecat_data::{
    Dialect, RdbmsClient, RdbmsError, Row, SqlExecutor, Transaction, TransactionInner,
};
use serde_json::Value;

use crate::rewrite::{RewriteError, rewrite_table};

/// 绑定到某个分片的客户端；由 [`crate::ShardRouter::for_key`] 产生。
pub struct KeyedClient {
    client: Arc<dyn RdbmsClient>,
    table: String,
    physical_table: Option<String>,
}

impl KeyedClient {
    pub(crate) fn new(
        client: Arc<dyn RdbmsClient>,
        table: String,
        physical_table: Option<String>,
    ) -> Self {
        // 覆盖与逻辑表名相同等价于无覆盖：走原样直通路径。
        let physical_table = physical_table.filter(|physical| physical != &table);
        Self {
            client,
            table,
            physical_table,
        }
    }

    /// 本次工作单元所属的表名（逻辑表名）。
    pub fn table(&self) -> &str {
        &self.table
    }

    /// 该分片生效的物理表名覆盖；`None` 表示与逻辑表名一致、SQL 原样下发。
    pub fn physical_table(&self) -> Option<&str> {
        self.physical_table.as_deref()
    }

    /// 底层客户端；双写用它判断两侧是否同一物理目标。
    #[cfg(feature = "migrate")]
    pub(crate) fn client(&self) -> &Arc<dyn RdbmsClient> {
        &self.client
    }

    fn rewrite<'a>(&self, sql: &'a str) -> Result<Cow<'a, str>, RdbmsError> {
        match self.physical_table.as_deref() {
            None => Ok(Cow::Borrowed(sql)),
            Some(physical) => rewrite_table(sql, &self.table, physical)
                .map(Cow::Owned)
                .map_err(|error| rewrite_failed(&self.table, error)),
        }
    }
}

fn rewrite_failed(table: &str, error: RewriteError) -> RdbmsError {
    RdbmsError::Database(format!(
        "shard SQL rewrite failed for table `{table}`: {error}"
    ))
}

#[async_trait]
impl SqlExecutor for KeyedClient {
    async fn execute(&self, sql: &str) -> Result<u64, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.client.execute(sql.as_ref()).await
    }
    async fn query(&self, sql: &str) -> Result<Vec<Row>, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.client.query(sql.as_ref()).await
    }
    async fn execute_with(&self, sql: &str, params: &[Value]) -> Result<u64, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.client.execute_with(sql.as_ref(), params).await
    }
    async fn query_with(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.client.query_with(sql.as_ref(), params).await
    }
    async fn query_write(&self, sql: &str, params: &[Value]) -> Result<Vec<Row>, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.client.query_write(sql.as_ref(), params).await
    }
    async fn execute_then_query(
        &self,
        first: &str,
        first_params: &[Value],
        second: &str,
    ) -> Result<Vec<Row>, RdbmsError> {
        // 两条语句都先改写；任一失败则在执行任何语句前报错。
        let first = self.rewrite(first)?;
        let second = self.rewrite(second)?;
        self.client
            .execute_then_query(first.as_ref(), first_params, second.as_ref())
            .await
    }
    fn dialect(&self) -> Dialect {
        self.client.dialect()
    }
}

#[async_trait]
impl RdbmsClient for KeyedClient {
    async fn transaction(&self) -> Result<Transaction, RdbmsError> {
        let tx = self.client.transaction().await?;
        let Some(physical) = &self.physical_table else {
            return Ok(tx);
        };
        Ok(Transaction::with_inner(Box::new(RewritingTransaction {
            inner: Some(tx),
            table: self.table.clone(),
            physical: physical.clone(),
        })))
    }
}

/// 包一层底层 `Transaction`，让事务内的每条语句也走物理表名改写。
///
/// `TransactionInner` 没有 `execute_then_query`：外层 `Transaction` 会拆成
/// `execute_with(first)` + `query(second)`，两条都改写，但第二条改写失败发生在
/// 第一条已执行之后（调用方需回滚整个事务）。
struct RewritingTransaction {
    inner: Option<Transaction>,
    table: String,
    physical: String,
}

impl RewritingTransaction {
    fn rewrite<'a>(&self, sql: &'a str) -> Result<Cow<'a, str>, RdbmsError> {
        rewrite_table(sql, &self.table, &self.physical)
            .map(Cow::Owned)
            .map_err(|error| rewrite_failed(&self.table, error))
    }

    fn inner(&self) -> Result<&Transaction, RdbmsError> {
        self.inner
            .as_ref()
            .ok_or_else(|| RdbmsError::Database("rewriting transaction is already closed".into()))
    }
}

#[async_trait]
impl TransactionInner for RewritingTransaction {
    async fn execute(&mut self, sql: &str) -> Result<u64, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.inner()?.execute(sql.as_ref()).await
    }

    async fn query(&mut self, sql: &str) -> Result<Vec<Row>, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.inner()?.query(sql.as_ref()).await
    }

    async fn execute_with(&mut self, sql: &str, params: &[Value]) -> Result<u64, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.inner()?.execute_with(sql.as_ref(), params).await
    }

    async fn query_with(&mut self, sql: &str, params: &[Value]) -> Result<Vec<Row>, RdbmsError> {
        let sql = self.rewrite(sql)?;
        self.inner()?.query_with(sql.as_ref(), params).await
    }

    fn dialect(&self) -> Dialect {
        self.inner
            .as_ref()
            .map(Transaction::dialect)
            .unwrap_or(Dialect::Standard)
    }

    async fn commit(&mut self) -> Result<(), RdbmsError> {
        match self.inner.take() {
            Some(inner) => inner.commit().await,
            None => Ok(()),
        }
    }

    async fn rollback(&mut self) -> Result<(), RdbmsError> {
        match self.inner.take() {
            Some(inner) => inner.rollback().await,
            None => Ok(()),
        }
    }
}
