// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use std::time::Duration;

use async_trait::async_trait;

use crate::dialect::Dialect;

#[derive(Debug, Clone)]
pub struct Row {
    columns: Vec<String>,
    values: Vec<serde_json::Value>,
}

impl Row {
    /// Create a new Row with the given columns and values.
    pub fn new(columns: Vec<String>, values: Vec<serde_json::Value>) -> Self {
        debug_assert_eq!(
            columns.len(),
            values.len(),
            "columns and values must have the same length"
        );
        Self { columns, values }
    }

    pub fn get(&self, col: &str) -> Option<&serde_json::Value> {
        self.columns
            .iter()
            .position(|c| c == col)
            .and_then(|i| self.values.get(i))
    }

    pub fn columns(&self) -> &[String] {
        &self.columns
    }

    pub fn values(&self) -> &[serde_json::Value] {
        &self.values
    }

    /// 按列顺序逐对产出 `(列名, 值)`，用于跨分片合并 / 冷存轮转。
    pub fn iter(&self) -> impl Iterator<Item = (&str, &serde_json::Value)> {
        self.columns
            .iter()
            .map(String::as_str)
            .zip(self.values.iter())
    }
}

/// 事务内部实现。后端（sqlx / tiberius）实现它，`Transaction` 转发调用。
#[async_trait]
pub trait TransactionInner: Send {
    async fn execute(&mut self, sql: &str) -> Result<u64, RdbmsError>;
    async fn query(&mut self, sql: &str) -> Result<Vec<Row>, RdbmsError>;
    async fn execute_with(
        &mut self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<u64, RdbmsError>;
    async fn query_with(
        &mut self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError>;
    fn dialect(&self) -> Dialect;
    async fn commit(&mut self) -> Result<(), RdbmsError>;
    async fn rollback(&mut self) -> Result<(), RdbmsError>;
}

/// 无 backing 连接的事务（[`Transaction::new`]）执行 SQL 时的错误文案。
/// 这类事务只能作为空占位，执行任何语句都是编程错误 —— 必须报错而非
/// 静默返回 0 行影响，否则写操作会无声丢失。
const NO_BACKING: &str = "transaction has no backing connection (created via Transaction::new)";

/// 超时作废后的事务错误文案：底层事务已被丢弃并交由驱动/池回滚，
/// 之后任何操作（含 commit/rollback）都必须报错，绝不静默成功。
const POISONED: &str = "transaction already finished/poisoned: a previous statement timed out and the transaction was aborted";

fn poisoned_error() -> RdbmsError {
    RdbmsError::Database(POISONED.into())
}

/// 事务内部状态。`Poisoned` 表示某条语句超时后底层事务对象已被立即丢弃
/// （驱动/池据此排队回滚），wrapper 进入 fail-closed 终态。
enum TxSlot {
    Placeholder,
    Active(Box<dyn TransactionInner>),
    Poisoned,
}

pub struct Transaction {
    committed: bool,
    rolled_back: bool,
    /// 在 `with_inner` 时从 inner 拷贝，避免 `dialect(&self)` 这个同步方法
    /// 需要等待异步锁。
    dialect: Dialect,
    inner: tokio::sync::Mutex<TxSlot>,
}

/// 语句超时即 fail-closed：丢弃底层事务对象（驱动/池在 Drop 时排队回滚），
/// 并把 wrapper 置为 `Poisoned`，之后任何操作都报错。
fn poison_on_timeout<T>(slot: &mut TxSlot, res: Result<T, RdbmsError>) -> Result<T, RdbmsError> {
    if matches!(res, Err(RdbmsError::Timeout(_))) {
        *slot = TxSlot::Poisoned;
    }
    res
}

impl Transaction {
    /// 创建一个无 backing 连接的空事务。
    ///
    /// 只能作为占位符用于「不执行任何语句」的场景；在其中执行 SQL 会返回错误。
    /// 需要真正执行语句时用 [`Transaction::with_inner`] 或后端的 `transaction()`。
    pub fn new() -> Self {
        Self {
            committed: false,
            rolled_back: false,
            dialect: Dialect::Standard,
            inner: tokio::sync::Mutex::new(TxSlot::Placeholder),
        }
    }

    pub fn with_inner(inner: Box<dyn TransactionInner>) -> Self {
        let dialect = inner.dialect();
        Self {
            committed: false,
            rolled_back: false,
            dialect,
            inner: tokio::sync::Mutex::new(TxSlot::Active(inner)),
        }
    }

    /// 提交事务。
    ///
    /// 被超时作废（poisoned）的事务提交必须返回错误，绝不静默 `Ok(())`；
    /// 只有 [`Transaction::new`] 的空占位事务提交是空操作（`Ok(())`）。
    pub async fn commit(mut self) -> Result<(), RdbmsError> {
        if matches!(self.inner.get_mut(), TxSlot::Poisoned) {
            return Err(poisoned_error());
        }
        let res = match self.inner.get_mut() {
            TxSlot::Active(inner) => inner.commit().await,
            TxSlot::Placeholder | TxSlot::Poisoned => Ok(()),
        };
        if let Err(e) = res {
            if matches!(e, RdbmsError::Timeout(_)) {
                // 提交超时同样状态不确定：立即丢弃底层事务并作废，绝不再可用。
                *self.inner.get_mut() = TxSlot::Poisoned;
            }
            // 底层事务已在失败时被取出/作废；标记为已结束，
            // 避免 Drop 再按「未提交泄漏」告警并计一次泄漏。
            self.rolled_back = true;
            return Err(e);
        }
        self.committed = true;
        Ok(())
    }

    /// 回滚事务。被超时作废的事务返回错误（回滚已由驱动/池排队执行，
    /// 调用方不应把它当作正常回滚成功）。
    pub async fn rollback(mut self) -> Result<(), RdbmsError> {
        // 先置位：rollback 失败时底层连接通常也已作废，Drop 再按「未提交泄漏」
        // 告警只会误导（底层已无法回滚，告警也救不回来）。
        self.rolled_back = true;
        match self.inner.get_mut() {
            TxSlot::Poisoned => Err(poisoned_error()),
            TxSlot::Placeholder => Ok(()),
            TxSlot::Active(inner) => inner.rollback().await,
        }
    }
}

impl Default for Transaction {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl SqlExecutor for Transaction {
    async fn execute(&self, sql: &str) -> Result<u64, RdbmsError> {
        let mut guard = self.inner.lock().await;
        let res = match &mut *guard {
            TxSlot::Active(inner) => inner.execute(sql).await,
            TxSlot::Placeholder => Err(RdbmsError::Database(NO_BACKING.into())),
            TxSlot::Poisoned => Err(poisoned_error()),
        };
        poison_on_timeout(&mut guard, res)
    }

    async fn query(&self, sql: &str) -> Result<Vec<Row>, RdbmsError> {
        let mut guard = self.inner.lock().await;
        let res = match &mut *guard {
            TxSlot::Active(inner) => inner.query(sql).await,
            TxSlot::Placeholder => Err(RdbmsError::Database(NO_BACKING.into())),
            TxSlot::Poisoned => Err(poisoned_error()),
        };
        poison_on_timeout(&mut guard, res)
    }

    async fn execute_with(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<u64, RdbmsError> {
        let mut guard = self.inner.lock().await;
        let res = match &mut *guard {
            TxSlot::Active(inner) => inner.execute_with(sql, params).await,
            TxSlot::Placeholder => Err(RdbmsError::Database(NO_BACKING.into())),
            TxSlot::Poisoned => Err(poisoned_error()),
        };
        poison_on_timeout(&mut guard, res)
    }

    async fn query_with(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        let mut guard = self.inner.lock().await;
        let res = match &mut *guard {
            TxSlot::Active(inner) => inner.query_with(sql, params).await,
            TxSlot::Placeholder => Err(RdbmsError::Database(NO_BACKING.into())),
            TxSlot::Poisoned => Err(poisoned_error()),
        };
        poison_on_timeout(&mut guard, res)
    }

    /// 在**调用方已有的事务**里跑两条语句：不另开事务，也不提交 ——
    /// 原子边界归调用方，`insert(&tx, …)` 的语义就是「用我这个事务发这两条」。
    ///
    /// 全程持锁：若在两条语句之间放开，并发的 `tx.execute(…)`（同一条连接上的
    /// 另一个 INSERT）会把 `LAST_INSERT_ID()` 的值换成它插的那条 ——
    /// 正是本方法要挡的静默错值。
    async fn execute_then_query(
        &self,
        first: &str,
        first_params: &[serde_json::Value],
        second: &str,
    ) -> Result<Vec<Row>, RdbmsError> {
        let mut guard = self.inner.lock().await;
        let res = match &mut *guard {
            TxSlot::Active(inner) => match inner.execute_with(first, first_params).await {
                Ok(_) => inner.query(second).await,
                Err(e) => Err(e),
            },
            TxSlot::Placeholder => Err(RdbmsError::Database(NO_BACKING.into())),
            TxSlot::Poisoned => Err(poisoned_error()),
        };
        poison_on_timeout(&mut guard, res)
    }

    fn dialect(&self) -> Dialect {
        self.dialect
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.committed || self.rolled_back {
            return;
        }
        // 超时作废的事务底层已丢弃、回滚已由驱动/池排队，不算泄漏。
        if matches!(self.inner.get_mut(), TxSlot::Poisoned) {
            return;
        }
        // 这里只记日志与计数：Drop 里无法执行异步回滚，实际回滚依赖
        // 底层 sqlx / tiberius 事务在未提交时 Drop 自动回滚。
        crate::timeout::TRANSACTIONS_LEAKED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        tracing::warn!("transaction dropped without commit — rolling back");
    }
}

#[async_trait]
pub trait SqlExecutor: Send + Sync {
    /// 执行一条 SQL 语句，返回受影响行数。
    /// 用户提供的值请走 [`SqlExecutor::execute_with`]。
    async fn execute(&self, sql: &str) -> Result<u64, RdbmsError>;
    /// 查询多行。用户提供的值请走 [`SqlExecutor::query_with`]。
    async fn query(&self, sql: &str) -> Result<Vec<Row>, RdbmsError>;
    /// 参数化执行，防注入。无法绑定参数的后端返回错误。
    async fn execute_with(
        &self,
        _sql: &str,
        _params: &[serde_json::Value],
    ) -> Result<u64, RdbmsError> {
        Err(RdbmsError::Database(
            "parameterized execute not supported by this backend".into(),
        ))
    }
    /// 参数化查询，防注入。无法绑定参数的后端返回错误。
    async fn query_with(
        &self,
        _sql: &str,
        _params: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        Err(RdbmsError::Database(
            "parameterized query not supported by this backend".into(),
        ))
    }
    /// 写路径且需要返回结果（`INSERT ... RETURNING` / `OUTPUT INSERTED`）。
    /// 默认委托给 [`SqlExecutor::query_with`]；只有读写分离路由需要覆写，
    /// 否则写语句会被路由到从库。
    async fn query_write(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        self.query_with(sql, params).await
    }
    /// 在**同一条连接**上先执行 `first`、再执行 `second`（查询），两者原子。
    ///
    /// 存在的理由：MySQL 的 `LAST_INSERT_ID()` 是**连接作用域**的 ——
    /// 池下两次独立取用可能落到不同连接、取回别的会话刚插入的值（静默错值），
    /// 所以 `insert` 的两步式主键回填必须落在同一条连接上。
    ///
    /// 默认实现返回「不支持」。三种覆写：
    /// - [`Transaction`] —— **直接在自己身上跑两条**（它本来就在一条连接上的事务里）
    /// - 需要两步式的客户端（如 `ecat-data-sqlx` 的 `SqlxClient`）—— **开一个事务，跑完提交**
    /// - 一步式后端（MSSQL 的 `OUTPUT INSERTED`、PG/SQLite 的 `RETURNING`）—— 用不到，不覆写
    async fn execute_then_query(
        &self,
        _first: &str,
        _first_params: &[serde_json::Value],
        _second: &str,
    ) -> Result<Vec<Row>, RdbmsError> {
        Err(RdbmsError::Database(
            "this backend cannot run two statements atomically on one connection".into(),
        ))
    }
    /// 开一个事务供批量写/迁移使用。
    ///
    /// `Ok(None)` 表示该执行器不提供新事务（默认实现；`Transaction` 本身也在
    /// 调用方事务里，直接在当前执行器上跑即可）。`Err` 是真正的连接/开事务错误，
    /// 调用方不得吞掉它再退回直连。
    async fn begin_transaction(&self) -> Result<Option<Transaction>, RdbmsError> {
        Ok(None)
    }
    /// 本执行器背后的数据库方言。
    fn dialect(&self) -> Dialect;
}

#[async_trait]
pub trait RdbmsClient: SqlExecutor {
    async fn transaction(&self) -> Result<Transaction, RdbmsError>;

    /// 副本延迟探针。`None` = 该后端不提供（默认），或此刻探测不出结果
    /// （无复制、`Seconds_Behind_*` 为 NULL）；路由按「未知就不跳过」处理。
    async fn replica_lag(&self) -> Option<Duration> {
        None
    }

    /// 该客户端**配置的最大**连接数（预算校验用）；`None` = 后端不报告
    /// （默认）。预算校验（`ecat-data-sharding` 的 `validate_pool_budget`）
    /// 对 `None` 按「未知」跳过，不会当成 0 连接。
    fn pool_size(&self) -> Option<u32> {
        None
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RdbmsError {
    #[error("database error: {0}")]
    Database(String),
    #[error("connection error: {0}")]
    Connection(String),
    #[error("configuration error: {0}")]
    Config(String),
    #[error("timeout: {0}")]
    Timeout(String),
    /// 读写分离路由：副本全部不可用，且未开启降级读主
    /// （[`crate::RdbmsRouting`]）。
    #[error("no available replica")]
    NoAvailableReplica,
}

// 测试独立成文件：本文件紧贴 500 行上限（项目硬规则），内联测试会顶过。
#[cfg(test)]
mod tests;
