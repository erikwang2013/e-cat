// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use ecat_circuit_breaker::{Breaker, BreakerConfig, BreakerError, BreakerState};
use ecat_errors::{Error, ErrorCode};

use crate::dialect::Dialect;
use crate::rdbms::{RdbmsClient, RdbmsError, Row, SqlExecutor, Transaction};

/// 给任意 [`SqlExecutor`] 包一层熔断。
///
/// **每个端点各包一个** —— 不是包在路由外层：那样单个从库故障会误熔断整条链路
/// （spec:225）。熔断打开时**内层一次都不会被调用**。
pub struct CircuitBreakerExecutor<S> {
    inner: S,
    breaker: Breaker,
}

impl<S> CircuitBreakerExecutor<S> {
    pub fn new(inner: S, cfg: BreakerConfig) -> Self {
        Self {
            inner,
            breaker: Breaker::new(cfg),
        }
    }

    /// 供 `RdbmsRouting` 跳过已熔断的端点。
    pub fn state(&self) -> BreakerState {
        self.breaker.state()
    }

    pub fn inner(&self) -> &S {
        &self.inner
    }
}

/// 哪些后端错误算「后端不可用」：只有连接失败与超时计入熔断窗口。
/// 语法错误 / 唯一键冲突 / 坏数据（`Database`）是请求自身的问题，
/// 计入失败会在健康主库上被 5 条普通 SQL 报错打满熔断。
pub(crate) fn is_backend_failure(e: &RdbmsError) -> bool {
    matches!(e, RdbmsError::Connection(_) | RdbmsError::Timeout(_))
}

/// 熔断器错误的映射：后端自身的错误**原样透出** —— 熔断只决定「调不调用」，
/// 不改写后端报错。熔断打开/探测耗尽时后端根本没被调用，报「连接不可用」。
/// （`RdbmsRouting` 的端点与 Redis / ClickHouse 的包装层复用同一套映射，故公开。）
pub fn map_breaker_error(e: BreakerError<RdbmsError>) -> RdbmsError {
    match e {
        BreakerError::Inner(inner) => inner,
        other => RdbmsError::Connection(other.to_string()),
    }
}

/// `ecat_errors::Error` 侧的同一套映射（六个非 RDBMS trait 用的错误类型）。
///
/// 与 [`map_breaker_error`] 分开是因为 `ecat_errors::Error` 与 `BreakerError`
/// **都是外部类型**，写不出统一的 `From` 实现（孤儿规则），只能各来一个函数。
/// `reason` 是后端标识（如 `"redis"`），进 `Error::reason`。
pub fn breaker_error_to_backend_error(e: BreakerError<Error>, reason: &'static str) -> Error {
    match e {
        BreakerError::Inner(inner) => inner,
        other => Error::new(ErrorCode::Unavailable, reason, other.to_string()),
    }
}

#[async_trait]
impl<S: SqlExecutor> SqlExecutor for CircuitBreakerExecutor<S> {
    async fn execute(&self, sql: &str) -> Result<u64, RdbmsError> {
        // 闭包**按需构造 future**：熔断打开时内层根本没被碰。
        self.breaker
            .call_classified(|| self.inner.execute(sql), is_backend_failure)
            .await
            .map_err(map_breaker_error)
    }

    async fn query(&self, sql: &str) -> Result<Vec<Row>, RdbmsError> {
        self.breaker
            .call_classified(|| self.inner.query(sql), is_backend_failure)
            .await
            .map_err(map_breaker_error)
    }

    async fn execute_with(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<u64, RdbmsError> {
        self.breaker
            .call_classified(|| self.inner.execute_with(sql, params), is_backend_failure)
            .await
            .map_err(map_breaker_error)
    }

    async fn query_with(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        self.breaker
            .call_classified(|| self.inner.query_with(sql, params), is_backend_failure)
            .await
            .map_err(map_breaker_error)
    }

    /// 写路径的返回行查询：同样受熔断保护 —— 熔断打开的端点连写也不该碰。
    async fn query_write(
        &self,
        sql: &str,
        params: &[serde_json::Value],
    ) -> Result<Vec<Row>, RdbmsError> {
        self.breaker
            .call_classified(|| self.inner.query_write(sql, params), is_backend_failure)
            .await
            .map_err(map_breaker_error)
    }

    async fn execute_then_query(
        &self,
        first: &str,
        first_params: &[serde_json::Value],
        second: &str,
    ) -> Result<Vec<Row>, RdbmsError> {
        self.breaker
            .call_classified(
                || self.inner.execute_then_query(first, first_params, second),
                is_backend_failure,
            )
            .await
            .map_err(map_breaker_error)
    }

    /// 纯本地判断，不会失败，也不该被「熔断」影响 —— 直接委托。
    fn dialect(&self) -> Dialect {
        self.inner.dialect()
    }

    /// 事务能力委托内层（批量写/迁移据此决定是否开事务）；不经熔断。
    async fn begin_transaction(&self) -> Result<Option<Transaction>, RdbmsError> {
        self.inner.begin_transaction().await
    }
}

#[async_trait]
impl<S: RdbmsClient> RdbmsClient for CircuitBreakerExecutor<S> {
    /// 事务**不经熔断**，直接委托内层。
    ///
    /// 两件事要分清：
    /// - **把熔断套到事务上** —— 要在 `TransactionInner` 层面再包一层，代价大于收益（不做）
    /// - **把 `transaction()` 委托给内层** —— 就是这三行（要做）：端点要能装进
    ///   `Arc<dyn RdbmsClient>`，而事务天然走 primary，失败由 SQL 层报错。
    async fn transaction(&self) -> Result<Transaction, RdbmsError> {
        self.inner.transaction().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dialect::Dialect;
    use crate::rdbms::{RdbmsClient, RdbmsError, Row, SqlExecutor, Transaction};
    use async_trait::async_trait;
    use ecat_circuit_breaker::{BreakerConfig, BreakerError, BreakerState};
    use ecat_errors::{Error, ErrorCode};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Clone, Copy)]
    enum Fail {
        None,
        Connection,
        Database,
    }

    /// 假执行器：**每一次真正落到内层的调用**都记一笔；
    /// `fail` 决定它报错还是成功。`dialect()` 是纯本地判断，不计入。
    struct FakeExecutor {
        calls: Arc<AtomicUsize>,
        fail: Fail,
    }

    impl FakeExecutor {
        fn new(fail: bool) -> (Self, Arc<AtomicUsize>) {
            Self::with_fail(if fail { Fail::Connection } else { Fail::None })
        }

        fn with_fail(fail: Fail) -> (Self, Arc<AtomicUsize>) {
            let calls = Arc::new(AtomicUsize::new(0));
            (
                Self {
                    calls: Arc::clone(&calls),
                    fail,
                },
                calls,
            )
        }

        fn record<T>(&self, ok: T) -> Result<T, RdbmsError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match self.fail {
                Fail::None => Ok(ok),
                Fail::Connection => Err(RdbmsError::Connection("backend down".into())),
                Fail::Database => Err(RdbmsError::Database("unique violation".into())),
            }
        }
    }

    #[async_trait]
    impl SqlExecutor for FakeExecutor {
        async fn execute(&self, _sql: &str) -> Result<u64, RdbmsError> {
            self.record(1)
        }
        async fn query(&self, _sql: &str) -> Result<Vec<Row>, RdbmsError> {
            self.record(vec![])
        }
        async fn execute_with(
            &self,
            _sql: &str,
            _params: &[serde_json::Value],
        ) -> Result<u64, RdbmsError> {
            self.record(1)
        }
        async fn query_with(
            &self,
            _sql: &str,
            _params: &[serde_json::Value],
        ) -> Result<Vec<Row>, RdbmsError> {
            self.record(vec![])
        }
        async fn query_write(
            &self,
            _sql: &str,
            _params: &[serde_json::Value],
        ) -> Result<Vec<Row>, RdbmsError> {
            self.record(vec![])
        }
        async fn execute_then_query(
            &self,
            _first: &str,
            _first_params: &[serde_json::Value],
            _second: &str,
        ) -> Result<Vec<Row>, RdbmsError> {
            self.record(vec![])
        }
        fn dialect(&self) -> Dialect {
            Dialect::Sqlite
        }
    }

    #[async_trait]
    impl RdbmsClient for FakeExecutor {
        async fn transaction(&self) -> Result<Transaction, RdbmsError> {
            self.record(Transaction::new())
        }
    }

    /// `transaction()` **委托内层、不经熔断** —— 委托 ≠ 熔断。
    ///
    /// 端点要能装进 `Arc<dyn RdbmsClient>`，所以这个委托必须在；
    /// 而把熔断套到事务上要在 `TransactionInner` 层面再包一层（代价大于收益，不做）。
    #[tokio::test]
    async fn transaction_delegates_without_going_through_the_breaker() {
        let (inner, calls) = FakeExecutor::new(true);
        let exec = CircuitBreakerExecutor::new(inner, BreakerConfig::default());

        assert!(exec.transaction().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1, "必须委托给内层");
        assert_eq!(exec.state(), BreakerState::Closed);

        // 累计 6 次事务失败：若 transaction() 走了熔断，状态早该 Open
        for _ in 0..5 {
            assert!(exec.transaction().await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 6);
        assert_eq!(
            exec.state(),
            BreakerState::Closed,
            "事务失败不得计入熔断窗口（熔断器根本没被碰）"
        );
    }

    /// 熔断打开后，内层**一次都不该被调用** —— 这才叫熔断，
    /// 否则只是「快速失败的转发」。
    #[tokio::test]
    async fn open_breaker_never_reaches_the_inner_executor() {
        let (inner, calls) = FakeExecutor::new(true);
        let exec = CircuitBreakerExecutor::new(inner, BreakerConfig::default());

        // 5 次失败 → 窗口总数 5、失败率 1.0 ≥ 0.5 → Open
        for _ in 0..5 {
            assert!(exec.query("SELECT 1").await.is_err());
        }
        assert_eq!(exec.state(), BreakerState::Open);

        // 清零：接下来六个方法只要有一次落到内层，计数就不再是 0
        calls.store(0, Ordering::SeqCst);
        assert!(exec.execute("UPDATE t SET x = 1").await.is_err());
        assert!(exec.query("SELECT 1").await.is_err());
        assert!(exec.execute_with("UPDATE t SET x = ?", &[]).await.is_err());
        assert!(exec.query_with("SELECT ?", &[]).await.is_err());
        assert!(
            exec.query_write("INSERT INTO t (v) VALUES (?) RETURNING id", &[])
                .await
                .is_err()
        );
        let err = exec
            .execute_then_query(
                "INSERT INTO t (v) VALUES (?)",
                &[],
                "SELECT LAST_INSERT_ID()",
            )
            .await
            .unwrap_err();
        // 熔断打开时后端根本没被调用，报「连接不可用」
        assert!(err.to_string().contains("circuit breaker"), "got: {err}");

        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "熔断打开后内层不得被调用（否则只是快速失败的转发）"
        );
    }

    /// 熔断只看「后端答不答」：`Ok` 记成功；只有连接失败/超时记失败，
    /// 普通 SQL 错误（`Database`，如唯一键冲突）不该熔断健康的后端。
    #[tokio::test]
    async fn inner_errors_count_as_failures() {
        let (inner, calls) = FakeExecutor::new(false);
        let ok = CircuitBreakerExecutor::new(inner, BreakerConfig::default());
        for _ in 0..6 {
            ok.query_write("INSERT INTO t (v) VALUES (?) RETURNING id", &[])
                .await
                .unwrap();
        }
        assert_eq!(ok.state(), BreakerState::Closed, "成功不得触发熔断");
        assert_eq!(calls.load(Ordering::SeqCst), 6);

        let (inner, _) = FakeExecutor::new(true);
        let bad = CircuitBreakerExecutor::new(inner, BreakerConfig::default());
        for _ in 0..5 {
            assert!(bad.execute_with("UPDATE t SET x = ?", &[]).await.is_err());
        }
        assert_eq!(bad.state(), BreakerState::Open, "连接失败必须计入失败");
    }

    #[tokio::test]
    async fn database_errors_do_not_open_the_breaker() {
        let (inner, calls) = FakeExecutor::with_fail(Fail::Database);
        let exec = CircuitBreakerExecutor::new(inner, BreakerConfig::default());

        for _ in 0..5 {
            let err = exec
                .execute_with("INSERT INTO t (v) VALUES (?)", &[])
                .await
                .unwrap_err();
            assert!(matches!(err, RdbmsError::Database(_)), "got: {err:?}");
        }
        assert_eq!(exec.state(), BreakerState::Closed, "普通数据库错误不得熔断");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            5,
            "错误必须原样透出且照常执行"
        );

        // 后续调用仍直达内层（没被快速失败挡住）。
        assert!(exec.query("SELECT 1").await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 6);
    }

    #[test]
    fn classification_only_counts_connectivity_errors() {
        assert!(is_backend_failure(&RdbmsError::Connection("x".into())));
        assert!(is_backend_failure(&RdbmsError::Timeout("x".into())));
        assert!(!is_backend_failure(&RdbmsError::Database("x".into())));
        assert!(!is_backend_failure(&RdbmsError::Config("x".into())));
        assert!(!is_backend_failure(&RdbmsError::NoAvailableReplica));
    }

    /// 熔断状态可被外部读取（`RdbmsRouting` 靠它跳端点）；
    /// `dialect()` 不走熔断，熔断打开也照常返回。
    #[tokio::test]
    async fn breaker_state_is_readable() {
        let (inner, _) = FakeExecutor::new(true);
        let exec = CircuitBreakerExecutor::new(inner, BreakerConfig::default());
        assert_eq!(exec.state(), BreakerState::Closed);

        for _ in 0..5 {
            assert!(exec.execute("UPDATE t SET x = 1").await.is_err());
        }
        assert_eq!(exec.state(), BreakerState::Open);
        assert_eq!(exec.dialect(), Dialect::Sqlite);
        assert_eq!(exec.inner().dialect(), Dialect::Sqlite);
    }

    /// `ecat_errors::Error` 侧的映射，三个分支各一条：`Inner` **原样透出**
    /// （熔断只决定「调不调用」，不改写后端报错）；`Open` / `ProbesExhausted`
    /// 归成 `Unavailable` + 组件标识 —— 这两种情况内层根本没被调用，
    /// 拿不到内层错误，也不该让调用方以为后端答了话。
    #[test]
    fn breaker_error_to_backend_error_maps_all_three_variants() {
        let inner = Error::new(ErrorCode::DeadlineExceeded, "redis", "connect timed out");
        let passthrough = breaker_error_to_backend_error(BreakerError::Inner(inner), "redis");
        assert_eq!(passthrough.code, ErrorCode::DeadlineExceeded);
        assert_eq!(passthrough.reason, "redis");
        assert_eq!(passthrough.message, "connect timed out");

        let open = breaker_error_to_backend_error(BreakerError::Open, "clickhouse");
        assert_eq!(open.code, ErrorCode::Unavailable);
        assert_eq!(open.reason, "clickhouse");
        assert_eq!(open.message, "circuit breaker is open");

        let probes = breaker_error_to_backend_error(BreakerError::ProbesExhausted, "clickhouse");
        assert_eq!(probes.code, ErrorCode::Unavailable);
        assert_eq!(probes.reason, "clickhouse");
        assert_eq!(probes.message, "circuit breaker: too many probes");
    }
}
