# 大数据读写模式设计：Flink 直写 Doris 与 Flink + Paimon + Doris

- 日期：2026-12-28
- 状态：待评审（设计稿，不含实现）
- 适用版本：e-cat 12.0.0 之后；所有新增能力按 opt-in feature 默认关闭
- 关联现有能力：`ecat-data-flink`（Flink SQL Gateway REST v1 客户端）、
  `ecat-data-sqlx`（`mysql_compat: "doris"`）、`ecat` 聚合 crate

## 0. 摘要

为「大数据查询和读写」提供两条显式、默认关闭的接入路径：

- **模式 A：Flink 直写 Doris** — Flink SQL 作业（实时流或批）把 Source 清洗/聚合后直接写入
  Doris 内表；应用通过 `ecat-data-sqlx` 的 MySQL 协议（`mysql_compat: "doris"`）读写和查询。
- **模式 B：Flink + Paimon + Doris** — Flink 把 ODS/DWD 写入 Paimon（对象存储湖表），Paimon
  作为单一事实源；Flink 再从 Paimon 聚合/物化到 Doris 内表作为热查询服务层，低频即席查询
  可由 Doris 的 Paimon 外部 catalog 直读（该 catalog 由 Doris 运维配置，不由 e-cat 管理）。

三条硬决策：

1. **默认零影响**：新增代码全部放在默认关闭的 Cargo feature 与独立模块里；
   默认构建零新增依赖、零行为变化、零公开 API 变化。
2. **e-cat 不做执行引擎与存储引擎**：不调度 Flink 集群、不实现 CDC、不管理 Paimon
   compaction/checkpoint、不部署 Doris FE/BE。e-cat 只负责**配置校验、Flink SQL 语句构建、
   Flink SQL Gateway 作业生命周期控制、Doris 查询访问**。
3. **两条模式都是显式选择**：不做运行时自动切换，也不因为启用了 Flink 就默认写任何表。

## 1. 现状

- `ecat-data-flink::FlinkClient` 已有：懒创建并复用 SQL Gateway session、`query`/`execute`
  全流程等待操作 `FINISHED`（默认 30s 超时，可配置）、熔断/并发上限、`session_properties`
  原样下发、404 session 失效处理；`execute` 恒返回 0 且不拉结果；不支持事务与参数绑定。
- 持续运行的流式 `INSERT` 作业当前没有被显式建模为可返回句柄/状态/取消的操作。
- `ecat-data-sqlx::SqlxClient` 已支持 `mysql_compat: "doris" | "starrocks"`，Doris FE MySQL
  端口（默认 9030）可直接作为 `SqlExecutor`/`RdbmsClient` 使用。
- Paimon 没有独立客户端，只能通过 Flink/Spark/StarRocks/Doris 访问；e-cat 目前没有任何
  Doris/Paimon 的 Flink SQL 配置构建或校验辅助。
- `ecat` 聚合 crate 未导出 `ecat-data-flink` / `ecat-data-sqlx`，默认 feature 仍只有
  `http` + `grpc`。

## 2. 目标与非目标

### 目标

- 用类型化配置生成**可校验、可测试、凭据脱敏**的 Flink SQL DDL/DML，覆盖：
  - Doris sink（Flink 表映射 + 目标 Doris 表标识）与 `INSERT INTO ... SELECT ...`；
  - Paimon catalog 与 Paimon 表（主键、分区、选项）DDL 与 `INSERT`；
  - 模式 B 的 Paimon → Doris 物化写入口（同一套 Doris sink 构建设施）。
- 给 Flink SQL Gateway 增加显式作业控制 API：提交语句返回句柄、查询状态、等待完成
  （带超时）、取消操作；不改变现有 `execute`/`query` 语义。
- 提供 Doris 读写便捷入口与真机门禁；保持全部能力 opt-in、默认关闭。

### 非目标

- 不实现 Flink 作业调度平台、savepoint/checkpoint 管理、CDC 连接器、Doris 建表/分桶
  调优或 Paimon compaction。
- 不解析任意 SQL：`select_sql` 是调用方提供的受信 SQL（与 ORM `filter_raw`/`join`
  同一信任边界）；本计划只校验标识符、选项键与字符串字面量。
- 不在 e-cat 内自动根据数据规模/延迟选择模式，也不做双写对账。
- 不新增外部 crate 依赖；不改变 `ecat-data-flink` 默认行为与 30s 既有超时/熔断外壳。

## 3. 两种模式：什么时候启用

| 维度 | 模式 A：Flink 直写 Doris | 模式 B：Flink + Paimon + Doris |
|---|---|---|
| 数据流 | Source → Flink ETL → Doris 内表 | Source → Flink → Paimon（对象存储）→ Doris 服务层 |
| 存储角色 | Doris 是唯一事实源与查询引擎 | Paimon 是事实源/明细湖；Doris 是加速与服务层 |
| 延迟 | 秒级（Stream Load 微批） | 秒到分钟级（checkpoint、Paimon 提交/compaction、catalog 刷新） |
| 历史/重算 | 依赖源端重放；Doris 保留热窗口 | 原始明细长期留湖，可重放/回算/时间旅行 |
| 多引擎共享 | 基本仅 Doris/BI | Flink 流批、Spark、Trino、Doris/StarRocks 可读同一份 Paimon |
| 运维复杂度 | 低 | 高（对象存储、Paimon catalog、compaction、checkpoint） |
| 存储成本 | 中高 | 低（湖存储便宜，Doris 只放热窗口/聚合） |

**优先模式 A**：实时看板/报表/高并发 OLAP、数据以聚合/宽表为主、热保留 7–30 天、单一下游、
团队希望组件少。

**优先模式 B**：原始明细需长期留存/审计/回算、日增量大、多引擎或多下游共享、需要 schema
演进/快照、流批一体。

**推荐默认**：实时服务层用 Doris 内表；有重放/多引擎需求时 Paimon 做事实源，Doris 从 Paimon
派生服务层。 Doris 的 Paimon 外部 catalog 只用于低频即席/探索查询，不扛高并发看板。

## 4. 组件与 feature 边界

| Crate / feature | 默认 | 职责 |
|---|---|---|
| `ecat-data-flink` feature `jobs` | 关 | 语句提交句柄、状态、等待、取消 |
| `ecat-data-flink` feature `doris` | 关 | `DorisSinkConfig`、Doris sink Flink DDL、`INSERT ... SELECT` 构建 |
| `ecat-data-flink` feature `paimon` | 关 | `PaimonCatalogConfig` / `PaimonTableConfig`、Paimon Flink DDL/INSERT 构建 |
| `ecat-data-flink` feature `metrics` | 现状 | 不变 |
| `ecat-data-sqlx` 无新 feature | 现状 | 新增 `connect_doris` 便捷构造（加性 API）；Doris 查询/写入走现有 `SqlxClient` |
| `ecat` feature `flink` | 关 | 可选依赖 `ecat-data-flink` + 重导出 `ecat::data::flink` |
| `ecat` feature `sqlx` | 关 | 可选依赖 `ecat-data-sqlx` + 重导出 `ecat::data::sqlx` |
| `ecat` feature `flink-doris` | 关 | `flink` + `sqlx` + `ecat-data-flink/{doris,jobs}`（模式 A） |
| `ecat` feature `flink-paimon-doris` | 关 | `flink-doris` + `ecat-data-flink/paimon`（模式 B） |

`ecat` 默认 feature 保持 `["http", "grpc"]` 不变；`ecat-data-flink` 新 feature 均不在 default。

## 5. API 契约

### 5.1 共享 SQL 校验与 `FlinkColumn`

- 标识符：`[A-Za-z_][A-Za-z0-9_]*`，qualified 用 `ident.ident`；不合法返回
  `RdbmsError::Config`。
- 选项键：`[A-Za-z0-9_.-]+`；值拒绝 NUL/CR/LF，单引号按 SQL 规则翻倍后生成
  `'key' = 'value'`。
- `FlinkColumn { name, sql_type }`：`sql_type` 仅允许安全类型 token 字符
  （字母/数字/下划线/空格/`(),<>[].`），拒绝引号、分号、注释与换行。
- 所有构建函数返回 `Result<String, RdbmsError>`，输入不合法时 fail-closed。

### 5.2 `jobs`：Flink 语句生命周期

```rust
pub struct StatementHandle { /* session, operation */ }
impl StatementHandle {
    pub fn session(&self) -> &str;
    pub fn operation(&self) -> &str;
}
pub enum StatementStatus {
    Initialized,
    Running,
    Finished,
    Error(String),
    Canceled,
}
impl FlinkClient {
    pub async fn submit_statement(&self, sql: &str) -> Result<StatementHandle, RdbmsError>;
    pub async fn statement_status(&self, handle: &StatementHandle) -> Result<StatementStatus, RdbmsError>;
    pub async fn wait_statement(&self, handle: &StatementHandle, timeout: std::time::Duration) -> Result<(), RdbmsError>;
    pub async fn cancel_statement(&self, handle: &StatementHandle) -> Result<(), RdbmsError>;
}
```

- `submit_statement` 只做 session 获取 + `POST statements`，**不轮询状态、不拉结果**；失败按现有
  失败路径关闭 session。
- `statement_status` 映射 Gateway 的 `INITIALIZED/RUNNING/FINISHED/ERROR/CANCELED`；
  `ERROR` 带可选 `error` 文本；未知状态返回 `RdbmsError::Database`。
- `wait_statement` 以 `POLL_INTERVAL` 轮询直到 `FINISHED`；`ERROR`/`CANCELED` 返回
  `RdbmsError::Database`（含状态与详情）；超过 `timeout` 返回 `RdbmsError::Timeout`。
- `cancel_statement` 调用 Gateway 的 operation cancel 端点，2xx 即成功（允许空响应体），
  非 2xx 透出状态码与响应体；不自动重放提交类操作。
- 现有 `execute`/`query` 不发散、不改变语义。

### 5.3 `doris`：Flink Doris sink 配置与 SQL

```rust
pub struct DorisSinkConfig {
    pub fenodes: String,              // host:port[,host:port]
    pub table_identifier: String,     // db.table
    pub username: Option<String>,
    pub password: Option<String>,     // Debug 脱敏
    pub label_prefix: Option<String>,
    pub enable_2pc: Option<bool>,
    pub flush_interval_ms: Option<u64>,
    pub flush_max_rows: Option<u64>,
    pub flush_max_bytes: Option<u64>,
    pub max_retries: Option<u32>,
    pub parallelism: Option<u32>,
}
impl DorisSinkConfig {
    pub fn validate(&self) -> Result<(), RdbmsError>;
    pub fn to_flink_options(&self) -> Result<Vec<(String, String)>, RdbmsError>;
    pub fn create_table_sql(&self, table: &str, columns: &[FlinkColumn]) -> Result<String, RdbmsError>;
    pub fn insert_select_sql(&self, table: &str, select_sql: &str) -> Result<String, RdbmsError>;
}
```

- Flink 选项键固定映射：`connector=doris`、`fenodes`、`table.identifier`、`username`、
  `password`、`sink.label-prefix`、`sink.enable-2pc`、`sink.buffer-flush.interval-ms`、
  `sink.buffer-flush.max-rows`、`sink.buffer-flush.max-bytes`、`sink.max-retries`、
  `sink.parallelism`；可选字段未设置则省略。
- `create_table_sql` 生成 `CREATE TABLE <table> (列...) WITH ('connector'='doris', ...)`，
  不创建真实 Doris 表；`insert_select_sql` 生成
  `INSERT INTO <table>\n<select_sql>`（trim 后非空校验）。
- `Debug` 对 `password` 输出 `"***"`；序列化拒绝未知字段（`deny_unknown_fields`）。

### 5.4 `paimon`：Paimon catalog/表配置与 SQL

```rust
pub struct PaimonCatalogConfig {
    pub name: String,
    pub warehouse: String,
    #[serde(default)] pub options: BTreeMap<String, String>,
}
impl PaimonCatalogConfig {
    pub fn validate(&self) -> Result<(), RdbmsError>;
    pub fn create_catalog_sql(&self) -> Result<String, RdbmsError>;
}

pub struct PaimonTableConfig {
    pub catalog: String,
    pub database: String,
    pub table: String,
    pub columns: Vec<FlinkColumn>,
    #[serde(default)] pub primary_keys: Vec<String>,
    #[serde(default)] pub partition_keys: Vec<String>,
    #[serde(default)] pub options: BTreeMap<String, String>,
}
impl PaimonTableConfig {
    pub fn validate(&self) -> Result<(), RdbmsError>;
    pub fn create_table_sql(&self) -> Result<String, RdbmsError>;
    pub fn insert_select_sql(&self, select_sql: &str) -> Result<String, RdbmsError>;
}
```

- `create_catalog_sql` 固定 `'type' = 'paimon'`、`'warehouse'`，其余 `options` 按键排序输出；
  options 不得覆盖 `type`/`warehouse`。含 `password`/`secret`/`token` 的 option 在 `Debug` 中脱敏。
- `create_table_sql` 生成 catalog 模式 DDL：`CREATE TABLE <catalog>.<database>.<table> (...)`，
  主键输出 `PRIMARY KEY (...) NOT ENFORCED`，分区输出 `PARTITIONED BY (...)`；`options`
  非空时按 BTreeMap 排序输出 `WITH (...)`，为空时省略 `WITH`。不写 `'connector' = 'paimon'`
  （Paimon 由 catalog 决定；`connector` 作为保留选项禁止覆盖）。列名重复、主键/分区列不存在、
  options 覆盖 `connector` 都 fail-closed。
- `insert_select_sql` 生成 `INSERT INTO <catalog>.<database>.<table>\n<select_sql>`。
- 模式 B 的 Paimon → Doris 服务层物化复用 `DorisSinkConfig::create_table_sql` +
  `insert_select_sql`（`select_sql` 读 Paimon 表）。

### 5.5 Doris 查询/读写路径

- `SqlxClient::connect_doris(url: &str, params: PoolParams) -> Result<Self, RdbmsError>`，
  等价于 `connect_with_mysql_compat(url, params, MysqlCompat::Doris)`。
- 应用侧读/写/查询使用现有 `SqlExecutor` 方法；Doris 无多语句事务，文档明确不把
  `Transaction` 作为 Doris 写入路径。
- 真机门禁：`ECAT_TEST_DORIS_URL` 存在时做建表/写入/查询/清理；未设置跳过；
  `ECAT_REQUIRE_LIVE_DB` 非空时跳过即失败。

## 6. 安全与信任边界

- 所有拼进 SQL 的标识符、选项键、字面量必须经 `sql` 模块校验/转义；任一非法立即返回
  `RdbmsError::Config`，不生成半成品 SQL。
- 凭据（`password`、`secret`、`token`）不进 `Debug`、不进错误文案；选项值只在生成的 SQL
  `WITH` 子句中按需要出现。
- `select_sql` 与 Paimon/Doris 的 `select_sql` 视为调用方受信 SQL，不做语法解析；
  与 ORM `filter_raw`/`join` 同级信任边界，文档显式列出。
- 现有 FlinkClient 的 401/超时/熔断/并发上限与跨源 `nextResultUri` 拒绝行为保持。

## 7. 可靠性语义

- 模式 A 的流式作业：推荐由 Flink 集群侧提交与托管（checkpoint/savepoint、Doris 2PC 通过
  `DorisSinkConfig` 的 `enable_2pc` 等选项配置）；e-cat 的 `submit_statement` 只负责
  提交/观察/取消，不承担 Flink 高可用。
- `execute` 对 DML 失败后不重放（现有语义）；`submit_statement` 失败不重试非幂等语句。
- `wait_statement` 超时不取消远端操作（调用方决定是否 `cancel_statement`）。
- 模式 B 的 Paimon 可见性取决于 Flink checkpoint、Paimon 提交与 compaction、以及 Doris
  外部 catalog 的刷新；e-cat 不承诺亚秒级跨层一致性。
- 默认关闭时所有现有行为逐字节不变；每个新 feature 单独与组合都要能编译、测试通过。

## 8. 测试与门禁

- 单元/协议测试：`ecat-data-flink` 内 `sql`/`doris`/`paimon`/`jobs` 各自 `tests.rs`，
  使用 axum mock Gateway（不依赖真实 Flink）；测试生成 SQL 精确字符串、注入拒绝、脱敏、
  状态映射、超时、取消失败、404/500。
- 真机门禁（默认跳过；`ECAT_REQUIRE_LIVE_DB` 非空时跳过即失败）：
  - `ECAT_TEST_FLINK_GATEWAY_URL`：`ecat-data-flink/tests/live_gateway.rs`（feature `jobs`）；
  - `ECAT_TEST_DORIS_URL`：`ecat-data-sqlx` 的 Doris 建表/写入/查询/清理。
  - Flink Doris Connector 选项名与 SQL Gateway cancel 端点需在真机门禁用目标 Flink
    版本核对（不同版本可能调整）。
- CI 增加 feature 组合门禁：`ecat-data-flink --features jobs,doris,paimon`、
  `ecat --features flink-doris`、`ecat --features flink-paimon-doris`、以及
  `ecat --no-default-features` 继续通过。

## 9. 文档与发布

- 更新 `docs/database-config-tutorial.md`（及 `docs/i18n/en` 镜像）加入两种模式选择指南、
  feature 开关、配置/SQL 示例与已知限制；更新 `docs/api.md`、`README.md`、
  `README.en.md`。
- 版本号由发布流程决定（新增能力只增不改、默认关闭，按 semver 可作为 minor 发布）；
  本设计不包含发布操作。

## 10. 风险与未决

- Flink Doris Connector 的选项键名/默认值（`sink.buffer-flush.interval-ms` 等）随连接器
  版本变化，需要真机门禁固定目标版本；本设计以「选项键集中映射、便于单点修正」应对。
- Flink SQL Gateway cancel 端点在目标 Flink 版本上需确认；mock 测试只验证协议形状。
- Doris 的 Paimon 外部 catalog 建法由 Doris 版本/插件决定，e-cat 只提供文档 SQL 片段，
  不做代码生成。
- Paimon 表 DDL 的 `PRIMARY KEY (...) NOT ENFORCED` / `PARTITIONED BY` 写法需在目标
  Flink + Paimon 版本通过真机或 SQL 校验门禁。
- 流式作业的会话生命周期（SQL Gateway session 关闭是否影响已提交作业）需在真机门禁确认；
  文档建议长跑作业由 Flink 平台托管。
