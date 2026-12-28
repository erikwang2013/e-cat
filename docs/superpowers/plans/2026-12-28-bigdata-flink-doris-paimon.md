# 大数据读写模式实现计划：Flink 直写 Doris 与 Flink + Paimon + Doris

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 为 e-cat 增加默认关闭的两条大数据读写路径：Flink 直写 Doris（模式 A）与 Flink + Paimon + Doris（模式 B），覆盖配置/SQL 构建、Flink SQL Gateway 作业生命周期、Doris 读写器便捷入口、聚合 crate 的 opt-in feature 与真机门禁。

**Architecture:** 在 `ecat-data-flink` 内按 feature 拆出三个默认关闭的模块：`jobs`（语句提交/状态/等待/取消）、`doris`（Doris sink 配置与 Flink DDL/DML 构建）、`paimon`（Paimon catalog/表 DDL 与 INSERT 构建），共享一个 `sql` 校验工具模块；`ecat-data-sqlx` 增加 Doris 便捷构造与真机用例；`ecat` 聚合 crate 增加 `flink` / `sqlx` / `flink-doris` / `flink-paimon-doris` 四个默认关闭的 feature 与重导出；最后补 CI 门禁与文档。

**Tech Stack:** Rust 2024、tokio、serde/serde_json、reqwest、axum（dev 测试 mock）、Flink SQL Gateway REST v1、Doris MySQL 协议、Paimon Flink catalog/表。

**Spec:** `docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md`

## Global Constraints

- 所有新 Cargo feature 默认关闭、不加入任何 `default`；默认构建零新增依赖、零行为变化、零破坏性公开 API 变更。
- 现有 `FlinkClient` 的 `new` / `with_auth` / `from_config` / `query` / `execute` / `transaction` 行为与 30s 默认超时、熔断、并发上限、跨源 `nextResultUri` 拒绝保持不变。
- 不新增外部依赖；`ecat-data-flink` 只使用已有 reqwest/serde/tokio，`ecat-data-sqlx` 复用现有依赖。
- SQL 安全：标识符只允许 `[A-Za-z_][A-Za-z0-9_]*`；选项键只允许 `[A-Za-z0-9_.-]+`；字符串字面量拒绝 NUL/CR/LF 并把 `'` 翻倍；`sql_type` 只允许安全 token 字符（字母/数字/下划线/空格/`(),<>[].`）。任一非法输入返回 `RdbmsError::Config`，不生成 SQL。
- `select_sql` 视为调用方受信 SQL（与 `filter_raw`/`join` 同信任边界），只做 trim 非空校验，不解析。
- `Debug` 不得输出密码/密钥/token：`DorisSinkConfig.password` 固定输出 `"***"`；`PaimonCatalogConfig.options` 中键名含 `password`/`secret`/`token`（大小写不敏感）的值输出 `"***"`。
- 错误映射：配置/SQL 校验 → `RdbmsError::Config`；Flink 协议/状态错误 → `RdbmsError::Database`；等待超时 → `RdbmsError::Timeout`。
- 每个新文件 < 500 行；测试放在 `src/<module>/tests.rs` 或 `tests/`；注释保持中文风格（与 `ecat-data-flink/src/lib.rs` 一致）。
- 新 feature 组合必须各自可编译、可测试；`ecat` 的默认 feature 集合仍为 `["http", "grpc"]`。
- `ecat/Cargo.toml` 若写死版本号，使用当前 workspace 版本（现为 `12.0.0`）；执行时若 workspace 已 bump，按现有 path optional 依赖的写法同步，不要引入版本漂移。
- 每个任务结束运行：`cargo fmt -p <crate> -- --check` 与 `cargo test -p <crate> ... --offline`；涉及全部 target 时补 `cargo clippy -p <crate> --all-targets -- -D warnings`。
- 分支：只在 `dev` 上开发/提交，不切分支、不推 `main`、不改版本号与 CHANGELOG（发布流程另走）。

## Review Focus

- 标识符/选项/字面量注入：含空格、引号、分号、`--`、`/*`、换行的输入必须被拒绝或安全转义，生成 SQL 不能多出语句或改变结构。
- 凭据泄漏：`Debug` 输出与 `Err` 文案中不能出现 Doris/Paimon 的密码或 secret option 值。
- 非法结构：空列、重复列名、主键/分区列不在列清单、空/空白 `select_sql`、保留选项覆盖（`type`/`warehouse`/`connector`）必须报 `Config` 错误。
- Flink 协议状态：`ERROR`/`CANCELED`/未知状态、404 session 失效、等待超时、取消返回非 2xx 的正确映射；`submit_statement` 失败不重放非幂等语句。
- 默认关断与单开：不启用任何新 feature 时 `ecat-data-flink`/`ecat` 行为不变；只开 `doris`、只开 `paimon`、只开 `jobs`、以及 `flink-paimon-doris` 都能独立编译。

---

## File Structure

| 文件 | 动作 | 职责 |
|---|---|---|
| `ecat-data-flink/Cargo.toml` | 修改 | 新增 `jobs`/`doris`/`paimon` 默认关闭 feature；`tokio` 显式加 `time` |
| `ecat-data-flink/src/lib.rs` | 修改 | 按 feature 声明模块与重导出（`FlinkColumn`、`StatementHandle`、`StatementStatus`） |
| `ecat-data-flink/src/sql.rs` | 新建 | 标识符/选项键/字面量校验、`FlinkColumn`、`WITH` 子句渲染 |
| `ecat-data-flink/src/sql/tests.rs` | 新建 | 校验辅助与 `FlinkColumn` 测试 |
| `ecat-data-flink/src/doris.rs` | 新建 | `DorisSinkConfig` 与 Flink Doris DDL/DML 构建 |
| `ecat-data-flink/src/doris/tests.rs` | 新建 | Doris 配置/脱敏/SQL 精确断言/注入拒绝 |
| `ecat-data-flink/src/paimon.rs` | 新建 | `PaimonCatalogConfig`、`PaimonTableConfig` 与 DDL/DML 构建 |
| `ecat-data-flink/src/paimon/tests.rs` | 新建 | Paimon DDL/选项排序/脱敏/校验测试 |
| `ecat-data-flink/src/jobs.rs` | 新建 | `StatementHandle`、`StatementStatus`、`FlinkClient` 作业控制方法 |
| `ecat-data-flink/src/jobs/tests.rs` | 新建 | 最小 axum mock Gateway 下的 jobs 协议测试 |
| `ecat-data-flink/tests/live_gateway.rs` | 新建 | `ECAT_TEST_FLINK_GATEWAY_URL` 门控的真机冒烟 |
| `ecat-data-sqlx/src/lib.rs` | 修改 | 新增 `SqlxClient::connect_doris` |
| `ecat-data-sqlx/src/live_tests.rs` | 修改 | 新增 `ECAT_TEST_DORIS_URL` 门控的 Doris 建表/写入/查询/清理用例 |
| `ecat/Cargo.toml` | 修改 | 可选依赖 `ecat-data-flink`、`ecat-data-sqlx` 与四个新 feature |
| `ecat/src/reexports.rs` | 修改 | `ecat::data::{flink, sqlx}` 重导出与 feature 单测 |
| `.github/workflows/ci.yml` | 修改 | 新 feature 组合编译/测试门禁 |
| `.gitlab-ci.yml` | 修改 | 同 GitHub CI 门禁 |
| `docs/database-config-tutorial.md` + `docs/i18n/en/database-config-tutorial.md` | 修改 | 两种模式选择、配置示例、feature 开关、真实环境变量与限制 |
| `docs/api.md` | 修改 | 新 API 表与 feature 说明 |
| `README.md` / `README.en.md` | 修改 | 功能列表与已知限制补充（默认关闭说明） |

## Execution Overview

| 里程碑 | 任务 | 退出条件 |
|---|---|---|
| M1 基础与 SQL 构建 | 1–3 | `ecat-data-flink` 在 `doris`/`paimon` 单开与同开时测试全绿，默认构建无变化 |
| M2 作业控制与查询路径 | 4–6 | `jobs` 协议测试全绿；Doris 便捷构造与真机门禁就绪；Flink 门禁就绪 |
| M3 聚合层与门禁文档 | 7–9 | `ecat` feature 矩阵编译通过；CI 门禁落盘；文档同步 |

---

### Task 1: 共享 SQL 校验工具与 `FlinkColumn`

**Files:**
- Modify: `ecat-data-flink/Cargo.toml:25-32`（features 区）
- Modify: `ecat-data-flink/src/lib.rs`（模块声明与重导出，文件当前 476 行，只加少量 `cfg` 行）
- Create: `ecat-data-flink/src/sql.rs`
- Create: `ecat-data-flink/src/sql/tests.rs`
- Test: `ecat-data-flink/src/sql/tests.rs`

**Interfaces:**
- Consumes: `ecat_data::RdbmsError`（已有）
- Produces:
  - `pub struct FlinkColumn { pub name: String, pub sql_type: String }`
  - `impl FlinkColumn { pub fn new(name: impl Into<String>, sql_type: impl Into<String>) -> Self; pub(crate) fn render(&self) -> Result<String, RdbmsError>; }`
  - `pub(crate) fn ident(name: &str) -> Result<String, RdbmsError>`
  - `pub(crate) fn qualified(parts: &[&str]) -> Result<String, RdbmsError>`
  - `pub(crate) fn option_key(key: &str) -> Result<(), RdbmsError>`
  - `pub(crate) fn sql_literal(value: &str) -> Result<String, RdbmsError>`
  - `pub(crate) fn render_options(options: &[(String, String)]) -> Result<String, RdbmsError>`（每项输出 `  'key' = 'value'`，各项用 `,\n` 连接，**无尾逗号**）

- [ ] **Step 1: 在 `Cargo.toml` 声明 feature 与 tokio `time`**

`[features]` 区增加（不放 default）：
```toml
jobs = []
doris = []
paimon = []
```
`tokio` 依赖改为 `tokio = { workspace = true, features = ["sync", "time"] }`。

- [ ] **Step 2: 写失败测试 `ecat-data-flink/src/sql/tests.rs`**

覆盖：
- `ident("orders") == "orders"`；`ident("bad name")`、`ident("a;drop")`、`ident("")` 返回 `Config`；
- `qualified(&["db", "orders"]) == "db.orders"`；空 parts、空 part 报错；
- `option_key("sink.buffer-flush.max-rows")` 通过；含空格/引号/分号报错；
- `sql_literal("s3://bucket/a'b")` 返回 `'s3://bucket/a''b'`；含 `\n`/`\r`/`\0` 报错；
- `render_options` 对 `[("a","1"),("b","it's")]` 输出 `"  'a' = '1',\n  'b' = 'it''s'"`（按调用方传入顺序、无尾逗号）；
- `FlinkColumn::new("id", "BIGINT").render()` 输出 `id BIGINT`；`sql_type` 含 `"INT; DROP"`、`"INT' OR '1'='1"`、`"INT\nx"`、空串报错；
- 用 `#[cfg(any(feature = "doris", feature = "paimon"))]` 包住整个测试模块，并在 `lib.rs` 暴露：
```rust
#[cfg(any(feature = "doris", feature = "paimon"))]
mod sql;
#[cfg(any(feature = "doris", feature = "paimon"))]
pub use sql::FlinkColumn;
```

- [ ] **Step 3: 运行测试确认先失败**

Run: `cargo test -p ecat-data-flink --features doris --offline`
Expected: 编译失败（`src/sql.rs` 不存在 / 函数未定义）。

- [ ] **Step 4: 实现 `ecat-data-flink/src/sql.rs`**

- 全部函数返回 `Result<_, RdbmsError>`，错误统一 `RdbmsError::Config(format!("..."))`，文案包含非法输入（不回显 secret 以外的合法字段即可；不打印整个配置）。
- `ident` / `option_key` / `sql_literal` / `FlinkColumn::render` 的字符集与规则按 Spec §5.1 实现；`render_options` 每个条目输出 `  'key' = 'value'`，多项以 `,\n` 连接且无尾逗号（与测试断言逐字节一致）。

- [ ] **Step 5: 运行测试与格式检查**

Run: `cargo test -p ecat-data-flink --features doris --offline && cargo test -p ecat-data-flink --features paimon --offline && cargo fmt -p ecat-data-flink -- --check`
Expected: PASS（paimon 此时仅编译 `sql` 模块，0 个相关测试也应通过）。

- [ ] **Step 6: 提交**

```bash
git add ecat-data-flink/Cargo.toml ecat-data-flink/src/lib.rs ecat-data-flink/src/sql.rs ecat-data-flink/src/sql
git commit --only ecat-data-flink/Cargo.toml ecat-data-flink/src/lib.rs ecat-data-flink/src/sql.rs ecat-data-flink/src/sql -m "feat(flink): add gated SQL identifier helpers and FlinkColumn"
```

---

### Task 2: Doris sink 配置与 Flink Doris DDL/DML 构建

**Files:**
- Modify: `ecat-data-flink/src/lib.rs`（`#[cfg(feature = "doris")] pub mod doris;`）
- Create: `ecat-data-flink/src/doris.rs`
- Create: `ecat-data-flink/src/doris/tests.rs`
- Test: `ecat-data-flink/src/doris/tests.rs`

**Interfaces:**
- Consumes: `crate::sql::{FlinkColumn, ident, qualified, option_key, sql_literal, render_options}`（Task 1）
- Produces:
  - `pub struct DorisSinkConfig { pub fenodes: String, pub table_identifier: String, pub username: Option<String>, pub password: Option<String>, pub label_prefix: Option<String>, pub enable_2pc: Option<bool>, pub flush_interval_ms: Option<u64>, pub flush_max_rows: Option<u64>, pub flush_max_bytes: Option<u64>, pub max_retries: Option<u32>, pub parallelism: Option<u32> }`（`#[derive(Clone, serde::Deserialize)] #[serde(deny_unknown_fields)]`）
  - `impl DorisSinkConfig { pub fn validate(&self) -> Result<(), RdbmsError>; pub fn to_flink_options(&self) -> Result<Vec<(String, String)>, RdbmsError>; pub fn create_table_sql(&self, table: &str, columns: &[FlinkColumn]) -> Result<String, RdbmsError>; pub fn insert_select_sql(&self, table: &str, select_sql: &str) -> Result<String, RdbmsError>; }`
  - 手动 `impl std::fmt::Debug for DorisSinkConfig`（`password` 脱敏为 `***`）

- [ ] **Step 1: 写失败测试 `ecat-data-flink/src/doris/tests.rs`**

必须覆盖：
1. 从 JSON 反序列化全字段配置；未知字段报错；
2. `Debug` 输出不包含密码原文、包含 `***`；
3. `to_flink_options` 精确键值（**第一个永远是 `("connector", "doris")`**）：
   - 必填：`("connector", "doris")`、`("fenodes", ...)`、`("table.identifier", ...)`；
   - 可选全部存在时按固定顺序追加：`username`、`password`、`sink.label-prefix`、`sink.enable-2pc`（`bool` 渲染 `"true"/"false"`）、`sink.buffer-flush.interval-ms`、`sink.buffer-flush.max-rows`、`sink.buffer-flush.max-bytes`、`sink.max-retries`、`sink.parallelism`；
   - 可选全缺时只出现 `connector`/`fenodes`/`table.identifier` 三项；
4. `create_table_sql("orders_sink", &[FlinkColumn::new("id","BIGINT"), FlinkColumn::new("name","STRING")])`
   对 `DorisSinkConfig { fenodes: "fe1:8030,fe2:8030", table_identifier: "db.orders", password: Some("p'w"), 其余 None }`
   精确等于：
   ```
   CREATE TABLE orders_sink (
     id BIGINT,
     name STRING
   ) WITH (
     'connector' = 'doris',
     'fenodes' = 'fe1:8030,fe2:8030',
     'table.identifier' = 'db.orders',
     'password' = 'p''w'
   )
   ```
   （可选字段为 `None` 的不得出现；顺序固定如 `to_flink_options`。）
5. `insert_select_sql("orders_sink", "  SELECT id, name FROM src  ")` 精确为 `INSERT INTO orders_sink\nSELECT id, name FROM src`；空白/空 `select_sql` 报 `Config`；
6. 非法输入拒绝：`fenodes` 为空/含空白/含引号、`table_identifier` 非两段或非法标识符、`label_prefix` 含空格/分号、表名非法、空列清单、重复列名（若实现做重复校验，则写入此测试；至少校验空列）；
7. 合并注入用例：`select_sql` 中的单引号不影响标识符校验；`table` 参数为 `"orders; DROP TABLE x"` 必须 `Config` 错误且不返回 SQL。

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p ecat-data-flink --features doris --offline`
Expected: 编译失败（`doris` 模块不存在）。

- [ ] **Step 3: 实现 `ecat-data-flink/src/doris.rs`**

- `validate()`：`fenodes` 非空、按 `,` 分隔每段非空且只含 `[A-Za-z0-9_.:-]`；`table_identifier` 恰为两段且各段 `ident` 合法；可选文本字段非空校验（username/password/label_prefix 若 `Some` 不得含 NUL/CR/LF）；`label_prefix` 用 `option_key` 同级字符规则（允许字母数字 `._-`）。
- `to_flink_options()`：调用 `validate()` 后按固定顺序返回 `Vec<(String, String)>`，以 `("connector", "doris")` 开头；`password` 等秘密值原样放入返回值（供 SQL 转义），不参与 Debug。
- `create_table_sql`：直接使用 `to_flink_options()` 生成 `WITH` 子句；`columns` 非空且逐列 `render()`；输出 `CREATE TABLE {table} (\n{列行以逗号连接}\n) WITH (\n{render_options}\n)`。
- `insert_select_sql`：校验 `table` 标识符；`select_sql.trim()` 非空；不解析 SQL；输出 `INSERT INTO {table}\n{select}`。
- 手动 `Debug` 实现：只脱敏 `password`，其余字段正常显示（`fenodes`、`table.identifier`、可选标记）。

- [ ] **Step 4: 运行测试与格式检查**

Run: `cargo test -p ecat-data-flink --features doris --offline && cargo test -p ecat-data-flink --offline && cargo fmt -p ecat-data-flink -- --check`
Expected: `--features doris` 全绿；默认 feature 构建仍通过且无 `doris` 代码参与编译。

- [ ] **Step 5: 提交**

```bash
git commit --only ecat-data-flink/src/lib.rs ecat-data-flink/src/doris.rs ecat-data-flink/src/doris -m "feat(flink): add gated Doris sink config and Flink SQL builder"
```

---

### Task 3: Paimon catalog/表配置与 Flink DDL/DML 构建

**Files:**
- Modify: `ecat-data-flink/src/lib.rs`（`#[cfg(feature = "paimon")] pub mod paimon;`）
- Create: `ecat-data-flink/src/paimon.rs`
- Create: `ecat-data-flink/src/paimon/tests.rs`
- Test: `ecat-data-flink/src/paimon/tests.rs`

**Interfaces:**
- Consumes: `crate::sql::{FlinkColumn, ident, qualified, option_key, sql_literal, render_options}`（Task 1）
- Produces:
  - `pub struct PaimonCatalogConfig { pub name: String, pub warehouse: String, pub options: std::collections::BTreeMap<String, String> }`
  - `impl PaimonCatalogConfig { pub fn validate(&self) -> Result<(), RdbmsError>; pub fn create_catalog_sql(&self) -> Result<String, RdbmsError>; }`
  - `pub struct PaimonTableConfig { pub catalog: String, pub database: String, pub table: String, pub columns: Vec<FlinkColumn>, pub primary_keys: Vec<String>, pub partition_keys: Vec<String>, pub options: std::collections::BTreeMap<String, String> }`
  - `impl PaimonTableConfig { pub fn validate(&self) -> Result<(), RdbmsError>; pub fn create_table_sql(&self) -> Result<String, RdbmsError>; pub fn insert_select_sql(&self, select_sql: &str) -> Result<String, RdbmsError>; }`
  - `Debug` 对 catalog `options` 中含 `password`/`secret`/`token`（不区分大小写）的值显示 `***`

- [ ] **Step 1: 写失败测试 `ecat-data-flink/src/paimon/tests.rs`**

必须覆盖：
1. `PaimonCatalogConfig` 反序列化（`options` 默认空、`deny_unknown_fields`）；`create_catalog_sql()` 对
   `name = "paimon"`、`warehouse = "s3://lake/paimon"`、`options = {"metastore":"hive","hive-conf-dir":"/etc/hive"}` 精确生成：
   ```
   CREATE CATALOG paimon WITH (
     'type' = 'paimon',
     'warehouse' = 's3://lake/paimon',
     'hive-conf-dir' = '/etc/hive',
     'metastore' = 'hive'
   )
   ```
   （BTreeMap 按键排序；`type`/`warehouse` 固定在前。）
2. catalog 非法：catalog 名含 `-`/空格/分号；warehouse 含换行/NUL；options 含 `"type"` 或 `"warehouse"` 覆盖；option 键含空格/分号。
3. `PaimonCatalogConfig` Debug 脱敏：options `{"password":"p@ss","s3.secret-key":"sk","token":"t"}` 输出不含原值、含 `***`。
4. `PaimonTableConfig` `create_table_sql()`：带 PK + 分区 + options 时精确匹配（catalog 模式，不输出 `connector` 选项）：
   ```
   CREATE TABLE paimon.ods.orders (
     id BIGINT,
     dt STRING,
     amount DECIMAL(10, 2),
     PRIMARY KEY (id) NOT ENFORCED
   ) PARTITIONED BY (dt)
   WITH (
     'bucket' = '4',
     'changelog-producer' = 'lookup'
   )
   ```
   （选项按 BTreeMap 排序；`WITH` 在 `PARTITIONED BY` 之后。）
5. 无 PK/无分区/无 options 时：不输出 `PRIMARY KEY` / `PARTITIONED BY` / `WITH`；空 columns 报错；重复列名报错；PK/分区列不在 columns 报错；options 含 `connector` 覆盖报错；标识符非法（`catalog`/`database`/`table`/列名/主键列）报错。
6. `insert_select_sql("SELECT * FROM src")` 精确为 `INSERT INTO paimon.ods.orders\nSELECT * FROM src`；空白 `select_sql` 报错。

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p ecat-data-flink --features paimon --offline`
Expected: 编译失败（`paimon` 模块不存在）。

- [ ] **Step 3: 实现 `ecat-data-flink/src/paimon.rs`**

- `PaimonCatalogConfig::validate`：`ident(&name)`；warehouse 非空且不含 NUL/CR/LF；每个 option key 过 `option_key` 且不得为 `type`/`warehouse`；每个 value 过 `sql_literal` 预检。
- `create_catalog_sql`：固定输出 `'type' = 'paimon'`、`'warehouse' = ...`，再按 BTreeMap 顺序输出其余 options；`Debug` 手写脱敏敏感键。
- `PaimonTableConfig::validate`：三段标识符各自 `ident`；`columns` 非空、列名唯一（`HashSet`）；`primary_keys`/`partition_keys` 各自唯一且都存在于列名集合；options key 过 `option_key` 且不得为 `connector`；values 预检。
- `create_table_sql`：列子句每行 `  {name} {sql_type}` 以 `,\n` 连接；有 PK 时在列清单末尾追加 `  PRIMARY KEY (k1, k2) NOT ENFORCED`（同样以前一个列项逗号衔接、最后一项无尾逗号）；有分区时在 `)` 后输出 `PARTITIONED BY (p1, p2)`（`PARTITIONED BY` 与 `WITH` 之间换行）；仅在 options 非空时输出 `WITH (\n{render_options}\n)`。
- `insert_select_sql`：三段 `qualified`，`select_sql.trim()` 非空，输出 `INSERT INTO {qualified}\n{trimmed}`。

- [ ] **Step 4: 运行测试与格式检查**

Run: `cargo test -p ecat-data-flink --features paimon --offline && cargo test -p ecat-data-flink --features doris,paimon --offline && cargo fmt -p ecat-data-flink -- --check`
Expected: PASS。

- [ ] **Step 5: 提交**

```bash
git commit --only ecat-data-flink/src/lib.rs ecat-data-flink/src/paimon.rs ecat-data-flink/src/paimon -m "feat(flink): add gated Paimon catalog and table SQL builders"
```

---

### Task 4: Flink 语句生命周期（`jobs` feature）

**Files:**
- Modify: `ecat-data-flink/src/lib.rs`（`#[cfg(feature = "jobs")] mod jobs;` 与 `pub use jobs::{StatementHandle, StatementStatus};`）
- Create: `ecat-data-flink/src/jobs.rs`
- Create: `ecat-data-flink/src/jobs/tests.rs`
- Test: `ecat-data-flink/src/jobs/tests.rs`

**Interfaces:**
- Consumes: `FlinkClient` 现有私有路径 `guarded` / `session()` / `submit()` / `send_json()` / `close_session()`（子模块可直接访问；若编译报私有访问，将其改为 `pub(crate)`，不改公开属性）；`RdbmsError`（已有）
- Produces:
  - `pub struct StatementHandle { session: String, operation: String }`（`Debug, Clone, PartialEq, Eq`；`pub fn session(&self) -> &str`、`pub fn operation(&self) -> &str`）
  - `pub enum StatementStatus { Initialized, Running, Finished, Error(String), Canceled }`（`Debug, Clone, PartialEq, Eq`）
  - `impl FlinkClient`（`#[cfg(feature = "jobs")]` 下，定义在 `jobs.rs`）：
    - `pub async fn submit_statement(&self, sql: &str) -> Result<StatementHandle, RdbmsError>`
    - `pub async fn statement_status(&self, handle: &StatementHandle) -> Result<StatementStatus, RdbmsError>`
    - `pub async fn wait_statement(&self, handle: &StatementHandle, timeout: std::time::Duration) -> Result<(), RdbmsError>`
    - `pub async fn cancel_statement(&self, handle: &StatementHandle) -> Result<(), RdbmsError>`

- [ ] **Step 1: 写失败测试 `ecat-data-flink/src/jobs/tests.rs`**

建立最小 axum mock（或复用/提取 `src/tests.rs` 的 mock 逻辑但本文件自包含，避免改动既有测试文件）路由：
- `POST /v1/sessions` → `{"sessionHandle":"s1"}`
- `POST /v1/sessions/{session}/statements` → `{"operationHandle":"op1"}`
- `GET /v1/sessions/{session}/operations/{op}/status` → 可配置状态序列（`INITIALIZED`、`RUNNING`、`FINISHED`、`ERROR` + `error`、`CANCELED`、未知 `"WEIRD"`）
- `POST /v1/sessions/{session}/operations/{op}/cancel` → 200 空体 / 404 / 500 可配置
- `GET result/...` 不被 jobs 路径调用（断言计数为 0）
- `DELETE /v1/sessions/{session}` 计数（断言失败关闭 session）

测试清单（精确名）：
1. `submit_returns_handle_without_polling_or_results`：断言返回 `StatementHandle { session: "s1", operation: "op1" }`；状态/结果端点计数为 0。
2. `submit_reuses_session_with_execute`：先 `submit_statement` 再 `execute`，只有一次 `POST /v1/sessions`。
3. `status_maps_all_gateway_states`：依次返回 `INITIALIZED` → `Initialized`、`RUNNING` → `Running`、`FINISHED` → `Finished`、`ERROR`（带 `error`）→ `Error(detail)`、`CANCELED` → `Canceled`、未知状态 → `RdbmsError::Database`。
4. `wait_polls_until_finished`：状态序列 `RUNNING, INITIALIZED, FINISHED`，`wait_statement(handle, Duration::from_secs(2))` 返回 `Ok(())`，状态轮询次数 ≥ 3。
5. `wait_surfaces_error_and_canceled`：`ERROR` 带详情与 `CANCELED` 均返回 `RdbmsError::Database`，文案含状态及详情。
6. `wait_times_out`：mock 恒 `RUNNING`；`wait_statement(handle, Duration::from_millis(150))` 返回 `RdbmsError::Timeout`，文案含 operation id。
7. `cancel_posts_cancel_endpoint_and_accepts_empty_body`：200 空体返回 `Ok(())`；请求方法为 POST 且路径正确。
8. `cancel_surfaces_http_errors`：404/500 返回 `RdbmsError::Database` 并含状态码与响应体。
9. `submit_failure_closes_session`：statements 返回 403 后，断言 `DELETE /v1/sessions/s1` 被调用一次，返回 `Database` 错误。

- [ ] **Step 2: 运行测试确认失败**

Run: `cargo test -p ecat-data-flink --features jobs --offline`
Expected: 编译失败（`jobs` 模块不存在）。

- [ ] **Step 3: 实现 `ecat-data-flink/src/jobs.rs`**

- `submit_statement`：`self.guarded(async { ... })` 内获取 session（`self.session().await`）并 `POST /v1/sessions/{session}/statements`（复用 `send_json` / `submit` 的错误映射）；提交成功后返回 `StatementHandle`；失败路径调用 `close_session(&session)` 后返回错误；不轮询、不拉结果、不自动重放。
- `statement_status`：`GET .../operations/{op}/status`；`INITIALIZED/RUNNING/FINISHED/CANCELED` 映射；`ERROR` 读取可选 `error` 字符串构造 `StatementStatus::Error(detail.unwrap_or_default())`；未知状态返回 `RdbmsError::Database(format!("flink: unexpected operation status {other:?}"))`；外层 `guarded`。
- `wait_statement`：用 `tokio::time::timeout(timeout, async { loop { match self.statement_status(handle).await? { ... } sleep(POLL_INTERVAL).await; } })`；`Finished` → `Ok(())`；`Error(d)`/`Canceled` → `Database` 错误（含状态与详情）；超时 → `RdbmsError::Timeout(format!("flink: statement {} did not finish within {:?}", handle.operation, timeout))`。`INITIALIZED`/`Running` 继续轮询。
- `cancel_statement`：`POST .../cancel`；用 `guarded` 同款外壳（permit → breaker → timeout），但响应体允许为空：非 2xx 返回 `Database` 含状态码与响应体；2xx 返回 `Ok(())`；404 映射同样为 `Database`（不重放）。
- 保持 `lib.rs` 现有 `execute`/`query` 代码零修改。

- [ ] **Step 4: 运行测试与格式/默认构建检查**

Run: `cargo test -p ecat-data-flink --features jobs --offline && cargo test -p ecat-data-flink --offline && cargo fmt -p ecat-data-flink -- --check`
Expected: 新测试全绿；默认 feature 下既有测试全绿。

- [ ] **Step 5: 提交**

```bash
git commit --only ecat-data-flink/src/lib.rs ecat-data-flink/src/jobs.rs ecat-data-flink/src/jobs -m "feat(flink): add gated statement submit/status/wait/cancel APIs"
```

---

### Task 5: Doris 读写便捷构造与真机门禁（`ecat-data-sqlx`）

**Files:**
- Modify: `ecat-data-sqlx/src/lib.rs`（`impl SqlxClient` 中添加 `connect_doris`）
- Modify: `ecat-data-sqlx/src/live_tests.rs`（追加 Doris 真机用例）
- Test: `ecat-data-sqlx/src/live_tests.rs`

**Interfaces:**
- Consumes: 现有 `SqlxClient::connect_with_mysql_compat(url, params, MysqlCompat)`（`src/lib.rs:141`）、`live_db_url` 辅助（`src/live_tests.rs:23`）
- Produces:
  - `impl SqlxClient { pub async fn connect_doris(url: &str, params: PoolParams) -> Result<Self, RdbmsError>; }`
  - 真机用例 `doris_live_roundtrip`（env `ECAT_TEST_DORIS_URL`）

- [ ] **Step 1: 写真机门禁测试（预期跳过而非失败）**

在 `ecat-data-sqlx/src/live_tests.rs` 追加：
```rust
/// Doris 真机门禁：建表（Unique/Duplicate 均可的简单表）→ 写入 → 查询 → 清理。
/// 需要 `ECAT_TEST_DORIS_URL`（mysql://fe:9030/db）与建表权限；未设置时跳过。
#[tokio::test]
async fn doris_live_roundtrip() {
    let Some(url) = live_db_url("ECAT_TEST_DORIS_URL") else { return; };
    let db = SqlxClient::connect_doris(&url, PoolParams::default()).await.unwrap();
    let table = format!("ecat_doris_live_probe_{}", std::process::id());
    let _ = db.execute(&format!("DROP TABLE IF EXISTS {table}")).await;
    db.execute(&format!(
        "CREATE TABLE {table} (id BIGINT, v VARCHAR(32)) \
         DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 \
         PROPERTIES('replication_num' = '1')"
    )).await.unwrap();
    db.execute(&format!("INSERT INTO {table} VALUES (1, 'ok')")).await.unwrap();
    let rows = db.query(&format!("SELECT id, v FROM {table}")).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("v"), Some(&serde_json::json!("ok")));
    db.execute(&format!("DROP TABLE IF EXISTS {table}")).await.unwrap();
}
```

- [ ] **Step 2: 运行测试确认失败（编译失败）**

Run: `cargo test -p ecat-data-sqlx --offline`
Expected: 编译失败（`SqlxClient::connect_doris` 不存在）。

- [ ] **Step 3: 实现 `SqlxClient::connect_doris`**

在 `ecat-data-sqlx/src/lib.rs` 的 `impl SqlxClient` 中（`connect_with_mysql_compat` 附近）添加：
```rust
/// Doris 便捷构造：等价于 `connect_with_mysql_compat(url, params, MysqlCompat::Doris)`。
/// Doris FE `query_port` 通常为 9030；Doris 不支持多语句事务，写路径不要用 `transaction()`。
pub async fn connect_doris(url: &str, params: PoolParams) -> Result<Self, RdbmsError> {
    Self::connect_with_mysql_compat(url, params, MysqlCompat::Doris).await
}
```

- [ ] **Step 4: 运行测试与格式检查**

Run: `cargo test -p ecat-data-sqlx --offline && cargo fmt -p ecat-data-sqlx -- --check`
Expected: PASS；`doris_live_roundtrip` 在未设 `ECAT_TEST_DORIS_URL` 时打印 skip 并返回。

- [ ] **Step 5: 提交**

```bash
git commit --only ecat-data-sqlx/src/lib.rs ecat-data-sqlx/src/live_tests.rs -m "feat(sqlx): add connect_doris and Doris live-gate test"
```

---

### Task 6: Flink SQL Gateway 真机门禁（`ecat-data-flink/tests/live_gateway.rs`）

**Files:**
- Create: `ecat-data-flink/tests/live_gateway.rs`
- Test: 自身

**Interfaces:**
- Consumes: `FlinkClient`、`submit_statement` / `statement_status` / `wait_statement`（Task 4）
- Produces: 无公开 API；真机测试被 `ECAT_TEST_FLINK_GATEWAY_URL` 门控

- [ ] **Step 1: 写测试文件**

文件头 `#![cfg(feature = "jobs")]`；内联 `live_gateway_url()` 与 `live_db_url` 同语义（未设 env 且 `ECAT_REQUIRE_LIVE_DB` 为空则 `println!("skip..."); None`；`ECAT_REQUIRE_LIVE_DB` 非空则 panic）。测试 `gateway_submit_wait_and_query_smoke`：
- `FlinkClient::from_config(FlinkConfig { base_url, session_properties: HashMap::from([("execution.runtime-mode".into(), "batch".into())]), ..Default? })`？注意 `FlinkConfig` 未实现 `Default`；用 serde_json 从 `{"base_url": url, "session_properties": {"execution.runtime-mode": "batch"}, "query_timeout_secs": 60}` 反序列化构造；
- `query("SELECT 1 AS one")` 断言至少一行一列（Flink SQL 返回列名 `one` 值 1，按实际类型可能是数字）；
- `submit_statement("SELECT 1")` → `statement_status(&h)` 允许 `Initialized/Running/Finished` → `wait_statement(&h, Duration::from_secs(30))` 返回 `Ok(())`。

- [ ] **Step 2: 运行默认测试确认跳过且不破坏默认构建**

Run: `cargo test -p ecat-data-flink --features jobs --offline`
Expected: 编译通过；`gateway_submit_wait_and_query_smoke` 打印 skip 并通过。

- [ ] **Step 3: 真机命令记入测试文件顶部注释**

`ECAT_TEST_FLINK_GATEWAY_URL=http://localhost:8083 cargo test -p ecat-data-flink --features jobs --test live_gateway --offline -- --nocapture`；`ECAT_REQUIRE_LIVE_DB=1` 时缺 URL 应 panic。

- [ ] **Step 4: 提交**

```bash
git commit --only ecat-data-flink/tests/live_gateway.rs -m "test(flink): add env-gated SQL Gateway live smoke test"
```

---

### Task 7: `ecat` 聚合 crate 默认关闭 feature 与重导出

**Files:**
- Modify: `ecat/Cargo.toml`（features 与 optional dependencies）
- Modify: `ecat/src/reexports.rs`（`data` 模块条件与 `flink`/`sqlx` 重导出；文件底部加 feature 单测）
- Test: `ecat/src/reexports.rs` 内 `#[cfg(test)] mod tests`（feature 条件）

**Interfaces:**
- Consumes: `ecat-data-flink` crate（Task 1–4）、`ecat-data-sqlx` crate（Task 5）
- Produces:
  - `ecat::data::flink`（`#[cfg(feature = "flink")]`）
  - `ecat::data::sqlx`（`#[cfg(feature = "sqlx")]`）
  - 新 features：`flink`、`sqlx`、`flink-doris`、`flink-paimon-doris`（均不在 default）

- [ ] **Step 1: 修改 `ecat/Cargo.toml`**

- `[features]` 增加（保持 `default = ["http", "grpc"]` 不变）：
  ```toml
  flink = ["dep:ecat-data-flink"]
  sqlx = ["dep:ecat-data-sqlx"]
  flink-doris = ["flink", "sqlx", "ecat-data-flink/doris", "ecat-data-flink/jobs"]
  flink-paimon-doris = ["flink-doris", "ecat-data-flink/paimon"]
  ```
- `[dependencies]` 增加：
  ```toml
  ecat-data-flink = { version = "12.0.0", path = "../ecat-data-flink", optional = true }
  ecat-data-sqlx = { workspace = true, optional = true }
  ```
  （`ecat-data-sqlx` 已在 workspace.dependencies 中，直接 `workspace = true`；版本以当前 workspace 版本为准。）

- [ ] **Step 2: 在 `ecat/src/reexports.rs` 加条件与重导出**

把 `#[cfg(any(feature = "redis", feature = "mssql"))] pub mod data { ... }` 改为：
```rust
#[cfg(any(
    feature = "redis",
    feature = "mssql",
    feature = "flink",
    feature = "sqlx"
))]
pub mod data {
    #[cfg(feature = "redis")]
    pub use ecat_data_redis as redis;

    #[cfg(feature = "mssql")]
    pub use ecat_data_mssql as mssql;

    #[cfg(feature = "flink")]
    pub use ecat_data_flink as flink;

    #[cfg(feature = "sqlx")]
    pub use ecat_data_sqlx as sqlx;
}
```

- [ ] **Step 3: 加 feature 单测（同文件底部）**

`#[cfg(test)] mod tests` 中：
- `#[cfg(feature = "flink-doris")] #[test] fn flink_doris_reexports_doris_and_sqlx()`：引用
  `crate::data::flink::doris::DorisSinkConfig`、`crate::data::flink::{FlinkClient, StatementHandle, FlinkColumn}`、`crate::data::sqlx::{SqlxClient, MysqlCompat}`（仅类型路径/`let _ = ...` 编译断言）。
- `#[cfg(feature = "flink-paimon-doris")] #[test] fn flink_paimon_reexports_paimon()`：引用 `crate::data::flink::paimon::{PaimonCatalogConfig, PaimonTableConfig}`。
- 默认 feature 下不定义这些测试（无 feature 依赖）。

- [ ] **Step 4: 验证 feature 矩阵**

Run:
```bash
cargo check -p ecat --no-default-features --offline
cargo check -p ecat --offline
cargo test -p ecat --features flink-doris --offline
cargo test -p ecat --features flink-paimon-doris --offline
cargo fmt -p ecat -- --check
```
Expected: 全部通过；`ecat` 默认构建的 `Cargo.toml` 新 optional deps 未启用（`cargo metadata`/`cargo tree` 可见 default 不含 `ecat-data-flink`）。

- [ ] **Step 5: 提交**

```bash
git commit --only ecat/Cargo.toml ecat/src/reexports.rs Cargo.lock -m "feat(ecat): add default-off flink/doris big-data facade features"
```

---

### Task 8: 文档同步（模式选择、配置、API、默认关闭说明）

**Files:**
- Modify: `docs/database-config-tutorial.md`（在 Doris `mysql_compat` 段之后追加「Flink + Doris / Paimon 大数据读写」章节）
- Modify: `docs/i18n/en/database-config-tutorial.md`（同章节英文镜像）
- Modify: `docs/api.md`（新增「大数据读写（Flink / Doris / Paimon）」接口表）
- Modify: `README.md`、`README.en.md`（功能列表加一条默认关闭的 big-data 说明；已知限制补 2–3 条）

**Interfaces:**
- Consumes: 全部公开 API/feature 名（Task 1–7）
- Produces: 文档；无代码接口

- [ ] **Step 1: 写 `docs/database-config-tutorial.md` 新章节**

必须包含：
1. 两种模式的启用条件表（与 Spec §3 一致：延迟、历史/重算、多引擎、运维成本、推荐默认）；
2. feature 开关表（全部默认关闭）：
   `ecat-data-flink/{jobs,doris,paimon}`、`ecat/{flink,sqlx,flink-doris,flink-paimon-doris}`；
3. Doris 查询/写入：`mysql_compat: "doris"` YAML 示例 + `SqlxClient::connect_doris` 代码，注明无多语句事务；
4. 模式 A 示例：`DorisSinkConfig` JSON/YAML 字段 + `create_table_sql`/`insert_select_sql` + `FlinkClient` 批/流 `session_properties`（`execution.runtime-mode`）+ 长跑作业用 `submit_statement`/`statement_status`/`wait_statement`/`cancel_statement`；
5. 模式 B 示例：`PaimonCatalogConfig::create_catalog_sql`、`PaimonTableConfig::create_table_sql`、Paimon 表 `insert_select_sql`，再由 `DorisSinkConfig` 做服务层表 + `INSERT INTO doris SELECT ... FROM paimon...`；注明 Doris 的 Paimon 外部 catalog 由 Doris 集群侧配置（e-cat 只给 SQL 说明）；
6. 安全与限制：标识符/字面量校验、`select_sql` 受信边界、凭据不落 Debug、`execute` 不返回行数/不支持事务/参数绑定、长跑流式作业由 Flink 平台托管、Doris 无多语句事务、Paimon 可见性延迟；
7. 真机门禁环境变量：`ECAT_TEST_FLINK_GATEWAY_URL`、`ECAT_TEST_DORIS_URL`、`ECAT_REQUIRE_LIVE_DB`。

- [ ] **Step 2: 同步英文镜像与 API/README**

- `docs/i18n/en/database-config-tutorial.md` 写同结构英文内容（配置字段名/类型码/feature 名保持一致）；
- `docs/api.md` 增加：
  | 接口 | 说明 |
  | `FlinkClient::{submit_statement, statement_status, wait_statement, cancel_statement}` | feature `jobs`；提交/状态/等待/取消；现有 `execute/query` 不变 |
  | `DorisSinkConfig::{to_flink_options, create_table_sql, insert_select_sql}` | feature `doris`；Flink Doris sink 选项与 DDL/DML |
  | `FlinkColumn` | 列名/类型校验 |
  | `PaimonCatalogConfig` / `PaimonTableConfig` | feature `paimon`；catalog/表 DDL 与 INSERT |
  | `SqlxClient::connect_doris` | Doris MySQL 协议便捷构造（`MysqlCompat::Doris`） |
  并注明所有新能力默认关闭，features：`flink`/`sqlx`/`flink-doris`/`flink-paimon-doris`；
- `README.md` / `README.en.md`：功能列表加「大数据读写（默认关闭）」条目，说明模式 A/B 与 feature 名；
  已知限制补：SQL 构建器信任边界与标识符校验、FlinkClient 无事务/参数绑定且长跑流式作业由 Flink 平台托管、Doris 无多语句事务、Paimon 无独立客户端（经 Flink/Doris/StarRocks/Spark 访问）。

- [ ] **Step 3: 文档校验**

Run:
```bash
grep -n "flink-doris\|flink-paimon-doris\|ECAT_TEST_DORIS_URL\|ECAT_TEST_FLINK_GATEWAY_URL" docs/database-config-tutorial.md docs/i18n/en/database-config-tutorial.md docs/api.md README.md README.en.md
```
Expected: 5 个文件均命中对应关键词；代码围栏成对（可用 `python3` 检查 ``` 数量为偶数）。

- [ ] **Step 4: 提交**

```bash
git commit --only docs/database-config-tutorial.md docs/i18n/en/database-config-tutorial.md docs/api.md README.md README.en.md -m "docs: document opt-in Flink Doris and Paimon lakehouse modes"
```

---

### Task 9: CI feature 门禁与收口验证

**Files:**
- Modify: `.github/workflows/ci.yml`（`check` job）
- Modify: `.gitlab-ci.yml`（`check` job `script`）

**Interfaces:**
- Consumes: 全部任务（1–8）
- Produces: CI 门禁

- [ ] **Step 1: 在 `.github/workflows/ci.yml` 的 `check` job 中追加步骤**

在现有 `cargo clippy --workspace --all-targets --locked -- -D warnings` 之后追加：
```yaml
      # 大数据读写默认关闭 feature：单开/组合编译与测试门禁。
      - run: cargo test -p ecat-data-flink --features jobs,doris,paimon --locked
      - run: cargo test -p ecat --features flink-doris --locked
      - run: cargo test -p ecat --features flink-paimon-doris --locked
```

- [ ] **Step 2: 在 `.gitlab-ci.yml` 的 `check` job 同位置追加**

```yaml
    - cargo test -p ecat-data-flink --features jobs,doris,paimon --locked
    - cargo test -p ecat --features flink-doris --locked
    - cargo test -p ecat --features flink-paimon-doris --locked
```

- [ ] **Step 3: 运行完整本地门禁**

```bash
cargo fmt -p ecat-data-flink -p ecat-data-sqlx -p ecat -- --check
cargo clippy -p ecat-data-flink --features jobs,doris,paimon --all-targets --offline -- -D warnings
cargo clippy -p ecat-data-sqlx --all-targets --offline -- -D warnings
cargo clippy -p ecat --features flink-paimon-doris --all-targets --offline -- -D warnings
cargo test -p ecat-data-flink --offline
cargo test -p ecat-data-flink --features jobs,doris,paimon --offline
cargo test -p ecat-data-sqlx --offline
cargo check -p ecat --no-default-features --offline
cargo test -p ecat --features flink-doris --offline
cargo test -p ecat --features flink-paimon-doris --offline
```
Expected: 全绿；无 `ECAT_REQUIRE_LIVE_DB` 时 live 测试打印 skip 并通过。

- [ ] **Step 4: 确认默认 feature 未变**

Run:
```bash
python3 - <<'PY'
import tomllib
d = tomllib.load(open('Cargo.toml', 'rb'))
# 仅确认 ecat/Cargo.toml 的 default 保持原样
import re
s = open('ecat/Cargo.toml', encoding='utf-8').read()
assert 'default = ["http", "grpc"]' in s
print('ecat default features unchanged')
PY
```
Expected: 输出 `ecat default features unchanged`；根 workspace 构建不新增非可选依赖。

- [ ] **Step 5: 提交**

```bash
git commit --only .github/workflows/ci.yml .gitlab-ci.yml -m "ci: gate default-off flink/doris big-data features"
```

---

## Self-Review Notes

- Spec §5.5 的 `connect_doris` 已在 Task 5 覆盖；Spec §6 的安全约束由 Task 1–4 的校验测试与 Task 2–3 的脱敏测试覆盖；Spec §8 的 CI/真机门禁由 Task 5、6、9 覆盖；Spec §9 的文档由 Task 8 覆盖。
- 所有新 feature 均不在 `default`；`ecat` 默认 feature 保持 `["http", "grpc"]`（Task 7/9 断言）。
- 真机环境（Flink SQL Gateway、Doris、目标 Doris connector 版本）未在本仓库 CI 常驻，由环境变量门禁测试覆盖；执行前需在有环境的机器上跑 `ECAT_REQUIRE_LIVE_DB=1` 验证。
