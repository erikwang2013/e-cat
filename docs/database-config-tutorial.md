# 数据库配置教程

**版本:** 2.4.2 · **日期:** 2026-08-01

e-cat 的 14 个数据后端均支持通过配置文件加载连接信息，无需在代码中硬编码。`username` / `password` 均为可选字段，省略则跳过认证。

---

## 快速开始

### 1. 创建配置文件

复制示例模板并根据实际环境修改：

```bash
cp config/databases.example.yaml databases.yaml
```

编辑 `databases.yaml`，填入真实的连接信息：

```yaml
# databases.yaml
sql:
  url: "postgres://myapp:secret@db.internal:5432/myapp"

redis:
  url: "redis://cache.internal:6379"

clickhouse:
  base_url: "http://ch.internal:8123"
  database: "analytics"
```

### 2. 引入依赖

```toml
[dependencies]
serde = { version = "1", features = ["derive"] }
serde_yaml = "0.9"
ecat-data-sqlx = { path = "../ecat-data-sqlx" }
ecat-data-redis = { path = "../ecat-data-redis" }
ecat-data-clickhouse = { path = "../ecat-data-clickhouse" }
```

### 3. 加载并使用

```rust
use ecat_data_redis::{RedisCache, RedisConfig};
use ecat_data_sqlx::{SqlxClient, SqlxConfig};
use ecat_data_clickhouse::{ClickhouseClient, ClickhouseConfig};
use serde::Deserialize;

#[derive(Deserialize)]
struct AppConfig {
    sql: SqlxConfig,
    redis: RedisConfig,
    clickhouse: ClickhouseConfig,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // 加载 YAML 配置
    let yaml = std::fs::read_to_string("databases.yaml")?;
    let cfg: AppConfig = serde_yaml::from_str(&yaml)?;

    // 创建数据库客户端 — 无硬编码连接信息
    let db = SqlxClient::from_config(cfg.sql).await?;
    let cache = RedisCache::from_config(cfg.redis).await?;
    let ch = ClickhouseClient::from_config(cfg.clickhouse);

    // 使用
    let rows = db.query("SELECT id, name FROM users LIMIT 10").await?;
    cache.set("health", b"ok", std::time::Duration::from_secs(30)).await?;

    Ok(())
}
```

---

## 完整配置参考

### 定义顶层配置结构体

```rust
use serde::Deserialize;

#[derive(Deserialize)]
pub struct DatabasesConfig {
    pub sql: ecat_data_sqlx::SqlxConfig,
    pub redis: ecat_data_redis::RedisConfig,
    pub memcached: ecat_data_memcached::MemcachedConfig,
    pub clickhouse: ecat_data_clickhouse::ClickhouseConfig,
    pub questdb: ecat_data_questdb::QuestdbConfig,
    pub elasticsearch: ecat_data_elasticsearch::ElasticsearchConfig,
    pub opensearch: ecat_data_opensearch::OpenSearchConfig,
    pub neo4j: ecat_data_neo4j::Neo4jConfig,
    pub nebulagraph: ecat_data_nebulagraph::NebulaGraphConfig,
    pub arangodb: ecat_data_arangodb::ArangoConfig,
    pub influxdb: ecat_data_influxdb::InfluxConfig,
    pub iotdb: ecat_data_iotdb::IotdbConfig,
}
```

### YAML 完整示例

见 `config/databases.example.yaml`。

---

## 各后端 Config 字段速查

### RDBMS — SqlxConfig

#### 原生池（PostgreSQL / MySQL / SQLite 三路）

按 URL scheme 自动选择原生驱动，无需额外配置：

| scheme | 驱动 |
|---|---|
| `postgres://` / `postgresql://` | PostgreSQL |
| `mysql://` / `mariadb://` | MySQL |
| `sqlite:` | SQLite |

- **时间类型原生支持**：旧版走 sqlx 的 `AnyPool` 时不支持时间类型，需要自己 `CAST` 成文本；现在时间列可直接读取。
- scheme 的**大小写与首尾空白都会被容忍**（`"POSTGRES://…"`、`" postgres://…"` 都可用）；无法识别的 scheme 会报错并**点名**是哪个。
- `mssql://` **不由本后端提供**（走 `ecat-data-mssql`），传给它会被明确拒绝。

#### 配置示例

```yaml
sql:
  url: "postgres://host:5432/dbname"
  # username: "app_user"    # 可选
  # password: "secret"      # 可选
```

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `url` | `String` | — | sqlx 连接串，支持 SQLite/PG/MySQL/TiDB |
| `username` | `Option<String>` | `None` | 可选：嵌入 URL 认证（与 password 配合） |
| `password` | `Option<String>` | `None` | 可选：嵌入 URL 认证（与 username 配合） |
| `max_connections` | `u32` | `10` | 池内最大连接数 |
| `min_connections` | `u32` | `0` | 保底连接数；会被夹到 ≤ `max_connections` |
| `acquire_timeout_secs` | `u64` | `30` | 等连接的超时；**`0` = 立即超时**（拿不到连接就失败），与 `query_timeout_secs` 的 `0` = 禁用相反 |
| `idle_timeout_secs` | `u64` | `600` | 空闲连接回收 |
| `max_lifetime_secs` | `u64` | `1800` | 连接最长存活 |
| `query_timeout_secs` | `u64` | `30` | 单次查询超时；**0 = 禁用** |
| `slow_query_ms` | `u64` | `1000` | 慢查询告警阈值（毫秒）；未配置 = 1000，**0 = 不打**（仅 `tracing` feature） |
| `test_before_acquire` | `bool` | `false` | 取连接时是否先 ping |
| `session_init` | `string[]` | 按方言 | 每条新连接的会话初始化语句 |
| `mysql_compat` | `"mysql"` / `"doris"` / `"starrocks"` | `"mysql"` | MySQL 协议兼容模式；仅 `mysql://` 生效 |

#### `session_init`（会话初始化）

每条新连接建立后，会依次执行这组语句：

| 方言 | 默认 `session_init` |
|---|---|
| PostgreSQL | `SET TIME ZONE 'UTC'`, `SET application_name = 'ecat'` |
| MySQL | `SET time_zone = '+00:00'` |
| SQLite | 无会话概念，默认为空 |

目的是让**库侧直接返回 UTC**，与框架「所有时间统一以 RFC3339 UTC 呈现」的约定对齐。

- **显式空数组 `[]` 表示「主动关闭」**，会覆盖方言默认（与 `query_timeout_secs: 0` 表示禁用是同一种「显式覆盖」约定）。
- 任一条语句失败 → 连接创建失败，**不静默降级**。

```yaml
sql:
  url: "mysql://host:3306/dbname"
  session_init:
    - "SET time_zone = '+00:00'"
    - "SET NAMES utf8mb4"
```

#### `mysql_compat`（Doris / StarRocks）

Doris 与 StarRocks 使用 MySQL wire protocol，但 sqlx 建连时默认会发
`SET sql_mode=(SELECT CONCAT(@@sql_mode,...))`；StarRocks 不支持该子查询，
连接会直接失败。`mysql_compat` 会在连接选项里关掉 `pipes_as_concat` 与
`no_engine_substitution`，并显式使用 `utf8mb4` / `utf8mb4_general_ci`：

```yaml
sql:
  url: "mysql://fe-host:9030/dbname"   # Doris / StarRocks 的 FE query_port
  mysql_compat: "starrocks"            # Doris 用 "doris"；原生 MySQL 保持默认
```

> 这两个开关无法通过 URL 参数设置，必须走配置字段或
> `SqlxClient::connect_with_mysql_compat()`。StarRocks 的 prepared DML 兼容性
> 依版本而异；如遇 1295，可在 URL 加 `?statement-cache-capacity=0` 并改用文本协议。
>
> **规划中（尚未实现）**：Flink 直写 Doris 与 Flink + Paimon + Doris 两种大数据读写模式
> 计划以默认关闭的 feature 提供（Flink SQL 构建、作业提交/状态/取消、Doris 读写便捷入口）；
> 选型与任务拆分见 [设计稿](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)与
> [实现计划](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)。

#### `warm_up()` — 预热

启动时主动建满 `min_connections` 再归还，让服务起来就是就绪态：

```rust
let db = SqlxClient::from_config(cfg).await?;
db.warm_up().await?;   // 启动时调用一次
```

为什么需要：sqlx 的 `min_connections` 由**后台任务异步维护**，`connect()` 返回时不保证已建满 —— 启动后的第一波请求会与后台任务抢跑。

#### 可观测性 feature（`metrics` / `health` / `tracing`）

三个 feature **默认关闭**（避免把 axum —— `ecat-metrics` / `ecat-health` 的依赖 —— 拖进核心依赖树），按需开启。`ecat-data-mssql` 提供同样的三个。

```toml
ecat-data-sqlx = { path = "../ecat-data-sqlx", features = ["metrics", "health", "tracing"] }
```

```rust
use std::sync::Arc;
use ecat_data_sqlx::{RdbmsHealthCheck, SqlxClient, SqlxConfig, register_pool_metrics};
use ecat_health::HealthRegistry;

let db = SqlxClient::from_config(cfg).await?;

// metrics：注册后 /metrics 端点自动多出四个指标 ——
// ecat_rdbms_pool_connections（gauge，带 state="idle"/"active"）、
// ecat_rdbms_pool_timeouts_total、ecat_rdbms_query_timeout_total、
// ecat_rdbms_transactions_leaked_total（都是 counter，带 backend 标签）
register_pool_metrics("primary", db.pool());

// health：SELECT 1 连通性探针，注册到 /health 的 readyz
let registry = HealthRegistry::new()
    .with_check(RdbmsHealthCheck::new("sql", Arc::new(db)));
```

`tracing` feature 在查询超过 `slow_query_ms` 时打 warn（耗时 + 截断到前 200 字符的 SQL）。该字段只被这个 feature 读取 —— feature 关闭时仍会解析，但不生效。

#### 时间与日期：统一 RFC3339 UTC

**sqlite 的时间/日期文本会被改写为 RFC3339 UTC**：

- 形如 `2026-10-05 12:34:56` 的文本 → `"2026-10-05T12:34:56Z"`
- 形如 `2026-10-05` 的文本 → `"2026-10-05T00:00:00Z"`（UTC 午夜瞬时）

原因：sqlite 没有类型系统，形如日期/时间的文本本就有歧义，框架统一按时间处理。

**副作用**：版本号、业务编码这类「恰好长成日期形状」的文本列也会被改写。如果不需要这种行为，把该列显式 CAST 成非日期形状，或用别的类型。

PG / MySQL 的真实 `DATE` / `TIMESTAMP` 列同样以 RFC3339 UTC 字符串呈现，**纯日期也带 `T00:00:00Z`** —— 因为 `"2026-10-05"` 不是合法 RFC3339，框架内部统一用一种格式，便于上层解析。

### Redis — RedisConfig

```yaml
redis:
  url: "redis://host:6379"
  # password: "auth_token"     # 可选
  # query_timeout_secs: 30     # 可选：单次命令超时，0 = 禁用
  # breaker: {}                # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
```

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `url` | `String` | — | Redis 连接 URL |
| `password` | `Option<String>` | `None` | 可选：Redis AUTH 密码 |
| `query_timeout_secs` | `Option<u64>` | `30` | 单次命令超时秒数；**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 保守默认 | 熔断阈值与窗口；可省字段，`breaker: {}` 即全默认 |

**能力边界**：本 client 用 `MultiplexedConnection`（一条 TCP 服务所有并发），**不是连接池** —— 缓存负载下这比池更优：连接数与往返都更低。代价是**有状态命令序列不能用它**：`MULTI`/`EXEC` 事务、`WATCH`、`SUBSCRIBE`、阻塞命令需要独占连接，多路复用下会与其它命令交错；需要时用 `redis::Client::get_async_connection()` 另开一条专用连接。

**超时**：配置里的 `query_timeout_secs: 0` 是**禁用**（不是「0 秒超时」），未配置才是默认 30 秒；库层 `run_with_timeout(kind, Some(Duration::ZERO), fut)` 则相反 —— 那是**立即超时**（tokio 先 poll 内层，已就绪的 future 仍会成功）。两个「0」含义不同，直接调库函数时别照配置填。

**熔断默认开启** —— 保守阈值（失败率 0.5、窗口 30 秒、半开探测 3 次、打开 10 秒）下只在持续失败时打开。**当前没有总开关**：`BreakerConfig` 只有这四个阈值字段，没有 `enabled`，写 `{"enabled": false}` 只会得到反序列化错误。真要停用，只能把阈值调到不可能触发（如 `failure_ratio: 1.1`）。

### Memcached — MemcachedConfig

```yaml
memcached:
  # username: "memcache"    # 可选: 保留字段（当前为内存实现）
  # password: "secret"      # 可选: 保留字段
  {}
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `username` | `Option<String>` | 可选：保留字段 |
| `password` | `Option<String>` | 可选：保留字段 |

当前为内存实现，认证字段预留。

### ClickHouse — ClickhouseConfig

```yaml
clickhouse:
  base_url: "http://host:8123"
  database: "default"
  # username: "default"     # 可选
  # password: "secret"      # 可选
  # query_timeout_secs: 30  # 可选：单次调用超时，0 = 禁用
  # breaker: {}             # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32     # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `base_url` | `String` | — | HTTP 接口地址 |
| `database` | `String` | `"default"` | 数据库名 |
| `username` | `Option<String>` | `None` | 可选：HTTP Basic Auth 用户名 |
| `password` | `Option<String>` | `None` | 可选：HTTP Basic Auth 密码 |
| `query_timeout_secs` | `Option<u64>` | `30` | 单次调用超时秒数；**`0` = 禁用**（同 Redis） |
| `breaker` | `Option<BreakerConfig>` | 保守默认 | 熔断阈值与窗口；同样没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | `32` | 并发上限；**本 crate 自己的信号量**，不是 reqwest 的旋钮（reqwest 只有 `pool_max_idle_per_host` 空闲保留数，没有最大连接数） |

**两层超时**：`from_config` 建的 `reqwest::Client`（`ecat-tls`）自带 5 秒连接超时 + 30 秒总超时，`query_timeout_secs` 是**外层**预算 —— 两层都在时**谁先到谁生效**；内层那次的错误是 `RdbmsError::Database`，**不计入** `ecat_outbound_timeouts_total`（`metrics` feature 的计数器）。`new` / `with_auth` 走裸 `reqwest::Client::new()`，没有内层超时。

### QuestDB — QuestdbConfig

```yaml
questdb:
  base_url: "http://host:9000"
  # username: "admin"     # 可选
  # password: "quest"     # 可选
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | HTTP API 地址 |
| `username` | `Option<String>` | 可选：HTTP Basic Auth 用户名 |
| `password` | `Option<String>` | 可选：HTTP Basic Auth 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

**错误类型**：QuestDB 走 `SqlExecutor`（RDBMS 家族）—— 超时是 `RdbmsError::Timeout`，
熔断拒绝是 `RdbmsError::Connection("circuit breaker is open")`；其余 HTTP 后端统一为
`ecat_errors::Error`（`code = DeadlineExceeded` / `Unavailable`，`reason` = 后端名）。

### Elasticsearch — ElasticsearchConfig

```yaml
elasticsearch:
  base_url: "http://host:9200"
  # username: "elastic"   # 可选
  # password: "secret"    # 可选
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | REST API 地址 |
| `username` | `Option<String>` | 可选：HTTP Basic Auth 用户名 |
| `password` | `Option<String>` | 可选：HTTP Basic Auth 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### OpenSearch — OpenSearchConfig

```yaml
opensearch:
  base_url: "http://host:9200"
  # username: "admin"     # 可选
  # password: "secret"    # 可选
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | REST API 地址 |
| `username` | `Option<String>` | 可选：HTTP Basic Auth 用户名 |
| `password` | `Option<String>` | 可选：HTTP Basic Auth 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### InfluxDB — InfluxConfig

```yaml
influxdb:
  base_url: "http://host:8086"
  org: "myorg"
  bucket: "mybucket"
  token: "my-token"
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | InfluxDB 2.x API 地址 |
| `org` | `String` | 组织名 |
| `bucket` | `String` | 桶名 |
| `token` | `String` | 认证令牌 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### Neo4j — Neo4jConfig

```yaml
neo4j:
  base_url: "http://host:7474"
  username: "neo4j"
  password: "secret"
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | REST API 地址 |
| `username` | `String` | 用户名 |
| `password` | `String` | 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### NebulaGraph — NebulaGraphConfig

```yaml
nebulagraph:
  base_url: "http://host:19669"
  space: "my_space"
  # username: "root"      # 可选
  # password: "nebula"    # 可选
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | API 地址 |
| `space` | `String` | 图空间名 |
| `username` | `Option<String>` | 可选：HTTP Basic Auth 用户名 |
| `password` | `Option<String>` | 可选：HTTP Basic Auth 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### ArangoDB — ArangoConfig

```yaml
arangodb:
  base_url: "http://host:8529"
  db: "mydb"
  username: "root"
  password: "secret"
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | API 地址 |
| `db` | `String` | 数据库名 |
| `username` | `String` | 用户名 |
| `password` | `String` | 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### IoTDB — IotdbConfig

```yaml
iotdb:
  base_url: "http://host:18080"
  username: "root"
  password: "root"
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | REST API 地址 |
| `username` | `String` | 用户名 |
| `password` | `String` | 密码 |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口，省略 = 保守默认（0.5 / 30s / 打开 10s）；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；**本 crate 自己的信号量**，不是 reqwest 的旋钮 |

### TDengine — TdengineConfig

```yaml
tdengine:
  base_url: "http://host:6041"
  username: "root"
  password: "taosdata"
  # database: "my_db"        # 可选：不填则用 REST 路径里的默认库
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `base_url` | `String` | REST 接口地址（taosAdapter，默认端口 6041） |
| `username` | `String` | 用户名 |
| `password` | `String` | 密码 |
| `database` | `Option<String>` | 可选：默认库名（拼进 REST 路径） |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；本 crate 自己的信号量 |

**整次调用一个预算**：`write()` 会把一批数据点分片成多次 HTTP 请求，`query_timeout_secs` 罩住**整次调用**（所有分片），不是每片一个预算。

### MongoDB — MongoConfig

```yaml
mongodb:
  url: "mongodb://host:27017"
  database: "app"
  # max_pool_size: 10        # 可选：连接池上限，省略 = 驱动默认（**10**）
  # min_pool_size: 0         # 可选：连接池下限（后台保活连接数）
  # query_timeout_secs: 30   # 可选：单次命令超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `url` | `String` | 连接 URI（认证、副本集、TLS 选项都写在 URI 里） |
| `database` | `String` | 数据库名 |
| `max_pool_size` | `Option<u32>` | 连接池上限；省略 = 驱动默认 **10**（`mongodb` 3.8.0 实测，非 100） |
| `min_pool_size` | `Option<u32>` | 连接池下限；省略 = 驱动默认 `0` |
| `query_timeout_secs` | `Option<u64>` | 单次命令超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口；没有 `enabled` 总开关 |

**并发背压走驱动连接池**：本 crate **没有** `max_concurrency`（也不是 HTTP）—— 驱动自带连接池，需要更高并发就显式配 `max_pool_size`。

### S3 / MinIO — S3Config

```yaml
s3:
  endpoint: "http://host:9000"
  region: "us-east-1"
  access_key: "minioadmin"
  secret_key: "minioadmin"
  # query_timeout_secs: 30   # 可选：单次调用超时，0 = 禁用
  # breaker: {}              # 可选：熔断配置，省略 = 保守默认（0.5 / 30s / 打开 10s）
  # max_concurrency: 32      # 可选：并发上限（本 crate 的信号量）
```

| 字段 | 类型 | 说明 |
|------|------|------|
| `endpoint` | `String` | S3 兼容服务地址（MinIO / 自建网关） |
| `region` | `String` | 签名用的区域；MinIO 对取值不敏感，填 `us-east-1` 即可 |
| `access_key` | `String` | Access Key |
| `secret_key` | `String` | Secret Key |
| `query_timeout_secs` | `Option<u64>` | 单次调用超时秒数；省略 = `30`，**`0` = 禁用** |
| `breaker` | `Option<BreakerConfig>` | 熔断阈值与窗口；没有 `enabled` 总开关 |
| `max_concurrency` | `Option<usize>` | 并发上限（默认 `32`）；本 crate 自己的信号量 |

**整次调用一个预算**：`list()` 跟随 continuation token 翻页、一次调用发多个 GET，超时罩住**整次翻页**。

> **出站韧性共同点**（本节全部 HTTP 后端）：顺序 **许可 → 熔断 → 超时**；超时错误 `code = DeadlineExceeded`，熔断拒绝 `code = Unavailable` 且 `message = "circuit breaker is open"`；`metrics` feature 下按 `ecat_outbound_timeouts_total{backend="<配置节名>"}` 计数 —— 标签是**配置节名**（`"arangodb"` / `"mongodb"` / …），不是 trait 类别名。

---

## 程序化创建

### 无需认证

```rust
let es = ElasticsearchClient::new("http://localhost:9200");
let ch = ClickhouseClient::new("http://localhost:8123", "default");
```

### 带认证

```rust
let es = ElasticsearchClient::with_auth("http://es:9200", "elastic", "secret");
let ch = ClickhouseClient::with_auth("http://ch:8123", "default", "admin", "pass");
let qdb = QuestdbClient::with_auth("http://qdb:9000", "admin", "quest");
let ng = NebulaGraphClient::with_auth("http://ng:19669", "space1", "root", "nebula");
```

---

---

## TLS 证书配置

各数据后端普遍支持可选的 TLS 客户端认证（`tls` 字段），但有**两处例外**：`ecat-data-sqlx` 不支持该字段，配了会启动报错（其 TLS 走 URL 参数）；`ecat-data-memcached` 的该字段**静默无效** —— 声明了，但全 crate 无人读取。

### 配置示例

```yaml
clickhouse:
  base_url: "https://ch.internal:8443"
  tls:
    ca_cert: "/etc/ecat/ca.pem"
    client_cert: "/etc/ecat/client.pem"
    client_key: "/etc/ecat/client-key.pem"
    # skip_verify: true  # 仅测试环境
```

### 证书自动生成（ecat-tls）

```rust
use ecat_tls::{generate_ca, generate_server_cert, generate_client_cert};

// 1. 生成 CA
let ca = generate_ca("MyOrg")?;
std::fs::write("ca.pem", &ca.cert_pem)?;
std::fs::write("ca-key.pem", &ca.key_pem)?;

// 2. 生成服务端证书
let srv = generate_server_cert("db.example.com")?;
std::fs::write("server.pem", &srv.cert_pem)?;
std::fs::write("server-key.pem", &srv.key_pem)?;

// 3. 生成客户端证书（mTLS）
let client = generate_client_cert("myapp")?;
std::fs::write("client.pem", &client.cert_pem)?;
std::fs::write("client-key.pem", &client.key_pem)?;
```

### 手动生成（OpenSSL）

```bash
# CA
openssl req -x509 -newkey rsa:4096 -keyout ca-key.pem -out ca.pem -days 3650 -nodes

# 服务端证书
openssl req -new -newkey rsa:4096 -keyout server-key.pem -out server.csr -nodes -subj "/CN=db.example.com"
openssl x509 -req -in server.csr -CA ca.pem -CAkey ca-key.pem -out server.pem -days 365

# 客户端证书 (mTLS)
openssl req -new -newkey rsa:4096 -keyout client-key.pem -out client.csr -nodes -subj "/CN=myapp"
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca-key.pem -out client.pem -days 365
```

### TLS 字段说明

| 字段 | 类型 | 说明 |
|------|------|------|
| `ca_cert` | `Option<String>` | CA 证书 PEM 路径（验证服务端） |
| `client_cert` | `Option<String>` | 客户端证书 PEM 路径（mTLS） |
| `client_key` | `Option<String>` | 客户端私钥 PEM 路径（mTLS） |
| `skip_verify` | `Option<bool>` | 跳过证书验证（仅测试） |

---

## 进阶用法

### 环境变量覆盖

```rust
use std::env;

fn load_config() -> Result<SqlxConfig, Box<dyn std::error::Error>> {
    let mut cfg: SqlxConfig = serde_yaml::from_str(
        &std::fs::read_to_string("databases.yaml")?
    )?;
    if let Ok(url) = env::var("DATABASE_URL") {
        cfg.url = url;
    }
    Ok(cfg)
}
```

### 结合 ecat-config 框架

```rust
use ecat_config::{Config, FileSource};

let mut app_config = Config::new();
app_config.load(&FileSource::new("databases.yaml")).await?;

let redis_cfg: RedisConfig = serde_json::from_value(
    app_config.get::<serde_json::Value>("redis").unwrap()
)?;
let cache = RedisCache::from_config(redis_cfg).await?;
```

### 按需配置

不用的数据库在 YAML 中省略，Rust 结构体用 `Option` 标记：

```rust
#[derive(Deserialize)]
struct AppConfig {
    sql: SqlxConfig,
    redis: Option<RedisConfig>,
    clickhouse: Option<ClickhouseConfig>,
}
```

---

### MySQL 8.4 / 9 兼容说明

- 认证插件使用 `caching_sha2_password`；9.x 已移除 `mysql_native_password`，不要用它绕过连接失败。
- 复制状态：8.4/9 使用 `SHOW REPLICA STATUS`；binlog 位置用 `SHOW BINARY LOG STATUS`。
  8.0 的 `SHOW MASTER STATUS` 只保留在版本分支中。
- `RANGE COLUMNS` 分区语法未变；首次分区转换的锁级别/算法需在目标版本实测。
- `SqlxConfig` 的 TLS 仍通过 URL 参数配置（如 `?ssl-mode=REQUIRED`）；`tls` 字段配了会启动报错。

## 数据层横向扩展配置

分库分表、冷热分层、迁移、Saga 与 2PC 的配置不在 `database:` 数据后端段内；它们分别属于
新 crate / feature。示例见 [sharding-tiering.example.yaml](../config/sharding-tiering.example.yaml)
与 [数据层横向扩展指南](data-layer-scaleout.md)。

```yaml
sharding:
  mode: proxy
  catalog: { tables: [] }

tiering:
  enabled: true
  hot_days: 180
  tables: []
```

`ecat-tier run|verify` 的 CLI 配置文件还要求顶层 `database:` 与 `tiering:`；冷后端
（ClickHouse/S3）由环境变量提供连接信息。

## 相关文档

- [审计报告 r5](audit-report-2026-08-01-r5.md)
- [TLS 证书认证教程](tls-certificate-tutorial.md)
- [示例配置文件](../config/databases.example.yaml)
- [分片与分层示例](../config/sharding-tiering.example.yaml)
- [数据层横向扩展指南](data-layer-scaleout.md)
