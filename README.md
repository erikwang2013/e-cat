<!-- Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz -->
# Ecat

[English](README.en.md) | [日本語](docs/i18n/ja/README.md) | [한국어](docs/i18n/ko/README.md) | [Русский](docs/i18n/ru/README.md) | [Deutsch](docs/i18n/de/README.md) | [Français](docs/i18n/fr/README.md) | [Español](docs/i18n/es/README.md) | [Português](docs/i18n/pt/README.md) | [हिन्दी](docs/i18n/hi/README.md) | [العربية](docs/i18n/ar/README.md) | [বাংলা](docs/i18n/bn/README.md) | [Bahasa Indonesia](docs/i18n/id/README.md) | 简体中文

Ecat中文名：一只猫

**一只猫** 是对标 [go-kratos/kratos](https://github.com/go-kratos/kratos) v3 的 Rust 微服务框架（v12.0.1 · 74 crates）。

提供 API-first 开发体验、可插拔的组件架构、统一的 HTTP/gRPC 中间件抽象，以及完备的 CLI 工具链。让熟悉 Kratos 的开发者可以无缝上手，同时充分利用 Rust 的类型安全、零成本抽象和极致性能。

<p align="center">
  <img src="docs/e-cat.svg" alt="Ecat 项目宠物（动态）" width="220" />
</p>

## 设计架构

```
┌──────────────────────────────────────────────────────────────┐
│                         ecat-cli                             │
│        (new │ proto │ run --watch │ build │ upgrade)         │
├──────────────────────────────────────────────────────────────┤
│                     ecat (应用生命周期)                         │
│      AppBuilder → App { name, servers, hooks, ... }         │
├────────────────────┬────────────────────┬────────────────────┤
│     transport      │    middleware      │     registry       │
│     ─────────      │    ──────────      │     ────────       │
│     HTTP (axum)    │    RecoveryLayer   │     memory         │
│     gRPC (tonic)   │    TracingLayer    │     consul         │
│     encoding       │    LoggingLayer    │                    │
│                    │    TimeoutLayer    │                    │
│                    │    RateLimitLayer  │                    │
│                    │    SecurityLayer   │                    │
│                    │    CircuitBreaker  │                    │
│                    │    Auth (JWT/API)  │                    │
├────────────────────┼────────────────────┼────────────────────┤
│     config         │     errors         │     metadata       │
│     ──────         │     ──────         │     ────────       │
│     file / env     │     ErrorCode      │     key-value      │
│     remote source  │     Error          │     HTTP/gRPC      │
├────────────────────┴────────────────────┴────────────────────┤
│                         data 层                               │
│     ────────────────────────────────────────────────          │
│     rdbms:   SQLite / PostgreSQL / MySQL / TiDB              │
│     sharding: ShardRouter / scatter / Snowflake / outbox     │
│     tiering:  TieredQuery / ClickHouse / S3                  │
│     distributed: Saga / opt-in 2PC / fencing lock            │
│     cache:   Redis (single / shared pool)                    │
│     config:  remote (Consul KV / etcd)                       │
│     registry: consul / etcd                                  │
├──────────────────────────────────────────────────────────────┤
│                       ecat-protos                             │
│     (共享 .proto 定义: errors, metadata, ...)                 │
└──────────────────────────────────────────────────────────────┘
```

### 请求处理流程

```
客户端请求
  │
  ├─ HTTP 0.0.0.0:8000 ──→ axum::Router ──┐
  │                                        │
  └─ gRPC 0.0.0.0:9000 ──→ tonic::Server ─┤
                                      │
                              ┌───────┴───────┐
                              │   Middleware   │
                              │   ──────────   │
                              │ 1. Recovery    │  捕获 panic
                              │ 2. Tracing     │  注入 trace_id
                              │ 3. Logging     │  请求日志
                              │ 4. Auth        │  认证鉴权
                              │ 5. Metrics     │  指标采集
│ 6. Security    │  攻击检测
│ 7. CircuitBrk  │  熔断保护
                              └───────┬───────┘
                                      │
                              ┌───────┴───────┐
                              │    Handler     │  用户业务逻辑
                              │ (tower::Service)│
                              └───────┬───────┘
                                      │
                              ┌───────┴───────┐
                              │   Response     │  编码序列化
                              │ JSON/Protobuf  │
                              └───────────────┘
```

## 功能

- **API-first**：Protobuf 定义 API、错误码、元数据；prost + tonic-prost-build 代码生成
- **双协议支持**：HTTP（axum）和 gRPC（tonic）共用同一套 tower::Layer 中间件
- **可插拔架构**：Registry、Config、Logging、Encoding 全部通过 trait 抽象，默认提供生产可用实现
- **中间件体系**：内置 Recovery、Tracing、Logging、Timeout、RateLimit、Security、CircuitBreaker、MetricsLayer、RetryLayer、ValidateLayer、IdempotencyLayer、CORS（cors feature）；通过 tower::ServiceBuilder 组合
- **应用生命周期**：Builder 模式构建 App，多 Server 并发启动，SIGTERM/SIGINT 信号处理，start/stop 生命周期钩子
- **类型安全**：基于 protobuf 的错误码体系，编译期 HTTP 状态码映射
- **可观测性**：tracing + Prometheus + Health 端点（/health、/ready）
- **攻击检测**：SecurityLayer 自动检测 SQL 注入、XSS、SSRF 等攻击模式，阻断高危请求
- **服务间通信**：HttpClient 集成服务发现与负载均衡，CircuitBreaker 熔断保护
- **认证鉴权**：JWT / API Key 认证中间件，Claims 传递至请求上下文
- **消息与事件**：MessageQueue trait + EventBus 本地/远程 Pub/Sub
- **分布式追踪**：请求 span、trace_id 注入/提取
- **gRPC 客户端**：GrpcClient 集成服务发现与负载均衡
- **多协议**：HTTP、gRPC、WebSocket、GraphQL 统一路由
- **多数据源**：RDBMS（SQLite/PG/MySQL/TiDB/SQL Server/Doris/StarRocks）、缓存（Redis/Memcached）、搜索（OpenSearch/Elasticsearch）、图（Neo4j/NebulaGraph/ArangoDB）、时序（InfluxDB/IoTDB/QuestDB/TDengine）、文档（MongoDB）、宽列（HBase/Cassandra）、对象存储（S3/MinIO/HDFS）、OLAP/湖仓（ClickHouse/Trino/Druid/Kylin/Spark/Flink/Hive/Iceberg/Delta Sharing/Hudi/Paimon）
- **数据层横向扩展**：分库分表（ShardRouter / scatter / Snowflake / outbox，client 模式支持物理表名映射）、冷热分层（ArchiveJob / TieredQuery / ClickHouse / S3）、分片迁移、Saga（租约心跳）、opt-in XA 2PC（含跨分片 `begin_xa` 辅助）、fencing lock、Consul/etcd 拓扑与 Redis 共享池；全部按 feature 接入且默认关闭（详见[数据层横向扩展指南](docs/data-layer-scaleout.md)）
- **缓存防护与请求幂等**：`CacheProtection` 提供负缓存（穿透）、singleflight + Redis 互斥重建（击穿）、TTL 抖动（雪崩）；`IdempotencyLayer` 按 `Idempotency-Key` 去重、并发 409、完成响应重放与取消释放（内存 / Redis 存储）

### Kratos 概念映射

| Kratos (Go) | e-cat (Rust) | 说明 |
|-------------|-------------|------|
| `kratos.New()` | `App::builder()` | Builder 模式 |
| `http.Handler` | `tower::Service` | Rust 生态标准 trait |
| `http.Server` | `axum::Router` | 社区主流 HTTP 框架 |
| `grpc.Server` | `tonic::transport::Server` | 最成熟的 gRPC 实现 |
| `proto generate` | `prost + tonic-prost-build` | 社区标准 protobuf |
| `registry.Discovery` | `Registry` trait | 可插拔注册发现 |
| `config.Source` | `ConfigSource` trait | 多源配置加载 |

## 技术栈

| 组件 | 选型 |
|------|------|
| 异步运行时 | **tokio** |
| HTTP | **axum** |
| gRPC | **tonic** |
| Protobuf | **prost + tonic-prost-build** |
| 中间件 | **tower::Service / Layer** |
| 日志/追踪 | **tracing + trace_id propagation** |
| 指标 | **prometheus** |
| 序列化 | **serde + prost** |
| 攻击检测 | **security-rust** |
| RDBMS | **sqlx** |
| Redis | **redis-rs** |
| Redis 池 | **deadpool** |
| JWT | **jsonwebtoken** |
| HTTP Client | **reqwest** |
| CLI | **clap** |

## 性能

本机 loopback 全链路基准（HTTP/gRPC + MySQL 9 + Redis 7，8 并发、每轮 1 万请求 × 5 轮）：最终合并运行中 HTTP 读 max 5.9–9.2ms、gRPC 读 max 6.0–8.4ms，读样本合计 0/100,000 ≥10ms、0 错误（因最高温度 91°C 标记 noisy）。写路径单独报告，不在 10ms SLO 内；共享笔记本上的结果是 best-effort，不是生产保证。方法、探针归因、噪声区间与复现命令见[性能基准](docs/performance.md)。

## 支持的数据平台（34 项）

| 类别 | 数据库 | Crate | 状态 | 超时/熔断 |
|------|--------|-------|------|------|
| RDBMS | SQLite | `ecat-data-sqlx` | ✅ 已实现 | ✅ 超时 + 熔断 |
| RDBMS | PostgreSQL | `ecat-data-sqlx` | ✅ 已实现 | ✅ 超时 + 熔断 |
| RDBMS | MySQL | `ecat-data-sqlx` | ✅ 已实现 | ✅ 超时 + 熔断 |
| RDBMS | TiDB | `ecat-data-sqlx` | ✅ 已实现 | ✅ 超时 + 熔断 |
| RDBMS | SQL Server | `ecat-data-mssql` | ✅ tiberius-ng | ✅ 超时 + 熔断 |
| 缓存 | Redis | `ecat-data-redis` | ✅ 已实现 | ✅ 超时 + 熔断 |
| 搜索 | OpenSearch | `ecat-data-opensearch` | ✅ 已实现 | ✅ 超时 + 熔断 |
| 搜索 | Elasticsearch | `ecat-data-elasticsearch` | ✅ 已实现 | ✅ 超时 + 熔断 |
| 缓存 | Memcached | `ecat-data-memcached` | ⚠️ 内存实现（非生产，勿用于持久缓存） | — |
| OLAP | ClickHouse | `ecat-data-clickhouse` | ✅ 已实现 | ✅ 超时 + 熔断 |
| OLAP | Apache Doris | `ecat-data-sqlx` | ✅ MySQL 协议（`mysql_compat: "doris"`） | ✅ 超时 + 熔断 |
| OLAP | StarRocks | `ecat-data-sqlx` | ✅ MySQL 协议（`mysql_compat: "starrocks"`） | ✅ 超时 + 熔断 |
| OLAP | Trino | `ecat-data-trino` | ✅ SQL over HTTP | ✅ 超时 + 熔断 |
| OLAP | Apache Druid | `ecat-data-druid` | ✅ SQL HTTP | ✅ 超时 + 熔断 |
| OLAP | Apache Kylin | `ecat-data-kylin` | ✅ REST API | ✅ 超时 + 熔断 |
| OLAP | Apache Spark | `ecat-data-spark` | ✅ Livy REST | ✅ 超时 + 熔断 |
| OLAP | Apache Flink | `ecat-data-flink` | ✅ SQL Gateway | ✅ 超时 + 熔断 |
| OLAP | Apache Hive | 经 Trino Hive connector | ✅ 通过 Trino 查询 | ✅（随 Trino） |
| 图 | Neo4j | `ecat-data-neo4j` | ✅ REST API | ✅ 超时 + 熔断 |
| 图 | NebulaGraph | `ecat-data-nebulagraph` | ✅ REST API | ✅ 超时 + 熔断 |
| 图 | ArangoDB | `ecat-data-arangodb` | ✅ REST API | ✅ 超时 + 熔断 |
| 时序 | InfluxDB | `ecat-data-influxdb` | ✅ HTTP API | ✅ 超时 + 熔断 |
| 时序 | Apache IoTDB | `ecat-data-iotdb` | ✅ REST API | ✅ 超时 + 熔断 |
| 时序 | QuestDB | `ecat-data-questdb` | ✅ HTTP API | ✅ 超时 + 熔断 |
| 时序 | TDengine | `ecat-data-tdengine` | ✅ REST API | ✅ 超时 + 熔断 |
| 文档 | MongoDB | `ecat-data-mongodb` | ✅ 原生驱动 | ✅ 超时 + 熔断 |
| 宽列 | Apache HBase | `ecat-data-hbase` | ✅ REST（hbase-rest） | ✅ 超时 + 熔断 |
| 宽列 | Apache Cassandra | `ecat-data-cassandra` | ✅ CQL 原生（scylla） | ✅ 超时 + 熔断 |
| 对象存储 | S3 / MinIO | `ecat-data-s3` | ✅ reqwest+rustls | ✅ 超时 + 熔断 |
| 对象存储 | Hadoop HDFS | `ecat-data-hadoop` | ✅ WebHDFS | ✅ 超时 + 熔断 |
| 湖仓元数据 | Apache Iceberg | `ecat-data-iceberg` | ✅ REST Catalog（仅元数据） | ✅ 超时 + 熔断 |
| 湖仓共享 | Delta Lake | `ecat-data-delta-sharing` | ✅ Delta Sharing（只读） | ✅ 超时 + 熔断 |
| 湖仓查询 | Apache Hudi | 经 Trino / Spark | ✅ 通过引擎查询 | 随引擎 |
| 湖仓查询 | Apache Paimon | 经 Flink / Spark / StarRocks / Doris | ✅ 通过引擎查询 | 随引擎 |

> **超时/熔断**：超时 = 查询超时 `query_timeout_secs`（默认 30 秒，`0` = 禁用；除 memcached 内存实现外，**所有**数据后端均可配，MongoDB 的并发背压走驱动连接池 `max_pool_size`）；熔断 = **每个 client 自带** `ecat_circuit_breaker::Breaker`（失败率 0.5 / 窗口 30 秒 / 半开探测 3 / 打开 10 秒，无 `enabled` 总开关）；HTTP 后端另有 `max_concurrency`（默认 32）。`ecat_data::CircuitBreakerExecutor` 仍可包装任意 `SqlExecutor` 后端。读写分离用 `ecat_data::RdbmsRouting`：写落主库、读落副本轮询，并**跳过已熔断的副本**；副本全不可用时默认降级读主，`fallback_to_primary(false)` 则报 `RdbmsError::NoAvailableReplica`。

> 所有数据后端通过统一的 trait 抽象（`RdbmsClient` 管事务、`SqlExecutor` 管执行与方言 / `Cache` / `SearchClient` / `GraphClient` / `TsdbClient` / `DocumentClient` / `StorageClient` / `WideColumnClient`），按需引入对应 contrib crate。Iceberg / Delta Sharing 不属于这些 trait，是独立的目录/共享元数据客户端；Hive / Hudi / Paimon 通过 Trino / Flink / Spark 查询，不提供独立 client。

> **湖仓/引擎接入说明**：Hive 通过 Trino Hive connector（需 Hive Metastore 或 Glue）；Hudi 通过 Trino Hudi connector（需 Hudi ≥ 0.12.3、HMS、Parquet，且表已 sync 到 HMS）或 Spark；Paimon 通过 Flink / Spark / StarRocks / Doris（Trino 的 Paimon 插件锁 Trino 440）；Delta Sharing 只能读 provider 共享的表，不能读任意路径。Iceberg / Delta Sharing 客户端只做元数据，不解析 Parquet / manifest / 快照。每个后端均提供 `XxxConfig` 结构体（`#[derive(Deserialize)]`），支持从 JSON/YAML 配置文件加载连接信息。

> **构造器命名约定**：消息队列 crate（`ecat-mq-*`）主构造器统一为 `connect`（如 `KafkaMq::connect(brokers)`、`MqttMq::connect(url)`），另提供 `from_config` 从配置加载；数据后端 crate（`ecat-data-*`）多数主构造器为 `new`，例外：`ecat-data-redis` / `ecat-data-sqlx` / `ecat-data-mssql` 沿用 `connect`，`ecat-data-mongodb` / `ecat-data-s3` 仅提供 `from_config`，`ecat-data-cassandra` 使用 `async` 的 `connect` / `from_config`（scylla 建 session 是异步的）。此为既有约定，不强制统一（避免破坏性变更）；3.0 窗口可评估统一。

### 工作流编排（4 个引擎）

| 引擎 | Crate | 创建 | 触发 | 状态/取消 | 列表 | 说明 |
|------|-------|------|------|-----------|------|------|
| Apache Airflow | `ecat-workflow-airflow` | ❌（DAG 以文件部署） | ✅ | ✅ / ✅（标 failed） | ✅（需 dag_id） | 默认 API v2，可配 v1 |
| Apache DolphinScheduler | `ecat-workflow-dolphinscheduler` | ✅（workflow 风格含 release） | ✅ | ✅ / ✅ | ✅ | 默认 3.3+ `workflow-*`，可配 3.2 `legacy` |
| Azkaban | `ecat-workflow-azkaban` | ✅ | ✅ | ✅ / ✅ | ❌ | legacy；仓库已 archived |
| Apache Oozie | `ecat-workflow-oozie` | ✅（提交 job XML） | ✅ | ✅ / ✅ | ✅ | retired，已进 Attic |

> 统一契约在 `ecat-workflow`：`WorkflowClient` + `WorkflowHttp`（TLS / Basic/Bearer / 超时 / 熔断 / 并发上限）。各适配器的真实能力以 `capabilities()` 为准；不支持的操作用 `WorkflowError::Unsupported` 返回。Airflow 的 DAG 只能通过部署文件创建；Oozie 的 Kerberos 暂不支持。

### 数据层横向扩展（Unreleased）

![Ecat 数据层横向扩展架构](docs/data-layer-scaleout.svg)

`ecat-data-sharding`、`ecat-data-tiering`、`ecat-saga`、`ecat-data-2pc` 与 `ecat` 的
`worker` feature 在既有单机数据层之上增加横向扩展能力。它们**不改变**既有 trait、配置字段与
默认行为；默认 feature 关闭，按需引入。

| 能力 | 入口 | 关键 API / 说明 |
|---|---|---|
| 分库分表 | `ecat-data-sharding` | `ShardRouter::for_key` 绑定分片；`scatter` 跨分片归并；client 模式 `physical_table` 物理表映射与 SQL 改写；Snowflake 全局 ID；outbox/relay |
| 冷热分层 | `ecat-data-tiering` | `ArchiveJob` + `ColdSink`（ClickHouse/S3）；`TieredQuery` 跨边界查询；`ecat-tier` CLI |
| 分片迁移 | `migrate` feature | `ShardPlan::diff` → backfill → verify → cutover → rollback；XOR checksum 不一致不切流 |
| 分布式一致性 | `ecat-lock` / `ecat-saga` / `ecat-data-2pc` / `ecat-data-sharding` | fencing token、Saga 逆序补偿 + 租约心跳、opt-in XA 2PC（仅 MySQL/PostgreSQL）、跨分片 `begin_xa`（feature `2pc`） |
| 拓扑与连接 | `consul` / `etcd` / `redis` | Consul/etcd 远程拓扑 watch；`RedisPool` 共享 cache+lock 连接池；`CacheProtection` 缓存三大问题防护 |
| 请求幂等 | `ecat-middleware` | `IdempotencyLayer`：幂等键去重、完成响应重放、并发 409、取消释放；内存 / Redis 存储 |
| 生命周期 | `ecat` 的 `worker` feature | `AppBuilder::background_worker` 启动/停机接线 |

MySQL 目标版本为 8.4 LTS / 9.x；代理模式与客户端直连模式都保留。完整配置、代码示例、live gate
与已知限制见 [数据层横向扩展指南](docs/data-layer-scaleout.md)。

> **规划中（尚未实现）**：Flink 直写 Doris 与 Flink + Paimon + Doris 两种大数据读写模式，计划全部通过
> 默认关闭的 feature 提供；选择条件、接口契约与任务拆分见
> [设计稿](docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)与
> [实现计划](docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)。

### 数据库配置示例

每个数据后端提供 `XxxConfig` 结构体和 `from_config()` 方法，将连接信息从代码中解耦到配置文件：

```rust
use ecat_data_redis::{RedisCache, RedisConfig};
use ecat_data_sqlx::{SqlxClient, SqlxConfig};
use ecat_data_clickhouse::{ClickhouseClient, ClickhouseConfig};

// 从配置文件加载（JSON 或 YAML）
let config: serde_json::Value = serde_json::from_str(r#"{
    "redis":     {"url": "redis://localhost:6379"},
    "sql":       {"url": "postgres://user:pass@localhost/db"},
    "clickhouse":{"base_url": "http://localhost:8123", "database": "mydb"}
}"#)?;

// Redis
let redis_cfg: RedisConfig = serde_json::from_value(config["redis"].clone())?;
let cache = RedisCache::from_config(redis_cfg).await?;
cache.set("key", b"value", Duration::from_secs(60)).await?;

// RDBMS
let sql_cfg: SqlxConfig = serde_json::from_value(config["sql"].clone())?;
let db = SqlxClient::from_config(sql_cfg).await?;
let rows = db.query("SELECT * FROM users").await?;

// ClickHouse
let ch_cfg: ClickhouseConfig = serde_json::from_value(config["clickhouse"].clone())?;
let ch = ClickhouseClient::from_config(ch_cfg);
ch.execute("INSERT INTO events VALUES (1, 'start')").await?;
```

**配置字段参考**:

| 后端 | Config | 字段 | 示例值 |
|------|--------|------|--------|
| Redis | `RedisConfig` | `url`, `password`? | `redis://localhost:6379` |
| RDBMS | `SqlxConfig` | `url`, `username`?, `password`?, 池参数（`max_connections` / `query_timeout_secs` / `session_init` 等，详见[数据库配置教程](docs/database-config-tutorial.md)） | `postgres://localhost/db` |
| ClickHouse | `ClickhouseConfig` | `base_url`, `database`, `username`?, `password`? | `http://localhost:8123`, `default` |
| QuestDB | `QuestdbConfig` | `base_url`, `username`?, `password`? | `http://localhost:9000` |
| Elasticsearch | `ElasticsearchConfig` | `base_url`, `username`?, `password`? | `http://localhost:9200` |
| OpenSearch | `OpenSearchConfig` | `base_url`, `username`?, `password`? | `http://localhost:9200` |
| InfluxDB | `InfluxConfig` | `base_url`, `org`, `bucket`, `token` | — |
| Neo4j | `Neo4jConfig` | `base_url`, `username`, `password` | — |
| NebulaGraph | `NebulaGraphConfig` | `base_url`, `space`, `username`?, `password`? | — |
| ArangoDB | `ArangoConfig` | `base_url`, `db`, `username`, `password` | — |
| IoTDB | `IotdbConfig` | `base_url`, `username`, `password` | — |
| Memcached | `MemcachedConfig` | `username`?, `password`?（保留字段） | — |
| TDengine | `TdengineConfig` | `base_url`, `username`, `password`, `database`? | `http://localhost:6041` |
| MongoDB | `MongoConfig` | `url`, `database`, `tls`? | `mongodb://localhost:27017`, `app` |
| S3 | `S3Config` | `endpoint`, `region`, `access_key`, `secret_key`, `tls`? | `http://localhost:9000`, `us-east-1` |

> 除 `ecat-data-sqlx` 与 `ecat-data-memcached` 两处例外，各后端 Config 均支持可选的 `tls` 字段（`TlsClientConfig`），用于配置 TLS 客户端证书认证：前者**不支持**该字段，配了会启动报错（其 TLS 走 URL 参数）；后者的该字段**静默无效**，声明了但全 crate 无人读。详见 [数据库配置教程](docs/database-config-tutorial.md)。

## ORM（ecat-orm）

`ecat-orm` 是自研 ORM（实体派生宏 + 类型安全的查询构建器 + 迁移），底层复用 `ecat-data` 的
`SqlExecutor`，因此**客户端与事务通吃**：`User::insert(&db, &user)` 与 `User::insert(&tx, &user)`
是同一个 API —— 传 `&tx` 时语句直接跑在调用方的事务里，不另开也不代提交。同一套实体定义在
SQLite / PostgreSQL / MySQL / TiDB（`ecat-data-sqlx`）与 SQL Server（`ecat-data-mssql`）上通用，
SQL 由方言层生成。

```rust
use ecat_orm::migrate::drop_table_sql;
use ecat_orm::query::{Op, Order};
use ecat_orm::{Entity, Migrator, create_table};
use time::OffsetDateTime;

#[derive(Entity, Debug, Clone)]
#[entity(table = "users")]
pub struct User {
    #[entity(pk, auto_increment)]
    pub id: i64,
    pub name: String,
    #[entity(created_at)]
    pub created_at: Option<OffsetDateTime>,
    #[entity(soft_delete)]
    pub deleted_at: Option<OffsetDateTime>,
    #[entity(version)]
    pub version: i64,
    #[entity(has_many = "Post", foreign_key = "user_id")]
    pub posts: Vec<Post>,
}

// 迁移：建表 + 反向 SQL（方言到 run() 时才按连接解析）
Migrator::new(&db)
    .add("001_users", create_table::<User>().with_reverse(|d| drop_table_sql(User::META, d)))
    .run()
    .await?;

// CRUD：&db 与 &tx 通吃
let id = User::insert(&db, &user).await?;
let mut got = User::find_by_id(&db, id).await?.unwrap();
got.name = "alice-v2".into();
User::update(&db, &got).await?;       // 乐观锁：WHERE version = 旧值，冲突报 OptimisticLockConflict
User::delete_by_id(&db, id).await?;   // 软删除：UPDATE 置 deleted_at，行还在表里

// 查询 + 分页 + 预加载：每个关联一条 IN 查询，杜绝 N+1
let page = User::query()
    .filter("name", Op::Like, "ali%")?
    .order_by("id", Order::Desc)?
    .with(&[UserRelation::Posts])
    .paginate(&db, 1, 20)
    .await?;
```

| 能力 | 入口 |
|------|------|
| 实体定义 | `#[derive(Entity)]` + `#[entity(table / pk / column / auto_increment / created_at / updated_at / soft_delete / version / has_many / has_one / belongs_to)]` |
| CRUD | `insert` / `insert_many` / `save` / `update` / `update_many` / `upsert` / `find_by_id` / `find_all` / `delete_by_id` / `hard_delete_by_id` |
| 查询构建器 | `query().filter(..).order_by(..).limit(..).offset(..).join(..).fetch(..)`；软删除闸门可用 `with_trashed()` 关掉 |
| 分块写 | `insert_many` / `update_many` 按方言的单语句参数上限自动分块 |
| 分页 | `paginate`（COUNT + 取页）/ `paginate_without_count`（省掉 COUNT）；页码从 1 开始 |
| 关联预加载 | `with(&[UserRelation::Posts])` —— 取 3 个主体及其关联共 2 条 SELECT，不是 4 条 |
| 迁移 | `Migrator::{status, run, down}` + `create_table::<E>()` / `drop_table_sql()`；版本表自动维护 |

完整的属性文法、各方法的错误语义与方言差异见 [API 参考](docs/api.md) 的 ORM 段。

## 项目结构

```
e-cat/
├── ecat/                       # 核心：App 生命周期
├── ecat-transport/             # 传输抽象（Server trait）
├── ecat-transport-http/        # axum 实现
├── ecat-transport-grpc/        # tonic 实现
├── ecat-middleware/            # tower::Layer 中间件
├── ecat-protos/                # Protobuf 定义
├── ecat-errors/                # 错误码体系
├── ecat-metadata/              # 元数据传递
├── ecat-logging/               # tracing 集成
├── ecat-registry/              # 服务注册发现
├── ecat-config/                # 配置管理
├── ecat-metrics/               # Prometheus 集成
├── ecat-data/                  # 数据访问 trait
├── ecat-security/              # 攻击检测（security-rust）
├── ecat-cli/                   # CLI 工具
├── ecat-health/                # 健康检查（/health /ready）
├── ecat-auth/                  # 认证中间件（JWT / API Key）
├── ecat-client/                # 服务间 HTTP 客户端
├── ecat-circuit-breaker/       # 熔断器（Tower Layer）
├── ecat-registry-consul/       # Consul 服务注册
├── ecat-config-remote/         # Consul KV 远程配置
├── ecat-data-redis/            # Redis 缓存实现
├── ecat-mq/                    # 消息队列抽象
├── ecat-events/                # 事件总线（本地 + 远程）
├── ecat-openapi/               # OpenAPI spec 生成
├── ecat-bench/                 # 性能基准
├── ecat-tracing/               # 分布式追踪（trace_id 注入/提取）
├── ecat-registry-etcd/         # etcd 服务注册
├── ecat-mq-kafka/              # Kafka 消息队列适配
├── ecat-data-opensearch/       # OpenSearch 搜索后端
├── ecat-data-influxdb/         # InfluxDB 时序后端
├── ecat-graphql/               # GraphQL endpoint
├── ecat-data-elasticsearch/    # Elasticsearch 搜索后端
├── ecat-data-clickhouse/       # ClickHouse OLAP 后端
├── ecat-data-sqlx/             # RDBMS 后端（SQLite/PG/MySQL/TiDB/Doris/StarRocks）
├── ecat-data-mssql/            # SQL Server 后端（tiberius-ng）
├── ecat-orm/                   # ORM：实体宏、查询构建器、迁移
├── ecat-orm-derive/            # #[derive(Entity)] 派生宏
├── ecat-data-memcached/        # Memcached 缓存后端（内存实现）
├── ecat-data-neo4j/            # Neo4j 图后端
├── ecat-data-nebulagraph/      # NebulaGraph 图后端
├── ecat-data-arangodb/         # ArangoDB 图后端
├── ecat-data-iotdb/            # IoTDB 时序后端
├── ecat-data-questdb/          # QuestDB 时序后端
├── ecat-transport-ws/          # WebSocket transport
├── ecat-versioning/            # API 版本路由
├── ecat-tls/                   # TLS 证书配置与自动生成
├── ecat-deploy/                # Docker / K8s / Helm / CI/CD
├── ecat-lock/                  # 分布式锁抽象（Redis 实现）
├── ecat-scheduler/             # tokio 定时任务调度
├── ecat-data-tdengine/         # TDengine 时序后端
├── ecat-data-mongodb/          # MongoDB 文档后端
├── ecat-data-s3/               # S3 / MinIO 对象存储后端
├── ecat-data-hadoop/           # Hadoop WebHDFS 存储后端
├── ecat-data-hbase/            # HBase REST 宽列后端
├── ecat-data-cassandra/        # Cassandra CQL 原生后端
├── ecat-data-trino/            # Trino SQL over HTTP
├── ecat-data-druid/            # Druid SQL HTTP
├── ecat-data-kylin/            # Kylin query REST
├── ecat-data-spark/            # Spark SQL via Livy
├── ecat-data-flink/            # Flink SQL Gateway
├── ecat-data-iceberg/          # Iceberg REST Catalog（仅元数据）
├── ecat-data-delta-sharing/    # Delta Sharing 只读元数据
├── ecat-workflow/              # 工作流统一契约 + HTTP 外壳
├── ecat-workflow-airflow/      # Airflow 适配
├── ecat-workflow-dolphinscheduler/ # DolphinScheduler 适配
├── ecat-workflow-azkaban/      # Azkaban legacy 适配
├── ecat-workflow-oozie/        # Oozie retired 适配
├── ecat-data-sharding/         # 分库分表：catalog/router/scatter/outbox/迁移
├── ecat-data-tiering/          # 冷热分层：归档/冷层 sink/跨边界查询/CLI
├── ecat-saga/                  # Saga 引擎（逆序补偿 + 持久化续跑）
├── ecat-data-2pc/              # opt-in XA 2PC 协调器（MySQL/PostgreSQL）
├── ecat-mq-rabbitmq/           # RabbitMQ 消息后端
├── ecat-mq-mqtt/               # MQTT 消息后端
├── ecat-mq-nats/               # NATS 消息后端
├── site/                       # 静态站（index/docs/changelog/pet）
├── config/                     # 配置示例文件
├── docs/                       # 设计文档与生态规划
└── examples/                   # 示例项目
```

## 快速开始

### 前提条件

- Rust 1.88+（stable 工具链，edition 2024 要求）
- [protoc](https://github.com/protocolbuffers/protobuf)（Protocol Buffers 编译器）

### 安装 CLI

```bash
cargo install ecat-cli
```

### 创建服务

```bash
# 脚手架生成项目
ecat new helloworld
cd helloworld

# 添加 proto 定义
ecat proto add proto/service.proto

# 生成客户端和服务端代码（tonic-prost-build build.rs，自动补齐 Cargo.toml 依赖）
ecat proto client proto/service.proto
ecat proto server proto/service.proto -t internal/service

# 开发模式运行
ecat run

# 监听 src/ 变更自动重启
ecat run --watch

# 更新所有 ecat-* 依赖
ecat upgrade
```

访问 `http://localhost:8000/helloworld/ecat`。

### 代码示例

```rust
use ecat::App;
use ecat_transport_http::HttpServer;
use ecat_transport_grpc::GrpcServer;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let http_srv = HttpServer::new("0.0.0.0:8000");
    let grpc_srv = GrpcServer::new("0.0.0.0:9000");

    let app = App::builder()
        .name("my-service")
        .version("v1.0.0")
        .server(http_srv)
        .server(grpc_srv)
        .on_start(|| async {
            tracing::info!("service started");
            Ok(())
        })
        .on_stop(|| async {
            tracing::info!("service stopped");
            Ok(())
        })
        .build()?;

    app.run().await?; // 阻塞直到 SIGTERM/SIGINT
    Ok(())
}
```

### 聚合 crate（ecat）

`ecat` 提供 feature-gated 的 re-export 入口——只启用需要的组件：

```rust
use ecat::transport_http::HttpServer;   // feature "http"（默认）
use ecat::middleware::RecoveryLayer;     // feature "middleware"
use ecat::auth::JwtAuthLayer;            // feature "auth"
use ecat::data::redis::RedisCache;       // feature "redis"
```

默认 features = `http+grpc`；使用 `--no-default-features --features <组件>` 可精简依赖树。完整 feature 列表：`http` `grpc` `middleware` `auth` `client` `events` `metrics` `tracing` `circuit-breaker` `consul` `remote` `redis` `orm` `mssql`。

### 中间件

```rust
use tower::ServiceBuilder;
use ecat_middleware::{RecoveryLayer, TracingLayer, LoggingLayer, TimeoutLayer};
use ecat_circuit_breaker::CircuitBreakerLayer;
use ecat_security::SecurityLayer;
use ecat_auth::JwtAuthLayer;
use std::time::Duration;

// JWT 密钥需 ≥32 字节；可链式强制校验 iss/aud 声明（可选，默认不校验）：
// JwtAuthLayer::new(secret)?.required_issuer("my-issuer").required_audience("my-api")
let jwt = JwtAuthLayer::new("change-me-32-bytes-minimum-secret").expect("valid jwt secret");

let layer = ServiceBuilder::new()
    .layer(RecoveryLayer)
    .layer(TracingLayer)
    .layer(LoggingLayer)
    .layer(TimeoutLayer::new(Duration::from_secs(30)))
    .layer(CircuitBreakerLayer::new())
    .layer(jwt)
    .layer(SecurityLayer::new());
```

> 注：`ecat_middleware::TracingLayer` 不注入 trace_id；如需请求级 trace_id 注入，请使用 `ecat_tracing::TracingLayer::new()`。

```rust
// 指标：记录请求计数与时延到全局 registry（与 /metrics 端点共享）
use ecat_metrics::MetricsLayer;
let app = Router::new().route("/hello", get(hello)).layer(MetricsLayer::new());
// 指标名：ecat_http_requests_total / ecat_http_request_duration_seconds
// （标签 method/path/status）。路径含 ID 等高基数场景请用
// MetricsLayer::new().with_path_fn(...) 归一化，避免指标基数爆炸。

// 重试：指数退避；⚠️ 仅对幂等请求（GET/HEAD/PUT/DELETE）安全
use ecat_middleware::RetryLayer;
let retry = RetryLayer::new(3, Duration::from_secs(1), Duration::from_secs(30)); // 含首次共 3 次尝试
// 自定义重试规则：RetryLayer::new(3, ...).with_rule(MyRule)  // 按状态码/响应内容判定

// 校验：路由前校验 header/参数，失败短路返回 JSON 错误（默认 400，with_status 可改 422 等）
use ecat_middleware::{ValidateLayer, ValidateError};
let validate = ValidateLayer::from_fn(|req: &http::Request<axum::body::Body>| {
    if req.headers().contains_key("x-api-key") {
        Ok(())
    } else {
        Err(ValidateError::new("missing x-api-key").with_status(422))
    }
});

// CORS：ecat-middleware 需启用 "cors" feature
use ecat_middleware::{CorsLayer, AllowOrigin};
let cors = CorsLayer::new().allow_origin(AllowOrigin::any());

// 幂等：按 Idempotency-Key 去重并重放完成响应；重复请求 409；取消/panic 自动释放占位
use ecat_middleware::IdempotencyLayer;
let idempotency = IdempotencyLayer::new(); // 可用 with_store 接 RedisIdempotencyStore（feature "redis"）
```

### 错误处理

```rust
use ecat_errors::{Error, ErrorCode};

fn get_user(id: u64) -> Result<User, Error> {
    if id == 0 {
        return Err(Error::new(
            ErrorCode::InvalidArgument,
            "bad_request",
            "user id must be positive",
        ));
    }
    // ...
}
```

## 实现阶段

| 阶段 | 状态 | 内容 |
|------|------|------|
| Phase 1 | ✅ 完成 | 项目骨架、protos、errors、metadata、encoding、logging |
| Phase 2 | ✅ 完成 | Transport 层（HTTP + gRPC） |
| Phase 3 | ✅ 完成 | Middleware 体系（Recovery/Tracing/Logging/Timeout） |
| Phase 4 | ✅ 完成 | App 生命周期管理 |
| Phase 5 | ✅ 完成 | Registry、Config、Metrics |
| Phase 5.5 | ✅ 完成 | Data 访问层（traits + sqlx 后端） |
| Phase 6 | ✅ 完成 | CLI 工具链（new/proto/run/build） |
| Phase 7 | ✅ 完成 | README、示例（helloworld）、设计文档 |
| Phase 8 | ✅ 完成 | 攻击检测集成（security-rust, ecat-security） |
| Phase 9 | ✅ 完成 | 生态一期（health / client / circuit-breaker / auth / registry-consul） |
| Phase 10 | ✅ 完成 | 生态二期（redis / mq / events / config-remote） |
| Phase 11 | ✅ 完成 | 生态三期（testing / deploy / bench / openapi） |
| Phase 12 | ✅ 完成 | 通信与安全强化（gRPC 客户端 / OAuth2 / mTLS / 分布式追踪） |
| Phase 13 | ✅ 完成 | 数据后端补齐（etcd / Kafka / OpenSearch / InfluxDB） |
| Phase 14 | ✅ 完成 | 运维与体验（WebSocket / API 版本管理 / Helm / CI/CD） |
| Phase 15 | ✅ 完成 | 生态扩展 v2（真 Kafka / RabbitMQ / MQTT / NATS / MongoDB / S3 / TDengine / OTLP / 分布式锁 / 调度 / CLI watch+upgrade） |
| Phase 16 | ✅ 完成 | 维护强化 v2.4（M1 MetricsLayer / M2 RetryLayer / M3 ValidateLayer / M4 CORS / U1 聚合 crate ecat / U2 examples / OAuth2 token hash / CVE 跟踪） |
| Phase 17 | ✅ 已发布 | 数据层横向扩展（分库分表 / 冷热分层 / 迁移 / Saga / 2PC / fencing / Redis 共享池 / 远程拓扑 / worker 接线；live gates 待真机） |
| Phase 18 | 📋 规划中 | 大数据读写模式（Flink 直写 Doris / Flink + Paimon + Doris；计划以默认关闭的 feature 提供，尚未实现） |

## 已知限制

- **GraphQL 解析（ecat-graphql）**：支持字段参数与嵌套 selection（`query_field`/`mutation_field` 富 resolver 可访问 `args`/`variables`/`selection`）；仍不支持别名、fragment 与多顶层字段，请勿将其暴露为通用 GraphQL 端点。
- **OAuth2 内省缓存（ecat-auth）**：缓存 key 为 token 的 SHA-256 hash（不存 token 明文）；缓存值经白名单过滤（默认保留 sub/exp/iat/role + extra 的 iss/aud/scope/roles，`cache_claims_whitelist` 可配置；miss 时仍返回完整 claims，仅缓存值过滤）；TTL 过期条目在写入时主动清除（默认 TTL 300s）。
- **Kafka offset（ecat-mq-kafka）**：默认 `enable.auto.commit=false` 且无手动 commit——进程重启后从分区末尾（latest）重读，停机期间产生的消息会被跳过；需显式配置 `auto_commit=true` 才具备 at-least-once 语义（重启从最近提交点继续）。
- **`sqlite::memory:` 不支持跨连接事务场景（ecat-orm）**：池只有一条被事务占住的连接，事务内第二条语句会等到超时；需要多连接时用文件路径（`sqlite:<path>?mode=rwc`）。
- **`join` 的列清单不带表前缀（ecat-orm）**：被连表与主体有同名列时真库报 `ambiguous column name`。
- **批量 `update_many` 的乐观锁冲突无法定位到行（ecat-orm）**：只能靠「返回行数 < 传入行数」察觉，需要定位时用逐行 `update`。
- **`join` 的表名与 ON 条件不做白名单校验（ecat-orm）**：`join(table, on)` 收的是字符串，字符串里没有类型信息；与 `filter_raw` 同一信任边界。
- **分片迁移（ecat-data-sharding）**：只搬移标量列，BLOB/BYTEA 在回填/校验/切流前即 fail-closed（元数据不可读同样拒绝）；hash 变更是“回填 + `DualWrite`”，物理同一性只认同一客户端 `Arc`，同名但客户端不同默认报错，须显式 `assume_distinct()`（两边都写，要求 SQL 幂等/可重放）或 `assume_same()`（只写主拓扑）；镜像失败时主写已提交，必须通过 `mirror_client()` 重放同一语句，不能用 `DualWriteClient` 重试；主写与镜像写不在同一事务内，崩溃窗口仍需 `verify()` 对账；`rollback` 只恢复路由，不反向搬数据。
- **opt-in 2PC（ecat-data-2pc）**：仅 MySQL/PostgreSQL；协调器数据库是单点，生产需外部 HA；恢复先按 participant `xa_recover` 的 in-doubt 列表交叉核对（仅 `prepared`/`committing`，`xa_recover` 失败时回退日志重放），`rolling_back`/`started` 一律按日志重放；恢复只应在启动时、开始接受 2PC 工作之前调用（或确认本进程没有 active 2PC 事务），不要在服务进程中周期调用——否则会回滚本进程活跃的 `started` 分支（崩溃进程的分支由数据库在连接断开时回滚）；每个 participant 的 pool 必须固定到持有其分支的单台服务器，不要在 XA participant 前放负载均衡代理，除非它保证 XA RECOVER 与 prepared XID 的会话/服务器亲和性；否则交叉核对的空列表结论不可信。2PC 假设同一协调库同一时刻只有一个写入者；恢复不得与仍持有活跃分支的进程并发，多实例需外部 leader/owner 租约。
- **分表物理名改写（ecat-data-sharding）**：`physical_table` 由词法级改写器处理，只替换与逻辑表名逐字节相等的标识符（同名列/别名也会被改），不是完整 SQL 解析器；迁移执行器对物理表覆盖 fail closed；事务内 `execute_then_query` 第二条语句改写失败时第一条已执行，需调用方回滚。
- **缓存防护（ecat-data-redis）**：`CacheProtection` 跨进程锁降级/超时会回退直连回源（可能重复回源），Drop 时异步释放需 Tokio runtime，否则等锁 TTL（上限 60s）；`BloomFilter` 为单进程结构；负缓存键使用 NUL 前缀隔离，`null_ttl=0` 关闭负缓存。
- **HTTP 幂等（ecat-middleware）**：请求指纹仅为 `method + path?query`（不对 body 哈希）；只缓存不超过 `max_body_bytes` 的响应体；仅保存 UTF-8 响应头；Redis 存储 Lua 脚本未在真实 Redis 上演练。
- **事务超时（ecat-data / ecat-data-sqlx / ecat-data-mssql）**：事务内语句超时会立即丢弃底层事务并标记 poisoned，后续操作与 commit/rollback 均报错；`commit().await` 中途取消的服务端结果仍不可知。
- **Saga 租约（ecat-saga）**：`run`/`resume` 按 `lease_timeout/3` 心跳续租，`with_lease_timeout(0)` 禁用；补偿路径由同一守卫覆盖（无独立阻塞补偿测试）。
- **冷层 CLI（ecat-data-tiering）**：冷后端连接通过环境变量配置；ClickHouse Basic Auth 需同时设置 `ECAT_CLICKHOUSE_USERNAME` 与 `ECAT_CLICKHOUSE_PASSWORD`（空值视为未设置），只设置一个非空变量会报配置错误；readiness 的冷层探针与归档滞后状态查询各有独立的 `probe_timeout` 预算（最坏约 2×），不是共用。

## 设计目标

| # | 目标 | 说明 |
|---|------|------|
| 1 | **Kratos 对齐** | 保持 Kratos 的 API-first、可插拔、统一抽象理念 |
| 2 | **Rust 惯用** | 复用 tower::Service、trait 泛型、零成本抽象；不做「Go in Rust」 |
| 3 | **类型安全** | 编译期捕获错误，Protobuf 定义全强类型化 |
| 4 | **可插拔** | Registry、Config、Logging、Encoding 全部通过 trait 抽象 |
| 5 | **工具链完备** | CLI 支持项目脚手架、proto 代码生成、开发运行 |
| 6 | **性能优先** | 零成本抽象 + 异步运行时 |
| 7 | **可观测** | tracing + Prometheus 开箱即用 |
| 8 | **生态完备** | 客户端、熔断、认证、健康检查、注册中心后端 |

## 技术说明

### 为什么选择 tower::Service

[`tower::Service`](https://docs.rs/tower/latest/tower/trait.Service.html) 是 Rust 异步生态的 `http.Handler` 等价物。axum 和 tonic 都构建在 tower 之上，因此 e-cat 不需要自定义中间件 trait——直接提供 tower::Layer 实现即可达到与 Kratos 中间件相同的效果，且零适配器开销。

### 为什么用 Cargo Workspace

与 Kratos 的模块化设计一致。所有 `ecat-*` crate 以 workspace 锁步版本发布（当前 12.0.1），各自独立编译，用户按需引入。核心 crate 保持最小依赖，contrib crate 提供可选集成。

### 为什么用 prost（而非 protobuf-rs）

prost 是 Rust 社区最广泛使用的 protobuf 实现，编译期生成类型安全代码，与 tonic 深度集成。

## 设计文档

- [设计规范](docs/superpowers/specs/2026-07-29-ecat-framework-design.md)
- [实现计划](docs/superpowers/plans/2026-07-29-ecat-framework.md)
- [生态规划 v1](docs/ecosystem-plan.md)（已完成）
- [生态规划 v2](docs/ecosystem-plan-v2.md)（已完成）
- [生态规划 v3](docs/ecosystem-plan-v3.md)（最终评估）
- [数据层横向扩展指南](docs/data-layer-scaleout.md)
- [数据层横向扩展设计](docs/superpowers/specs/2026-10-24-data-layer-scaleout-design.md)
- [大数据读写设计（规划中）](docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)
- [大数据读写实现计划（规划中）](docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)
- [API 参考](docs/api.md)
- [审计报告 r5](docs/audit-report-2026-08-01-r5.md)（2026-08-01）
- [数据库配置教程](docs/database-config-tutorial.md)
- [依赖 CVE 跟踪](docs/dependency-cve-tracking.md)
- [TLS 证书认证教程](docs/tls-certificate-tutorial.md)
- [配置示例文件](config/databases.example.yaml) / [分片与分层示例](config/sharding-tiering.example.yaml)

## 支持

欢迎支持本项目！

| 微信支付 | 支付宝 |
|:---:|:---:|
| <img src="docs/weixinpay.png" width="130" height="130" alt="微信支付"> | <img src="docs/alipay.png" width="130" height="130" alt="支付宝"> |

## 许可证

Apache-2.0

<!-- pet-expressions:start -->
## 项目宠物表情形态 · E-Cat

<table align="center">
<tr><td align="center"><img src="docs/pet-expressions/smile.svg" width="88" alt="笑"><br><b>笑</b><br><code>:emoji-smile:</code></td><td align="center"><img src="docs/pet-expressions/joy.svg" width="88" alt="欢乐"><br><b>欢乐</b><br><code>:emoji-joy:</code></td><td align="center"><img src="docs/pet-expressions/cry.svg" width="88" alt="哭"><br><b>哭</b><br><code>:emoji-cry:</code></td><td align="center"><img src="docs/pet-expressions/depressed.svg" width="88" alt="沮丧"><br><b>沮丧</b><br><code>:emoji-depressed:</code></td><td align="center"><img src="docs/pet-expressions/terrified.svg" width="88" alt="惊恐"><br><b>惊恐</b><br><code>:emoji-terrified:</code></td><td align="center"><img src="docs/pet-expressions/angry.svg" width="88" alt="愤怒"><br><b>愤怒</b><br><code>:emoji-angry:</code></td></tr>
<tr><td align="center"><img src="docs/pet-expressions/coquettish.svg" width="88" alt="撒娇"><br><b>撒娇</b><br><code>:emoji-coquettish:</code></td><td align="center"><img src="docs/pet-expressions/cute.svg" width="88" alt="卖萌"><br><b>卖萌</b><br><code>:emoji-cute:</code></td><td align="center"><img src="docs/pet-expressions/pleasing.svg" width="88" alt="讨好"><br><b>讨好</b><br><code>:emoji-pleasing:</code></td><td align="center"><img src="docs/pet-expressions/knocking.svg" width="88" alt="敲打"><br><b>敲打</b><br><code>:emoji-knocking:</code></td><td align="center"><img src="docs/pet-expressions/facepalm.svg" width="88" alt="捂脸"><br><b>捂脸</b><br><code>:emoji-facepalm:</code></td><td align="center"><img src="docs/pet-expressions/tongue.svg" width="88" alt="吐舌头"><br><b>吐舌头</b><br><code>:emoji-tongue:</code></td></tr>
</table>

> 12 种彩色动态形态：笑 / 欢乐 / 哭 / 沮丧 / 惊恐 / 愤怒 / 撒娇 / 卖萌 / 讨好 / 敲打 / 捂脸 / 吐舌头。每个 SVG 自带表情、情绪特效与整体动效，并遵循 `prefers-reduced-motion`。

在代码中使用：`ecat pet list` 查看全部形态，`ecat pet show smile` 输出 SVG，`ecat pet export ./pet` 导出全部文件。
<!-- pet-expressions:end -->

<!-- assets-license:start -->
## 视觉资产授权 / Visual Assets License

本项目的项目宠物、图片、图标、表情（包括 `docs/pet-expressions/` 等目录下的
SVG / PNG）**不是开源资产**，版权归作者所有。未经书面许可不得复制、修改、再分发或
用于商业用途；商业使用需取得商业授权，联系 **erik@erik.xyz**。详见
[ASSETS-LICENSE.md](ASSETS-LICENSE.md)。

> 代码部分仍遵循仓库原有 `LICENSE`；第三方素材（如明确标注的 Go Gopher 等）仍遵循其原许可证。
<!-- assets-license:end -->

