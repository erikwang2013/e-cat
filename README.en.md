<!-- Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz -->
# Ecat

[简体中文](README.md) | English | [日本語](docs/i18n/ja/README.md) | [한국어](docs/i18n/ko/README.md) | [Русский](docs/i18n/ru/README.md) | [Deutsch](docs/i18n/de/README.md) | [Français](docs/i18n/fr/README.md) | [Español](docs/i18n/es/README.md) | [Português](docs/i18n/pt/README.md) | [हिन्दी](docs/i18n/hi/README.md) | [العربية](docs/i18n/ar/README.md) | [বাংলা](docs/i18n/bn/README.md) | [Bahasa Indonesia](docs/i18n/id/README.md)

**Ecat** is a Rust microservices framework (v12.0.0 · 74 crates) inspired by [go-kratos/kratos](https://github.com/go-kratos/kratos) v3.

It provides an API-first development experience, pluggable component architecture, unified HTTP/gRPC middleware abstraction, and a complete CLI toolchain. Developers familiar with Kratos can get started immediately, while also leveraging Rust's type safety, zero-cost abstractions, and exceptional performance.

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                         ecat-cli                             │
│        (new │ proto │ run --watch │ build │ upgrade)         │
├──────────────────────────────────────────────────────────────┤
│                     ecat (App Lifecycle)                     │
│      AppBuilder → App { name, servers, hooks, ... }         │
├────────────────────┬────────────────────┬────────────────────┤
│     transport      │    middleware      │     registry       │
│     ─────────      │    ──────────      │     ────────       │
│     HTTP (axum)    │    RecoveryLayer   │     memory         │
│     gRPC (tonic)   │    TracingLayer    │     consul         │
│     WebSocket      │    LoggingLayer    │     etcd           │
│     GraphQL        │    TimeoutLayer    │                    │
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
│                         data layer                            │
│     ────────────────────────────────────────────────          │
│     rdbms:   SQLite / PostgreSQL / MySQL / TiDB              │
│     sharding: ShardRouter / scatter / Snowflake / outbox     │
│     tiering:  TieredQuery / ClickHouse / S3                  │
│     distributed: Saga / opt-in 2PC / fencing lock            │
│     cache:   Redis (single / shared pool) / Memcached        │
│     olap:    ClickHouse                                      │
│     search:  OpenSearch / Elasticsearch                      │
│     graph:   Neo4j / NebulaGraph / ArangoDB                  │
│     tsdb:    InfluxDB / Apache IoTDB / QuestDB / TDengine   │
│     document: MongoDB                                        │
│     storage: S3 / MinIO                                      │
├──────────────────────────────────────────────────────────────┤
│                       ecat-protos                             │
│     (shared .proto definitions: errors, metadata, ...)       │
└──────────────────────────────────────────────────────────────┘
```

### Request Flow

```
Client Request
  │
  ├─ HTTP 0.0.0.0:8000 ──→ axum::Router ──┐
  │                                        │
  └─ gRPC 0.0.0.0:9000 ──→ tonic::Server ─┤
                                           │
                                   ┌───────┴───────┐
                                   │   Middleware   │
                                   │   ──────────   │
                                   │ 1. Recovery    │  catch panics
                                   │ 2. Tracing     │  inject trace_id
                                   │ 3. Logging     │  request logs
                                   │ 4. Auth        │  authn/authz
                                   │ 5. Security    │  attack detection
                                   │ 6. CircuitBrk  │  circuit breaking
                                   └───────┬───────┘
                                           │
                                   ┌───────┴───────┐
                                   │    Handler     │  business logic
                                   │ (tower::Service)│
                                   └───────┬───────┘
                                           │
                                   ┌───────┴───────┐
                                   │   Response     │  encode
                                   │ JSON/Protobuf  │
                                   └───────────────┘
```

## Features

- **API-first**: Protobuf-defined APIs, error codes, and metadata; prost + tonic-prost-build code generation
- **Dual protocol**: HTTP (axum) and gRPC (tonic) sharing one tower::Layer middleware chain
- **Pluggable**: Registry, Config, Logging, Encoding via trait abstractions, production-ready defaults
- **Middleware**: Built-in Recovery, Tracing, Logging, Timeout, RateLimit, Security, CircuitBreaker, MetricsLayer, RetryLayer, ValidateLayer, IdempotencyLayer, and CORS (cors feature) layers, composed with tower::ServiceBuilder
- **Lifecycle**: Builder pattern, concurrent servers, SIGTERM/SIGINT handling, start/stop hooks
- **Type-safe**: Protobuf-based error codes with compile-time HTTP status mapping
- **Observable**: tracing + OpenTelemetry (OTLP) + Prometheus + Health endpoints (/health, /ready)
- **Attack detection**: SecurityLayer detects SQL injection, XSS, SSRF patterns and blocks high-risk requests
- **Service comms**: HttpClient/GrpcClient with service discovery and load balancing; CircuitBreaker protection
- **Auth**: JWT / API Key authentication middleware, claims propagated to request context
- **Messaging**: MessageQueue trait + EventBus local/remote Pub/Sub
- **Multi-protocol**: HTTP, gRPC, WebSocket, GraphQL unified routing
- **Multi-source data**: RDBMS (SQLite/PG/MySQL/TiDB/SQL Server/Doris/StarRocks), cache (Redis/Memcached), search (OpenSearch/Elasticsearch), graph (Neo4j/NebulaGraph/ArangoDB), TSDB (InfluxDB/IoTDB/QuestDB/TDengine), document (MongoDB), wide-column (HBase/Cassandra), object storage (S3/MinIO/HDFS), OLAP/lakehouse (ClickHouse/Trino/Druid/Kylin/Spark/Flink/Hive/Iceberg/Delta Sharing/Hudi/Paimon)
- **Data-layer scale-out**: sharding (ShardRouter / scatter / Snowflake / outbox, client-mode physical table mapping), hot/cold tiering (ArchiveJob / TieredQuery / ClickHouse / S3), shard migration, Saga (lease heartbeat), opt-in XA 2PC (including the cross-shard `begin_xa` helper), fencing lock, Consul/etcd topology, and a shared Redis pool; feature-gated and default-off (see the [data-layer scale-out guide](docs/data-layer-scaleout.en.md))
- **Cache protection and request idempotency**: `CacheProtection` adds negative caching (penetration), singleflight + Redis rebuild mutex (breakdown), and TTL jitter (avalanche); `IdempotencyLayer` deduplicates by `Idempotency-Key`, returns 409 while in progress, replays completed responses, and releases claims on cancellation (memory / Redis stores)

### Kratos Concept Mapping

| Kratos (Go) | e-cat (Rust) | Notes |
|-------------|-------------|-------|
| `kratos.New()` | `App::builder()` | Builder pattern |
| `http.Handler` | `tower::Service` | Standard Rust ecosystem trait |
| `http.Server` | `axum::Router` | Mainstream HTTP framework |
| `grpc.Server` | `tonic::transport::Server` | Most mature gRPC impl |
| `proto generate` | `prost + tonic-prost-build` | Standard protobuf codegen |
| `registry.Discovery` | `Registry` trait | Pluggable discovery |
| `config.Source` | `ConfigSource` trait | Multi-source config loading |

## Tech Stack

| Component | Choice |
|-----------|--------|
| Runtime | **tokio** |
| HTTP | **axum** |
| gRPC | **tonic** |
| Protobuf | **prost + tonic-prost-build** |
| Middleware | **tower::Service / Layer** |
| Logging/Tracing | **tracing + trace_id propagation** |
| Metrics | **prometheus** |
| Serialization | **serde + prost** |
| Attack detection | **security-rust** |
| RDBMS | **sqlx** |
| Redis | **redis-rs** |
| Redis pool | **deadpool** |
| JWT | **jsonwebtoken** |
| HTTP Client | **reqwest** |
| CLI | **clap** |

## Performance

Local loopback full-chain benchmark (HTTP/gRPC + MySQL 9 + Redis 7, concurrency 8, 10k requests per round × 5 rounds): in the final combined run, HTTP read max is 5.9–9.2ms and gRPC read max is 6.0–8.4ms, with 0/100,000 read samples ≥10ms and 0 errors (marked noisy because the peak temperature reached 91°C). Writes are reported separately and are not covered by the 10ms SLO; results on a shared laptop are best-effort, not a production guarantee. See [Performance benchmark](docs/performance.en.md) for method, probe attribution, noisy-run ranges, and reproduction commands.

## Supported Data Platforms (34 entries)

| Category | Database | Crate | Status | Timeout/Breaker |
|----------|----------|-------|--------|------|
| RDBMS | SQLite | `ecat-data-sqlx` | ✅ Implemented | ✅ Timeout + Breaker |
| RDBMS | PostgreSQL | `ecat-data-sqlx` | ✅ Implemented | ✅ Timeout + Breaker |
| RDBMS | MySQL | `ecat-data-sqlx` | ✅ Implemented | ✅ Timeout + Breaker |
| RDBMS | TiDB | `ecat-data-sqlx` | ✅ Implemented | ✅ Timeout + Breaker |
| RDBMS | SQL Server | `ecat-data-mssql` | ✅ tiberius-ng | ✅ Timeout + Breaker |
| Cache | Redis | `ecat-data-redis` | ✅ Implemented | ✅ Timeout + Breaker |
| Cache | Memcached | `ecat-data-memcached` | ⚠️ In-memory only (not for production) | — |
| Search | OpenSearch | `ecat-data-opensearch` | ✅ Implemented | ✅ Timeout + Breaker |
| Search | Elasticsearch | `ecat-data-elasticsearch` | ✅ Implemented | ✅ Timeout + Breaker |
| OLAP | ClickHouse | `ecat-data-clickhouse` | ✅ Implemented | ✅ Timeout + Breaker |
| OLAP | Apache Doris | `ecat-data-sqlx` | ✅ MySQL protocol (`mysql_compat: "doris"`) | ✅ Timeout + Breaker |
| OLAP | StarRocks | `ecat-data-sqlx` | ✅ MySQL protocol (`mysql_compat: "starrocks"`) | ✅ Timeout + Breaker |
| OLAP | Trino | `ecat-data-trino` | ✅ SQL over HTTP | ✅ Timeout + Breaker |
| OLAP | Apache Druid | `ecat-data-druid` | ✅ SQL HTTP | ✅ Timeout + Breaker |
| OLAP | Apache Kylin | `ecat-data-kylin` | ✅ REST API | ✅ Timeout + Breaker |
| OLAP | Apache Spark | `ecat-data-spark` | ✅ Livy REST | ✅ Timeout + Breaker |
| OLAP | Apache Flink | `ecat-data-flink` | ✅ SQL Gateway | ✅ Timeout + Breaker |
| OLAP | Apache Hive | via Trino Hive connector | ✅ Queried through Trino | ✅ (via Trino) |
| Graph | Neo4j | `ecat-data-neo4j` | ✅ REST API | ✅ Timeout + Breaker |
| Graph | NebulaGraph | `ecat-data-nebulagraph` | ✅ REST API | ✅ Timeout + Breaker |
| Graph | ArangoDB | `ecat-data-arangodb` | ✅ REST API | ✅ Timeout + Breaker |
| TSDB | InfluxDB | `ecat-data-influxdb` | ✅ HTTP API | ✅ Timeout + Breaker |
| TSDB | Apache IoTDB | `ecat-data-iotdb` | ✅ REST API | ✅ Timeout + Breaker |
| TSDB | QuestDB | `ecat-data-questdb` | ✅ HTTP API | ✅ Timeout + Breaker |
| TSDB | TDengine | `ecat-data-tdengine` | ✅ REST API | ✅ Timeout + Breaker |
| Document | MongoDB | `ecat-data-mongodb` | ✅ Native driver | ✅ Timeout + Breaker |
| Wide-column | Apache HBase | `ecat-data-hbase` | ✅ REST (hbase-rest) | ✅ Timeout + Breaker |
| Wide-column | Apache Cassandra | `ecat-data-cassandra` | ✅ Native CQL (scylla) | ✅ Timeout + Breaker |
| Object storage | S3 / MinIO | `ecat-data-s3` | ✅ reqwest+rustls | ✅ Timeout + Breaker |
| Object storage | Hadoop HDFS | `ecat-data-hadoop` | ✅ WebHDFS | ✅ Timeout + Breaker |
| Lakehouse metadata | Apache Iceberg | `ecat-data-iceberg` | ✅ REST Catalog (metadata only) | ✅ Timeout + Breaker |
| Lakehouse sharing | Delta Lake | `ecat-data-delta-sharing` | ✅ Delta Sharing (read-only) | ✅ Timeout + Breaker |
| Lakehouse query | Apache Hudi | via Trino / Spark | ✅ Queried through an engine | With the engine |
| Lakehouse query | Apache Paimon | via Flink / Spark / StarRocks / Doris | ✅ Queried through an engine | With the engine |

> **Timeout/breaker**: timeout = the query timeout `query_timeout_secs` (default 30 s, `0` = disabled; configurable on **all** data backends except the memcached in-memory implementation; MongoDB's concurrency backpressure goes through the driver connection pool `max_pool_size`); breaker = **every client carries its own** `ecat_circuit_breaker::Breaker` (failure ratio 0.5 / window 30 s / half-open probes 3 / open 10 s, no `enabled` master switch); HTTP backends additionally have `max_concurrency` (default 32). `ecat_data::CircuitBreakerExecutor` can still wrap any `SqlExecutor` backend. Read/write splitting uses `ecat_data::RdbmsRouting`: writes go to the primary, reads round-robin across replicas and **skip replicas whose breaker is open**; when no replica is available it falls back to the primary by default, or returns `RdbmsError::NoAvailableReplica` with `fallback_to_primary(false)`.

> All backends share unified trait abstractions (`RdbmsClient` for transactions and `SqlExecutor` for execution/dialect / `Cache` / `SearchClient` / `GraphClient` / `TsdbClient` / `DocumentClient` / `StorageClient` / `WideColumnClient`) and provide `XxxConfig` structs (`#[derive(Deserialize)]`) for loading connection info from JSON/YAML config files. Iceberg / Delta Sharing are not part of these traits: they are standalone catalog/sharing metadata clients. Hive / Hudi / Paimon are queried through Trino / Flink / Spark and have no standalone client.

> **Lakehouse/engine access**: Hive is queried through the Trino Hive connector (requires a Hive Metastore or Glue); Hudi through the Trino Hudi connector (Hudi ≥ 0.12.3, HMS, Parquet, table synced to HMS) or Spark; Paimon through Flink / Spark / StarRocks / Doris (the Trino Paimon plugin is pinned to Trino 440); Delta Sharing can only read tables a provider shares, not arbitrary paths. The Iceberg / Delta Sharing clients handle metadata only; they do not decode Parquet, manifests, or snapshots.

> **Constructor naming convention**: message-queue crates (`ecat-mq-*`) use `connect` as the primary constructor (`KafkaMq::connect(brokers)`, `MqttMq::connect(url)`, …) and additionally offer `from_config`; data-backend crates (`ecat-data-*`) mostly use `new`, except `ecat-data-redis` / `ecat-data-sqlx` / `ecat-data-mssql` (which use `connect`), `ecat-data-mongodb` / `ecat-data-s3` (which only offer `from_config`), and `ecat-data-cassandra` (whose `connect` / `from_config` are async because scylla session creation is async). This is an existing convention, not enforced — unification would be breaking and is deferred; it may be revisited in the 3.0 window.

### Messaging Backends (4 MQ)

| Backend | Crate | `from_config` |
|---------|-------|---------------|
| Kafka | `ecat-mq-kafka` | `async` |
| RabbitMQ | `ecat-mq-rabbitmq` | `async` |
| MQTT | `ecat-mq-mqtt` | `async` |
| NATS | `ecat-mq-nats` | `async` |

Also: service registry (Consul / etcd), distributed lock (Redis), scheduler (tokio), OTLP tracing export, API versioning, OpenAPI spec generation.

### Workflow orchestration (4 engines)

| Engine | Crate | Create | Trigger | Status/Cancel | List | Notes |
|--------|-------|--------|---------|---------------|------|-------|
| Apache Airflow | `ecat-workflow-airflow` | ❌ (DAGs are deployed as files) | ✅ | ✅ / ✅ (marks failed) | ✅ (requires dag_id) | REST API v2 by default, v1 optional |
| Apache DolphinScheduler | `ecat-workflow-dolphinscheduler` | ✅ (workflow style includes release) | ✅ | ✅ / ✅ | ✅ | 3.3+ `workflow-*` by default, 3.2 `legacy` optional |
| Azkaban | `ecat-workflow-azkaban` | ✅ | ✅ | ✅ / ✅ | ❌ | legacy; repository archived |
| Apache Oozie | `ecat-workflow-oozie` | ✅ (submits job XML) | ✅ | ✅ / ✅ | ✅ | retired, moved to the Attic |

> The shared contract lives in `ecat-workflow`: `WorkflowClient` + `WorkflowHttp` (TLS / Basic/Bearer / timeout / breaker / concurrency cap). Each adapter reports its real capabilities through `capabilities()`; unsupported operations return `WorkflowError::Unsupported`. Airflow DAGs can only be created by deploying files; Oozie Kerberos is not supported yet.

### Data-layer scale-out (Unreleased)

![Ecat data-layer scale-out architecture](docs/data-layer-scaleout.svg)

`ecat-data-sharding`, `ecat-data-tiering`, `ecat-saga`, `ecat-data-2pc`, and the `worker`
feature of `ecat` add scale-out capabilities on top of the existing single-node data layer.
They **do not change** existing traits, config fields, or default behavior; features are
default-off and opt-in.

| Capability | Entry point | Key API / notes |
|---|---|---|
| Sharding | `ecat-data-sharding` | `ShardRouter::for_key` binds a shard; `scatter` merges across shards; client-mode `physical_table` mapping and SQL rewrite; Snowflake IDs; outbox/relay |
| Hot/cold tiering | `ecat-data-tiering` | `ArchiveJob` + `ColdSink` (ClickHouse/S3); `TieredQuery` crosses the boundary; `ecat-tier` CLI |
| Shard migration | `migrate` feature | `ShardPlan::diff` → backfill → verify → cutover → rollback; a checksum mismatch blocks cutover |
| Distributed consistency | `ecat-lock` / `ecat-saga` / `ecat-data-2pc` / `ecat-data-sharding` | fencing token, reverse-compensating Saga + lease heartbeat, opt-in XA 2PC (MySQL/PostgreSQL only), cross-shard `begin_xa` (feature `2pc`) |
| Topology and connections | `consul` / `etcd` / `redis` | Consul/etcd topology watch; `RedisPool` shares cache+lock connections; `CacheProtection` guards the three Redis cache failure modes |
| Request idempotency | `ecat-middleware` | `IdempotencyLayer`: key dedupe, completed response replay, concurrent 409, cancellation release; memory / Redis stores |
| Lifecycle | `ecat` `worker` feature | `AppBuilder::background_worker` startup/shutdown wiring |

The target MySQL line is 8.4 LTS / 9.x; both proxy and client-direct modes are supported.
See the [data-layer scale-out guide](docs/data-layer-scaleout.en.md) for configuration,
examples, live gates, and known limitations.

> **Planned (not implemented yet)**: two big-data read/write modes — Flink direct-to-Doris and
> Flink + Paimon + Doris — planned as default-off features. See the
> [design](docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md) and
> [implementation plan](docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md) for
> selection criteria, API contracts, and task breakdown.

### Database Configuration

Each backend provides a config struct and `from_config()` method:

```rust
use ecat_data_redis::{RedisCache, RedisConfig};
use ecat_data_sqlx::{SqlxClient, SqlxConfig};

// Load from config file (JSON or YAML)
let redis_cfg: RedisConfig = serde_json::from_str(r#"{"url":"redis://localhost"}"#)?;
let cache = RedisCache::from_config(redis_cfg).await?;

let sql_cfg: SqlxConfig = serde_json::from_str(r#"{"url":"postgres://localhost/db"}"#)?;
let db = SqlxClient::from_config(sql_cfg).await?;
let rows = db.query("SELECT * FROM users").await?;
```

| Backend | Config Struct | Fields |
|---------|--------------|--------|
| Redis | `RedisConfig` | `url`, `password`? |
| RDBMS | `SqlxConfig` | `url`, `username`?, `password`?, pool options (`max_connections` / `query_timeout_secs` / `session_init` etc., see [Database Config Tutorial](docs/database-config-tutorial.md)) |
| ClickHouse | `ClickhouseConfig` | `base_url`, `database`, `username`?, `password`? |
| QuestDB | `QuestdbConfig` | `base_url`, `username`?, `password`? |
| Elasticsearch | `ElasticsearchConfig` | `base_url`, `username`?, `password`? |
| OpenSearch | `OpenSearchConfig` | `base_url`, `username`?, `password`? |
| InfluxDB | `InfluxConfig` | `base_url`, `org`, `bucket`, `token` |
| Neo4j | `Neo4jConfig` | `base_url`, `username`, `password` |
| NebulaGraph | `NebulaGraphConfig` | `base_url`, `space`, `username`?, `password`? |
| ArangoDB | `ArangoConfig` | `base_url`, `db`, `username`, `password` |
| IoTDB | `IotdbConfig` | `base_url`, `username`, `password` |
| Memcached | `MemcachedConfig` | `username`?, `password`? (reserved) |
| TDengine | `TdengineConfig` | `base_url`, `username`, `password`, `database`? |
| MongoDB | `MongoConfig` | `url`, `database`, `tls`? |
| S3 | `S3Config` | `endpoint`, `region`, `access_key`, `secret_key`, `tls`? |

> Except for two cases, all backends support the optional `tls` field (`TlsClientConfig`) for client certificate auth: `ecat-data-sqlx` **does not support** it — setting it makes startup fail (its TLS goes through URL parameters); `ecat-data-memcached` accepts the field but **silently ignores** it (declared, never read). See [Database Config Tutorial](docs/database-config-tutorial.md) and [TLS Certificate Tutorial](docs/tls-certificate-tutorial.md).

## ORM (ecat-orm)

`ecat-orm` is the in-house ORM (entity derive macro + type-safe query builder + migrations) built on
`ecat-data`'s `SqlExecutor`, so the **same API works with a client and with a `Transaction`**:
`User::insert(&db, &user)` and `User::insert(&tx, &user)` are the same call — passing `&tx` runs the
statements inside the caller's transaction, opening nothing and committing nothing. One entity
definition works across SQLite / PostgreSQL / MySQL / TiDB (`ecat-data-sqlx`) and SQL Server
(`ecat-data-mssql`), with the SQL generated by the dialect layer.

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

// Migrations: create tables + reverse SQL (the dialect is resolved from the connection at run() time)
Migrator::new(&db)
    .add("001_users", create_table::<User>().with_reverse(|d| drop_table_sql(User::META, d)))
    .run()
    .await?;

// CRUD: works with &db and with &tx
let id = User::insert(&db, &user).await?;
let mut got = User::find_by_id(&db, id).await?.unwrap();
got.name = "alice-v2".into();
User::update(&db, &got).await?;       // optimistic lock: WHERE version = old value, conflicts return OptimisticLockConflict
User::delete_by_id(&db, id).await?;   // soft delete: UPDATE sets deleted_at, the row stays in the table

// Query + pagination + preloading: one IN query per relation, no N+1
let page = User::query()
    .filter("name", Op::Like, "ali%")?
    .order_by("id", Order::Desc)?
    .with(&[UserRelation::Posts])
    .paginate(&db, 1, 20)
    .await?;
```

| Capability | Entry point |
|------|------|
| Entity | `#[derive(Entity)]` + `#[entity(table / pk / column / auto_increment / created_at / updated_at / soft_delete / version / has_many / has_one / belongs_to)]` |
| CRUD | `insert` / `insert_many` / `save` / `update` / `update_many` / `upsert` / `find_by_id` / `find_all` / `delete_by_id` / `hard_delete_by_id` |
| Query builder | `query().filter(..).order_by(..).limit(..).offset(..).join(..).fetch(..)`; the soft-delete gate can be disabled with `with_trashed()` |
| Bulk chunking | `insert_many` / `update_many` chunk automatically by the dialect's per-statement parameter limit |
| Pagination | `paginate` (COUNT + page fetch) / `paginate_without_count` (skips the COUNT); pages are 1-based |
| Relation preloading | `with(&[UserRelation::Posts])` — 3 subjects plus their relations cost 2 SELECTs, not 4 |
| Migrations | `Migrator::{status, run, down}` + `create_table::<E>()` / `drop_table_sql()`; the version table is maintained automatically |

The full attribute grammar, the error semantics of each method and the dialect differences are in the
ORM section of the [API reference](docs/api.md).

## Project Structure

```
e-cat/
├── ecat/                       # Core: App lifecycle
├── ecat-transport/             # Transport abstraction (Server trait)
├── ecat-transport-http/        # axum implementation
├── ecat-transport-grpc/        # tonic implementation
├── ecat-transport-ws/          # WebSocket transport
├── ecat-middleware/            # tower::Layer middleware
├── ecat-protos/                # Protobuf definitions
├── ecat-errors/                # Error code system
├── ecat-metadata/              # Metadata propagation
├── ecat-logging/               # tracing integration
├── ecat-registry/              # Service registry & discovery
├── ecat-registry-consul/       # Consul registry
├── ecat-registry-etcd/         # etcd registry
├── ecat-config/                # Configuration management
├── ecat-config-remote/         # Consul KV remote config
├── ecat-metrics/               # Prometheus integration
├── ecat-data/                  # Data access traits
├── ecat-data-*/                # data platform clients (34 entries) plus sharding/tiering/2PC
├── ecat-workflow/              # Workflow contract + shared HTTP shell
├── ecat-workflow-airflow/      # Airflow adapter
├── ecat-workflow-dolphinscheduler/ # DolphinScheduler adapter
├── ecat-workflow-azkaban/      # Azkaban legacy adapter
├── ecat-workflow-oozie/        # Oozie retired adapter
├── ecat-data-sharding/         # sharding: catalog/router/scatter/outbox/migration
├── ecat-data-tiering/          # hot/cold tiering: archive/sinks/cross-boundary query/CLI
├── ecat-saga/                  # Saga engine (reverse compensation + persisted resume)
├── ecat-data-2pc/              # opt-in XA 2PC coordinator (MySQL/PostgreSQL)
├── ecat-orm/                   # ORM: entity macro, query builder, migrations
├── ecat-orm-derive/            # #[derive(Entity)] derive macro
├── ecat-security/              # Attack detection (security-rust)
├── ecat-cli/                   # CLI toolchain
├── ecat-health/                # Health checks (/health /ready)
├── ecat-auth/                  # Auth middleware (JWT / API Key / OAuth2)
├── ecat-client/                # HTTP/gRPC service client
├── ecat-circuit-breaker/       # Circuit breaker (Tower Layer)
├── ecat-mq/                    # Message queue abstraction
├── ecat-mq-kafka/              # Kafka adapter
├── ecat-mq-rabbitmq/           # RabbitMQ adapter
├── ecat-mq-mqtt/               # MQTT adapter
├── ecat-mq-nats/               # NATS adapter
├── ecat-events/                # Event bus (local + remote)
├── ecat-openapi/               # OpenAPI spec generation
├── ecat-bench/                 # Performance benchmarks
├── ecat-tracing/               # Distributed tracing (trace_id)
├── ecat-graphql/               # GraphQL endpoint (single-field)
├── ecat-versioning/            # API version routing
├── ecat-tls/                   # TLS config & cert generation
├── ecat-lock/                  # Distributed lock (Redis)
├── ecat-scheduler/             # tokio scheduled tasks
├── ecat-deploy/                # Docker / K8s / Helm / CI/CD
├── site/                       # Static site (index/docs/changelog/pet)
├── config/                     # Example config files
├── docs/                       # Design docs & ecosystem plans
└── examples/                   # Example projects
```

## Quick Start

### Prerequisites

- Rust 1.88+ (stable toolchain, required for edition 2024)
- [protoc](https://github.com/protocolbuffers/protobuf) (Protocol Buffers compiler)

### Install the CLI

```bash
cargo install ecat-cli
```

### Create a Service

```bash
# Scaffold a project
ecat new helloworld
cd helloworld

# Add a proto definition
ecat proto add proto/service.proto

# Generate client and server code
ecat proto client proto/service.proto
ecat proto server proto/service.proto -t internal/service

# Run in development mode
ecat run

# Watch src/ for changes and auto-restart
ecat run --watch

# Build for production
ecat build --release

# Update all ecat-* workspace dependencies
ecat upgrade
```

Visit `http://localhost:8000/helloworld/ecat`.

### Code Example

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

    app.run().await?; // blocks until SIGTERM/SIGINT
    Ok(())
}
```

> Note: use `0.0.0.0:port` (not `:port`) as the listen address so the service
> also binds correctly on hosts without IPv6.

### Aggregation crate (ecat)

`ecat` provides feature-gated re-export entry points — enable only the components you need:

```rust
use ecat::transport_http::HttpServer;   // feature "http" (default)
use ecat::middleware::RecoveryLayer;     // feature "middleware"
use ecat::auth::JwtAuthLayer;            // feature "auth"
use ecat::data::redis::RedisCache;       // feature "redis"
```

Default features = `http+grpc`; use `--no-default-features --features <component>` to slim the dependency tree. Full feature list: `http` `grpc` `middleware` `auth` `client` `events` `metrics` `tracing` `circuit-breaker` `consul` `remote` `redis` `orm` `mssql`.

### Middleware

```rust
use tower::ServiceBuilder;
use ecat_middleware::{RecoveryLayer, TracingLayer, LoggingLayer, TimeoutLayer};
use ecat_circuit_breaker::CircuitBreakerLayer;
use ecat_security::SecurityLayer;
use ecat_auth::JwtAuthLayer;
use std::time::Duration;

// JWT secret must be ≥32 bytes; optionally enforce iss/aud claims (not enforced by default):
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

> Note: `ecat_middleware::TracingLayer` does not inject `trace_id`; use `ecat_tracing::TracingLayer::new()` for request-level `trace_id` injection.

```rust
// Metrics: records request count and duration into the global registry
// (shared with the /metrics endpoint)
use ecat_metrics::MetricsLayer;
let app = Router::new().route("/hello", get(hello)).layer(MetricsLayer::new());
// Metric names: ecat_http_requests_total / ecat_http_request_duration_seconds
// (labels: method/path/status). For high-cardinality paths (with IDs), use
// MetricsLayer::new().with_path_fn(...) to normalize, avoiding cardinality explosion.

// Retry: exponential backoff; ⚠️ only safe for idempotent requests (GET/HEAD/PUT/DELETE)
use ecat_middleware::RetryLayer;
let retry = RetryLayer::new(3, Duration::from_secs(1), Duration::from_secs(30)); // 3 total attempts incl. first
// Custom retry rule: RetryLayer::new(3, ...).with_rule(MyRule)  // decide by status code / response content

// Validation: check headers/params before routing; short-circuits with a JSON error (400 by default, with_status can set 422 etc.)
use ecat_middleware::{ValidateLayer, ValidateError};
let validate = ValidateLayer::from_fn(|req: &http::Request<axum::body::Body>| {
    if req.headers().contains_key("x-api-key") {
        Ok(())
    } else {
        Err(ValidateError::new("missing x-api-key").with_status(422))
    }
});

// CORS: requires the "cors" feature on ecat-middleware
use ecat_middleware::{CorsLayer, AllowOrigin};
let cors = CorsLayer::new().allow_origin(AllowOrigin::any());

// Idempotency: dedupe by Idempotency-Key and replay completed responses; duplicates get 409;
// cancellation/panic releases the claim automatically
use ecat_middleware::IdempotencyLayer;
let idempotency = IdempotencyLayer::new(); // use with_store for RedisIdempotencyStore (feature "redis")
```

### Error Handling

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

## Implementation Progress

| Phase | Status | Content |
|-------|--------|---------|
| Phase 1 | ✅ Done | Project skeleton, protos, errors, metadata, encoding, logging |
| Phase 2 | ✅ Done | Transport layer (HTTP + gRPC) |
| Phase 3 | ✅ Done | Middleware (Recovery/Tracing/Logging/Timeout) |
| Phase 4 | ✅ Done | App lifecycle management |
| Phase 5 | ✅ Done | Registry, Config, Metrics |
| Phase 5.5 | ✅ Done | Data access layer (traits + sqlx backend) |
| Phase 6 | ✅ Done | CLI toolchain (new/proto/run/build) |
| Phase 7 | ✅ Done | README, examples (helloworld), design docs |
| Phase 8 | ✅ Done | Attack detection (security-rust, ecat-security) |
| Phase 9 | ✅ Done | Ecosystem I (health / client / circuit-breaker / auth / consul) |
| Phase 10 | ✅ Done | Ecosystem II (redis / mq / events / config-remote) |
| Phase 11 | ✅ Done | Ecosystem III (testing / deploy / bench / openapi) |
| Phase 12 | ✅ Done | Comms & security (gRPC client / OAuth2 / mTLS / tracing) |
| Phase 13 | ✅ Done | Data backends (etcd / Kafka / OpenSearch / InfluxDB / ES / ClickHouse / Memcached / Neo4j / NebulaGraph / ArangoDB / IoTDB / QuestDB) |
| Phase 14 | ✅ Done | Ops & UX (WebSocket / API versioning / GraphQL / Helm / CI/CD) |
| Phase 15 | ✅ Done | Ecosystem v2 (real Kafka / RabbitMQ / MQTT / NATS / MongoDB / S3 / TDengine / OTLP / distributed lock / scheduler / CLI watch+upgrade) |
| Phase 16 | ✅ Done | Maintenance v2.4 (M1 MetricsLayer / M2 RetryLayer / M3 ValidateLayer / M4 CORS / U1 aggregation crate ecat / U2 examples / OAuth2 token hash / CVE tracking) |
| Phase 17 | ✅ Released | Data-layer scale-out (sharding / hot-cold tiering / migration / Saga / 2PC / fencing / shared Redis pool / remote topology / worker wiring; live gates pending) |
| Phase 18 | 📋 Planned | Big-data read/write modes (Flink direct-to-Doris / Flink + Paimon + Doris; planned as default-off features, not implemented yet) |

## Known Limitations

- **GraphQL resolution (ecat-graphql)**: field arguments and nested selections are supported (`query_field`/`mutation_field` rich resolvers receive `args`/`variables`/`selection`); aliases, fragments and multiple top-level fields are still rejected — do not expose it as a general-purpose GraphQL endpoint.
- **OAuth2 introspection cache (ecat-auth)**: the cache key is a SHA-256 hash of the token (no plaintext token stored); cached values are whitelist-filtered (default keeps sub/exp/iat/role plus extra iss/aud/scope/roles, configurable via `cache_claims_whitelist`; misses still return full claims, only cached values are filtered); expired entries are actively purged on write (default TTL 300s).
- **Kafka offset handling (ecat-mq-kafka)**: `enable.auto.commit=false` by default with no manual commit — after a restart the consumer re-reads from the partition end (latest), skipping messages produced while down; explicitly set `auto_commit=true` for at-least-once semantics (resumes from the last committed point).
- **`sqlite::memory:` does not support cross-connection transaction scenarios (ecat-orm)**: the pool holds only one connection, occupied by the transaction, so a second statement inside it waits until timeout; use a file path (`sqlite:<path>?mode=rwc`) when you need multiple connections.
- **`join` column lists carry no table prefix (ecat-orm)**: when the joined table and the main table share a column name, real databases report `ambiguous column name`.
- **Batch `update_many` optimistic-lock conflicts cannot be traced to a row (ecat-orm)**: you can only detect them via "rows returned < rows passed"; use per-row `update` when you need to locate the row.
- **`join` table names and ON conditions are not whitelist-validated (ecat-orm)**: `join(table, on)` takes strings, and strings carry no type information; same trust boundary as `filter_raw`.
- **Shard migration (ecat-data-sharding)**: scalar columns only; BLOB/BYTEA is rejected before backfill/verify/cutover (unreadable metadata is also refused). Hash re-sharding is "backfill + `DualWrite`"; physical identity is only the same client `Arc`. Same-named shards with different clients fail by default; choose `assume_distinct()` (write both, requires idempotent/replay-safe SQL) or `assume_same()` (primary only) explicitly. On a mirror failure the primary is already committed: replay the same statement via `mirror_client()`, never by retrying through `DualWriteClient`; the primary/mirror crash window still needs `verify()` before cutover. `rollback` restores routing only and does not copy data back.
- **opt-in 2PC (ecat-data-2pc)**: MySQL/PostgreSQL only. The coordinator DB is a single point; production needs external HA. Recovery cross-checks each participant's `xa_recover` in-doubt list for `prepared`/`committing` only and falls back to log replay when `xa_recover` fails; `rolling_back` and `started` always replay from the log. Run recovery only at startup/before accepting 2PC work (or when this process owns no active 2PC transactions), never periodically in a serving process — it would roll back this process's live `started` branches (a crashed process's branches are rolled back by the database when the pinned connection drops). Each participant's pool must be pinned to the single server holding its branches; do not put a load-balanced proxy in front of an XA participant unless it guarantees session/server affinity for XA RECOVER and the prepared XID; otherwise an empty in-doubt list is not conclusive. 2PC also assumes a single writer per coordinator DB at a time; recovery must not run concurrently with a process that still owns active branches, and multi-instance deployments need an external leader/owner lease.
- **Physical-table rewrite (ecat-data-sharding)**: `physical_table` uses a lexical rewriter that only replaces identifiers byte-equal to the logical table name (same-named columns/aliases are rewritten too); it is not a full SQL parser; the migration executor fails closed on physical-table overrides; inside a transaction, a rewrite failure on the second statement of `execute_then_query` happens after the first executed, so callers must roll back.
- **Cache protection (ecat-data-redis)**: when the distributed lock cannot be acquired or errors, `CacheProtection` falls back to a direct load (duplicate loads possible); async release on drop needs a Tokio runtime, otherwise the lock TTL (capped at 60s) expires it; `BloomFilter` is single-process; negative entries use a reserved NUL-prefixed key namespace, disabled when `null_ttl=0`.
- **HTTP idempotency (ecat-middleware)**: the request fingerprint is `method + path?query` only (no body hash); only responses up to `max_body_bytes` are cached; only UTF-8 headers are stored; Redis store Lua scripts are not exercised against a live Redis.
- **Transaction timeout (ecat-data / ecat-data-sqlx / ecat-data-mssql)**: a statement timeout inside a transaction immediately drops the underlying transaction and marks it poisoned, so later operations and commit/rollback all error; cancelling `commit().await` mid-flight leaves the server-side outcome unknown.
- **Saga leases (ecat-saga)**: `run`/`resume` renew the lease every `lease_timeout/3`; `with_lease_timeout(0)` disables renewal; the same guard covers the compensation path (no dedicated blocking-compensation test).
- **Cold-tier CLI (ecat-data-tiering)**: cold backends are configured by environment variables; ClickHouse Basic Auth requires both `ECAT_CLICKHOUSE_USERNAME` and `ECAT_CLICKHOUSE_PASSWORD` (empty values count as unset), and setting only one non-empty variable is a config error. The cold probe and the archive-lag state query each get their own full `probe_timeout` budget (worst case ~2×, not shared).

## Design Goals

| # | Goal | Notes |
|---|------|-------|
| 1 | **Kratos alignment** | API-first, pluggable, unified abstractions |
| 2 | **Rust idiomatic** | tower::Service, trait generics, zero-cost abstractions; no "Go in Rust" |
| 3 | **Type safety** | Compile-time errors, fully typed Protobuf definitions |
| 4 | **Pluggable** | Registry, Config, Logging, Encoding via traits |
| 5 | **Complete toolchain** | CLI scaffolding, proto codegen, dev run, upgrade |
| 6 | **Performance first** | Zero-cost abstractions + async runtime |
| 7 | **Observable** | tracing + Prometheus out of the box |
| 8 | **Complete ecosystem** | Clients, circuit breaker, auth, health checks, registry backends |

## Technical Notes

### Why tower::Service

[`tower::Service`](https://docs.rs/tower/latest/tower/trait.Service.html) is the Rust async ecosystem equivalent of `http.Handler`. Both axum and tonic are built on tower, so e-cat needs no custom middleware trait — implement tower::Layer directly, with zero adapter overhead.

### Why a Cargo Workspace

Consistent with Kratos' modular design. All `ecat-*` crates release with lockstep workspace versioning (currently 12.0.0), compiling independently; users pull in only what they need. Core crates keep minimal dependencies; contrib crates provide optional integrations.

### Why prost (not protobuf-rs)

prost is the most widely used protobuf implementation in the Rust community, generating type-safe code at compile time with deep tonic integration.

## Documentation

- [Design Spec](docs/superpowers/specs/2026-07-29-ecat-framework-design.md)
- [Implementation Plan](docs/superpowers/plans/2026-07-29-ecat-framework.md)
- [Ecosystem Plan v1](docs/ecosystem-plan.md) (completed)
- [Ecosystem Plan v2](docs/ecosystem-plan-v2.md) (completed)
- [Ecosystem Plan v3](docs/ecosystem-plan-v3.md) (final evaluation)
- [Data-layer scale-out guide](docs/data-layer-scaleout.en.md)
- [Data-layer scale-out design](docs/superpowers/specs/2026-10-24-data-layer-scaleout-design.md)
- [Big-data read/write design (planned)](docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)
- [Big-data read/write implementation plan (planned)](docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)
- [API Reference](docs/api.md)
- [Audit Report r5](docs/audit-report-2026-08-01-r5.md) (2026-08-01)
- [Database Config Tutorial](docs/database-config-tutorial.md)
- [Dependency CVE Tracking](docs/dependency-cve-tracking.md)
- [TLS Certificate Tutorial](docs/tls-certificate-tutorial.md)
- [Config Example](config/databases.example.yaml) / [Sharding and tiering example](config/sharding-tiering.example.yaml)

## Support

Your support is welcome!

| WeChat Pay | Alipay |
|:---:|:---:|
| <img src="docs/weixinpay.png" width="130" height="130" alt="WeChat Pay"> | <img src="docs/alipay.png" width="130" height="130" alt="Alipay"> |

## License

Apache-2.0
