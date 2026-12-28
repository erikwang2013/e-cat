# Changelog

## [12.0.1] — 2026-12-28

### Docs

- 新增大数据读写模式规划：Flink 直写 Doris（模式 A）与 Flink + Paimon + Doris（模式 B）的
  启用条件、接口契约、安全边界、默认关闭 feature 规划（`jobs` / `doris` / `paimon`、
  `flink-doris` / `flink-paimon-doris`）及实现计划；尚未实现，代码与公开 API 无变化。
- README（中英）、`docs/api.md`、`docs/data-layer-scaleout.md` / `.en.md`、
  `docs/database-config-tutorial.md`（含英文镜像）与静态站点（首页、文档页、版本日志、时间线、
  英文 i18n、社交预览）同步标注规划中入口与模式适用条件。
- `docs/dependency-cve-tracking.md`（含 12 份 i18n）与性能文档同步到 12.0.1。

## [12.0.0] — 2026-12-28

### Breaking

- `SagaStateStore` 新增必需方法 `renew_claim(saga_id, owner)`（按 owner 刷新租约）；
  自定义状态存储实现需补上。`Saga::{run, resume}` 在持有期间自动心跳续租。
- `ShardEndpoint` 新增 `physical_table: Option<String>`（serde 默认，配置兼容）；
  直接以结构体字面量构造 `ShardEndpoint` 的下游需补字段。`proxy` 模式禁止该覆盖。
- 事务内语句超时立即丢弃底层事务并标记 poisoned（`ecat-data` / `ecat-data-sqlx` /
  `ecat-data-mssql`）：之后语句与 `commit`/`rollback` 均返回错误，`commit` 不再可能
  在 poisoned 事务上返回 `Ok`；poisoned 事务 Drop 不再计入 `TRANSACTIONS_LEAKED`。
- `ecat-data-redis` 的 `CacheProtection` 拒绝以 `NULL_KEY_PREFIX`（NUL 前缀）开头的用户 key。

### Added

- **Redis 缓存三大问题防护（ecat-data-redis）**：`CacheProtection`（`new` / `with_lock` /
  `get_or_load`）、`ProtectConfig`、`jitter_ttl`、`BloomFilter`。负缓存防空值穿透（独立
  前缀键与 `null_ttl`）；单进程 singleflight + 可选 `DistributedLock` 跨进程互斥重建
  防击穿；`jitter_ttl` 向下抖动防雪崩；支持任意 `Cache` 实现与 `RedisLock`。
- **HTTP 请求幂等（ecat-middleware）**：`IdempotencyLayer`（可配置头名、方法与 TTL、
  响应体上限、注入 store）、`IdempotencyStore`、`MemoryIdempotencyStore`、
  `RedisIdempotencyStore`（`redis` feature）。支持完成响应重放
  （`Idempotency-Replayed: true`）、执行中重复 409 + `Retry-After`、指纹不一致 409、
  取消/panic 释放占位、陈旧租约接管与 owner fencing。
- **分库分表物理表映射（ecat-data-sharding）**：`ShardEndpoint::physical_table` 与
  token 感知 SQL 表名改写器，覆盖 `KeyedClient` 六个方法、`transaction()` 语句、
  `scatter`（按分片改写）与 `DualWrite`；`proxy` 模式禁止覆盖；迁移执行器对物理表
  覆盖 fail closed。
- **跨分片 XA 事务辅助（ecat-data-sharding，feature `2pc`）**：
  `ShardRouter::begin_xa` 按 keys 命中的去重分片开启分支，`ShardXaTx::{id,
  execute_for_key, commit, rollback}` 在单条写语句上应用物理表改写；`ShardXaError`。
- **Saga 长步骤租约心跳（ecat-saga）**：`run`/`resume` 认领后按 `lease_timeout / 3`
  周期调用 `renew_claim`（只刷新 `updated_at`，不推进 `version`；租约为 0 禁用），
  RAII 守卫在结束/报错/panic/取消时中止心跳。
- **事务超时 fail-closed**：`Transaction` 状态机区分 Placeholder / Active / Poisoned；
  SQLx 与 MSSQL 事务在超时时丢弃底层连接/事务，由驱动或连接池回滚，杜绝不确定状态下
  继续执行或静默提交成功。

### Changed

- `DualWrite` 的物理同一性要求同一客户端 `Arc` 且物理表映射一致。
- `ecat-middleware` 新增直接依赖 `bytes`、`futures-core`、`serde`；`ecat-data-redis`
  `tokio` 启用 `sync`/`rt`；`ecat-saga` 启用 `rt`；`ecat-data-sharding` 新增可选依赖
  `ecat-data-2pc`（`2pc` feature）。
- `ecat-data-redis/src/ratelimit` 之外无行为变更；`ecat-middleware` Redis 限流测试改为
  连接本地不可用端口，避免离线环境 DNS 挂起。

### Fixed

- 请求中断后的单库事务回滚路径补充确定性测试（取消持事务的 future 会回滚未提交写入）；
  超时事务不再可能继续执行或静默 commit。
- Saga 长步骤/补偿执行期间不再因租约到期被并发 `resume` 抢占执行权。
- 请求重试/响应丢失场景下写接口可通过幂等键避免重复执行并重放原响应。

### Docs / Site

- 更新 `docs/data-layer-scaleout.md` / `.en.md`、`docs/api.md`、README（中英）、
  `docs/dependency-cve-tracking.md`（含 12 份 i18n）与性能文档到 12.0.0；
- 站点版本号、时间线、版本日志、功能卡片、社交预览同步到 12.0.0。

## [11.0.0] — 2026-12-28

### Breaking

- 移除 `ecat-encoding` crate（无 crate 依赖，`Codec` 对 Protobuf 恒返回错误）：
  workspace、`Cargo.lock` 与 14 份 README 目录树同步删除，crate 总数 75 → 74。
- 带状态的 HTTP 中间件（`ecat-middleware`、`ecat-auth`、`ecat-security`、
  `ecat-circuit-breaker`）的 Service 统一为 `Error = Infallible`、
  `Response = axum::response::Response`：内层错误转为 500 响应，可直接挂到
  axum 0.8 `Router::layer`。显式引用这些 Service 关联类型的下游需同步调整。
- `EventBus::subscribe` 改为返回 `Result<(), EventBusError>`。
- `Scheduler::every` 改为返回 `Result<(), SchedulerError>`；零间隔返回
  `SchedulerError::ZeroInterval`。
- `OutboxStore::{mark_done, mark_failed}` 增加 `attempts` / `claimed_at` 认领参数，
  返回 `bool`；`OutboxStatus` 新增 `Dead`。
- `SagaStateStore` trait 改为 `create` / `save_if_version` / `claim`（乐观锁 +
  owner 租约）；`SagaState` 新增 `version` / `owner` 字段。
- `RateLimitLayer<B>` / `RateLimitService<S, B>` 默认泛型改为 `axum::body::Body`。
- `ecat-data-tiering` 的 `TableTieringConfig::retention_days` 改为 `Option<u32>`；
  冷层只追加、无过期清理，显式配置 `retention_days` 会被拒绝。

### Added

- `App::deployment()` 访问已保存的 `DeploymentConfig`；
  `AppBuilder::shutdown_timeout` 配置整体停机超时（默认 30s）。
- `ecat-transport-ws`：`authorize` 鉴权入口、`tls` 监听、
  `max_message_size`（默认 1 MiB）。
- `ecat-transport-grpc`：`max_message_size`、`concurrency_limit`、
  `shutdown_timeout`。
- `ecat-client`：`TlsConfig`（CA + 可选客户端证书）、
  `GrpcClientBuilder::{tls, timeout}`。
- `ecat-registry`：`Registration::deregister` 显式等待注销完成。
- `ecat-circuit-breaker`：`Breaker::call_classified`，由调用方判定哪些错误计入失败。
- `ecat-security`：`with_scanner`、`blocked_attack_types` 可配置拦截类别。
- `ecat-data-sharding`：`OutboxStore::{append_with, with_max_attempts}`。
- `ecat-data-2pc` / `ecat-saga`：`with_lease_timeout` 配置租约超时。

### Fixed

- **核心与 HTTP**：App 任一 server 失败/panic/意外退出即返回错误；停机先停
  server、逐个执行 stop 钩子并记录错误，受 `shutdown_timeout` 约束。HTTP
  `ConnectInfo` 真实注入；`/metrics` 仅在 feature 启用时挂载，路径标签默认
  归一化数字/UUID 并设 1024 上限；WebSocket 增加鉴权/TLS/上限/停机关闭；
  gRPC 增加消息与并发上限和排空超时。
- **中间件与安全**：限流改用 `Duration` 窗口、先检查再调用内层、按 `ConnectInfo`
  或最右 XFF 取键、Redis 毫秒 `PEXPIRE`、内存存储容量上限；JWT 显式校验
  `iss`/`aud`（拒绝 `null`/数字、支持数组）、`require_claims` 支持 `exp`/`iat`；
  OAuth2 内省缓存在命中时检查 `exp` 并统一 claims；安全扫描默认低误报类别、
  归一化编码、header 名参与匹配、先查 header 再读体（默认 1 MiB）；健康检查
  `with_check` 不再 panic，单项 5 秒超时。
- **熔断**：按调用发起时的角色迁移状态（修复半开被陈旧在飞结果误判）；
  `sanitize_config` 修正 0 探测名额/0 窗口/NaN，保留 `failure_ratio > 1.0`
  的「永不触发」约定；`CircuitBreakerLayer` 共享同一 `Arc<Breaker>`；数据层
  只把 `Connection`/`Timeout` 计入失败，`Database` 错误透传。
- **SQLx 与 ORM**：Postgres 按目标类型绑定（时间/数值/NULL、`u64` 精度）、
  MySQL BLOB 不再 base64 损伤、按列下标解码（修复 JOIN 同名列取错值）；
  迁移拒绝重复版本并持锁/同事务执行；仅 OFFSET 时按方言补 `LIMIT`；
  批处理进事务并按 SQLite 变量上限拆分；`Eq/Ne Null` 转 `IS NULL`/`IS NOT NULL`；
  关联查询遵守目标软删除；事务提交失败不再误报泄漏。
- **注册/配置/客户端/可观测**：etcd 每实例 UUID key、精确删除与 keepalive
  撤销、HTTP 状态检查与端点故障转移；Consul 注册写入 `https`/`version` tags、
  超时与 Debug 脱敏；远程配置 404 视为空配置、watch 出错重置 index、前缀按
  `/` 边界、带 token 拒绝非 loopback 明文 http；Header 版本路由真实分发
  （重叠路由不再 panic）；tracing span 跨 await 正确归属、初始化幂等；
  客户端连接失败跨端点故障切换与冷却、`join_url` 拒绝 `//`/绝对 URL、
  gRPC 支持 TLS 与超时。
- **数据适配器**：MongoDB/NATS/MQTT 配置的 TLS 真正生效；RabbitMQ 手动 ack +
  prefetch + 独立 consumer tag；Kafka 手动提交 offset 防止预取消息被提前确认；
  Neo4j 将 HTTP 200 的 `errors` 数组作为错误返回；InfluxDB 请求
  `Accept: application/json` 并转义换行；S3 以 URL 解析 host 与路径前缀并脱敏
  endpoint 凭据；memcached 拒绝未知配置字段；MSSQL 错误脱敏；Trino/Flink/HBase
  `nextUri`/Location 同源校验；ClickHouse 检查 HTTP 状态；Hadoop 跟随 201 二次
  跳转并隐藏 delegation token；IoTDB 拒绝缺失时间戳/标签；Spark 保持列序；
  工作流拒绝非 loopback 明文 http、脱敏凭据、Azkaban cancel 改 POST、
  DolphinScheduler 可配时区。
- **分布式原语**：分片迁移清理复用源分片的越界残留并校验越界行、迁移流程
  统一持 fence、cutover 拒绝外部 catalog、阶段更新条件化；outbox `append_with`
  进入业务事务、认领 token fencing 与死信上限；Snowflake 首次取号等时钟推进；
  Redis 锁释放校验持有者；2PC 加协调者租约/心跳、unknown-xid 需 `xa_recover`
  确认、失败路径与 Drop 清理 pinned 连接；Saga 乐观锁/owner 认领、补偿失败可
  续跑、重复步骤名校验；EventBus 订阅加锁防竞态并监督重连；Scheduler 使用
  `Delay` 补拍策略、panic 隔离；冷热分层 DROP 前按内容校验和+回读冷层确认、
  CLI 强制 fenced lock 并续租、状态条件更新、sink 幂等、冷热查询边界修正。
- **部署与发布链路**：helloworld 增加 `/ready`；Docker 非 root + `--locked`；
  Helm readiness/securityContext/required Secret/HPA/PVC；发布脚本记录失败并
  退出非 0；GitHub/GitLab CI 增加 `--locked`、strict clippy 门禁。

### Build

- `Cargo.lock` 反映新的依赖边（`ecat-circuit-breaker` 引入 `axum`、
  `ecat-transport-grpc`/`ws` 引入 TLS 相关依赖等）；未新增外部依赖版本。
- 各修复均有回归测试；全 workspace `cargo check --offline --locked` 与
  `cargo fmt --all -- --check` 通过。

## [10.0.0] — 2026-11-07

### Breaking

- `tonic` 0.12 → 0.14：公开 API 中的 gRPC 类型（`Routes`、`Channel`、
  `Endpoint`、`ServerTlsConfig` 等）随之上移，下游需同步升级 `tonic`。
- MQ / RabbitMQ 的 TLS 改走 native-tls（Linux 下为 OpenSSL）；MQTT mTLS
  客户端私钥必须是 PKCS#8 PEM（原 rustls 实现支持 PKCS#1/SEC1）。
- `ecat proto client/server` 生成的 Cargo.toml 改为 `tonic` 0.14 +
  `tonic-prost` 0.14 + `prost` 0.14，build.rs 改用 `tonic-prost-build`。

### Changed

- `tonic` 0.12 → 0.14（`prost` 0.14 + `tonic-prost`/`tonic-prost-build`；TLS feature
  改为 `tls-ring` + `tls-native-roots`）。`ecat proto client/server` 同步改为生成
  `tonic-prost-build` 的 build.rs，并在 Cargo.toml 补 `tonic-prost`。
- `lapin` 2.5.5 → 4.12.3；`basic_publish`/`queue_declare`/`basic_consume` 的
  队列/交换机参数改用 `ShortString`（公开 API 不变）。
- `prometheus` 0.13 → 0.14（`protobuf` 2.28 → 3.7.2），`ecat-metrics` 去掉 6 处
  proto 结构体拼装的冗余 `.into()`。
- MQ / RabbitMQ 的 TLS 改走 native-tls（Linux 下为 OpenSSL）；MQTT mTLS 客户端
  私钥要求 PKCS#8 PEM，自定义 CA 仍替换系统根证书。
- 本仓库 4 处直接 PEM 解析改用 `rustls::pki_types::pem::PemObject`；
  `rustls-native-certs` 0.7 → 0.8。

### Removed

- 彻底移除不维护依赖：`rustls-pemfile`、`rustls-webpki 0.102.8`、`instant`
  已不在 `Cargo.lock`，对应 cargo-audit ignore 同步删除。
- 删除 39 个无引用的过期审计/测试报告（根目录 3 个 + 12 种 i18n 副本）。
- 修正 rsa 0.9.10 的暴露评估：仅经 `sqlx-mysql` 做公钥加密，不涉及私钥时序面。

### Build

- Docker builder 增加 `pkg-config libssl-dev protobuf-compiler`（native-tls /
  tonic-prost-build 构建需要）；CI 的 ubuntu-latest 自带 OpenSSL 开发包。
- `cargo machete` 为零误报：为 `tiberius-ng`（包名 ≠ lib 名）与生成代码所需的
  `prost` / `tonic-prost` 补 `[package.metadata.cargo-machete]` ignore。

## [9.0.0] — 2026-11-05

### Breaking

- 移除无调用方的公开 API（按仓库既有严格 semver 约定升 major）：
  `ecat_metadata::{SERVICE_NAME, CLIENT_IP}`、`StaticResolver::add_service`、
  `HttpClient::health`、`HttpClientBuilder::balancer`、
  `GrpcClientBuilder::balancer`、`ConsulTopologySource::with_token`、
  `EtcdTopologySource::with_auth`、`ShardPlan::is_empty`、
  `RedisRateLimitStore::from_connection`、`DetailedBenchReport::summary`、
  `RedisCache::from_connection`、`RedisLock::from_connection`、
  `MssqlClient::from_pool`、`GraphQLSchema::{query, mutation}`
  （`query_fn` 保留）、`WorkflowHttp::client`。
  这些接口在仓库内没有任何调用方；依赖它们的下游代码需要改用等价路径。

### Removed

- 30 条未使用的直接依赖声明（`ecat-transport` 6 条，以及日志、错误、配置、示例等
  18 个 crate），以及 workspace 表中的 `prost-types`、`ecat-protos`。
- 169 个无引用文档：历史审计报告及 12 种语言翻译、引用链已断的
  `docs/superpowers` 计划/规格；另移除 6 个 `.superpowers` 会话产物。
- `ecat-data-mssql` / `ecat-data-sqlx` 的 optional `ecat-tracing`、`prometheus`
  （feature 名保留，`metrics` / `tracing` 行为不变）。

### Fixed

- `libz-sys` 1.1.29 → 1.1.31（RUSTSEC-2026-0418，经 `rdkafka-sys` 传递引入）。
- `async-executor` 1.14.0（yanked）→ 1.14.1（经 `lapin` 传递引入）。
- `cargo audit` 清零：0 漏洞、0 警告（沿用既有已评估 ignore）。
- `ASSETS-LICENSE.md` 补充站点字体许可例外（Space Grotesk / JetBrains Mono，
  SIL Open Font License 1.1）。

### Docs / Site

- README、12 份 i18n 镜像、站点与社交预览同步到 9.0.0；移除对已删接口的过时引用。
- `cargo machete` 仅剩两个已知误报：`tiberius-ng`（包名 ≠ lib 名）与
  `fullchain-bench` 的 `prost`（build.rs 生成代码使用）。

## [8.0.0] — 2026-10-29

### Breaking

- `SqlxConfig` 新增公开字段 `mysql_compat`（`"mysql"` / `"doris"` / `"starrocks"`）。
  直接写 `SqlxConfig { ... }` 结构体字面量的下游代码需要补该字段；配置文件反序列化
  路径不受影响。按仓库既有的严格 semver 约定（新增 `RdbmsError` 变体也曾升 major），
  本次发布为 8.0.0。

### Added

- **数据平台扩展（新增 15 项，支持表共 34 项）**：
  - SQL/OLAP over HTTP：`ecat-data-trino`、`ecat-data-druid`、`ecat-data-kylin`、
    `ecat-data-spark`（Livy）、`ecat-data-flink`（SQL Gateway）。
  - MySQL 协议：Apache Doris / StarRocks 复用 `ecat-data-sqlx`；新增
    `SqlxConfig.mysql_compat`（`"mysql"` / `"doris"` / `"starrocks"`）与
    `SqlxClient::connect_with_mysql_compat()`，关闭 sqlx 建连时默认的
    `SET sql_mode=(SELECT CONCAT(...))` 子查询（StarRocks 不支持）。
  - 宽列：`ecat-data-hbase`（hbase-rest）、`ecat-data-cassandra`（scylla CQL）；
    `ecat-data` 新增 `WideColumnClient` trait。
  - 存储/湖仓：`ecat-data-hadoop`（WebHDFS）、`ecat-data-iceberg`
    （REST Catalog，仅元数据）、`ecat-data-delta-sharing`（Delta Sharing 只读；
    兼容旧 JSON 信封与 NDJSON 流，保留 `refreshToken`）。
  - Hive / Hudi / Paimon 不新增独立 client：Hive 走 Trino Hive connector，
    Hudi 走 Trino/Spark，Paimon 走 Flink/Spark/StarRocks/Doris；边界与前提见 README。
- **工作流编排**：新增 `ecat-workflow` 统一 `WorkflowClient` 契约与共享
  `WorkflowHttp` 出站外壳（TLS、Basic/Bearer、超时、熔断、并发上限），以及
  `ecat-workflow-airflow`、`ecat-workflow-dolphinscheduler`、
  `ecat-workflow-azkaban`、`ecat-workflow-oozie` 四个适配器。各适配器通过
  `capabilities()` 如实声明创建/触发/取消/列表能力；Airflow 默认 REST v2
  （`api_version` 可配 v1），DolphinScheduler 默认 3.3+ `workflow-*`
  （`api_style` 可配 3.2 `legacy`）。Airflow 的 DAG 仍需文件部署，Azkaban 仓库
  已 archived，Oozie 已 retired（Attic）。
- **`ecat-tls`**：新增 `build_reqwest_client_builder()`，供调用方在 build 前追加
  redirect policy 等策略（WebHDFS 两跳 PUT 使用）。

### Changed / Notes

- `SqlxConfig` 新增公开字段 `mysql_compat`：直接写结构体字面量的下游代码需要补
  该字段；配置文件反序列化路径不受影响。
- 新数据客户端沿用既有出站韧性约定（`query_timeout_secs`、逐 client 熔断器、
  `max_concurrency`；`metrics` 为 opt-in）。工作流适配器 v1 不接 metrics。
- 已知限制：Cassandra 无真实集群测试；HBase/Hadoop 的 Kerberos、Oozie 的 Kerberos
  明确不支持；Spark Livy 同一 client 的语句串行执行；HDFS `list` 当前递归整个
  bucket 后按 prefix 过滤；Delta Sharing 客户端不解析 Parquet。

## [7.3.0] — 2026-10-26

### Added

- **全链路性能基准** —— 新增 `examples/fullchain-bench`（`serve` / `load` / `probe`）与
  `scripts/perf/fullchain.sh`：HTTP/gRPC × 读/写/静态，MySQL 9 + Redis 7；8 并发、
  每轮 1 万计时请求、2 千预热、5 轮；输出 p50/p99/p99.9/max、`>=10ms` 计数、错误数
  与吞吐，并通过 `x-server-us` / `server_us` 记录服务端处理时间。脚本负责容器、CPU
  绑定、环境快照（loadavg/PSI/温度）与 JSONL/摘要产物。
- **细粒度延迟报告** —— `ecat-bench` 新增 `DetailedBenchReport` /
  `run_bench_detailed`，在 p50/p95/p99 之外记录 p99.9、max、错误数和超阈值请求数；
  错误请求计入延迟样本并单独计数。
- **性能文档** —— 新增 `docs/performance.md` / `docs/performance.en.md`，记录环境、
  方法、最终合并运行结果、探针归因、中间件与写路径口径、噪声样例和复现命令。

### Fixed

- **HTTP 服务端 TCP_NODELAY** —— `ecat-transport-http` 在明文 listener
  （`ListenerExt::tap_io`）与 TLS accept loop 上对每个连接设置 `TCP_NODELAY`；
  `axum::serve` 不会自动设置，小请求/响应在 Nagle + 延迟 ACK 下会产生毫秒级尾部。
- **gRPC 服务端 TCP_NODELAY** —— `ecat-transport-grpc` 改为
  `tonic::transport::Server::builder().tcp_nodelay(true)`；tonic 服务端默认关闭，
  客户端 Endpoint 默认开启。

### Changed / Notes

- 基准客户端按 worker 使用独立 HTTP 连接池与独立 gRPC Channel，避免共享连接池锁与
  单条 HTTP/2 连接多路复用的干扰；静态/读写请求均轮换 client，`serverMax` 只统计
  预热之后的请求并在每轮清零。
- 脚本 gate 校验预期 series、轮数、每轮请求数与错误数，缺数据、错误或读轮超阈值均
  失败；容器按进程 PID 命名、只清理本进程创建的容器，端口绑定 `127.0.0.1` 并在
  3307/6379/8000/50051 被占用时拒绝启动。
- 最终合并运行实测（本机 loopback，10k/轮 × 5，HTTP+gRPC 同进程）：HTTP 读 max
  5917–9193µs、gRPC 读 max 6026–8422µs，读样本合计 0/100,000 ≥10ms 且 0 错误
  （因最高温度 91°C 标记 `noisy=true`，gate 仍通过）；写路径（`UPDATE` + Redis
  `SET`，含 InnoDB 落盘）p99 12–26ms、max 23–49ms，单独报告，不在 10ms SLO 内。
- opt-in HTTP 中间件（Metrics + Tracing + Logging，同步 fmt stdout 每请求日志）最终
  运行 14/15,000 ≥10ms、gate FAILED，不满足 p100 10ms 目标；需改用非阻塞/采样日志
  或不安装 `LoggingLayer`。gRPC 侧没有对应中间件集成，未评估。
- 结果取自共享 4C/8T 笔记本（并发构建时 loadavg 曾达约 18、PSI IO 达约 77%、温度
  97–98°C）；并发/高温轮次存在 >10ms 尾部，`max`/p100 不可保证。文档中的数字是
  best-effort 观测，不是生产环境承诺。

## [7.2.1] — 2026-10-25

> 7.2.0 的修复与安全版本：CI 全绿、RustSec 清零、迁移 fail-closed、P3 限制收敛。
> 无破坏性变更。

### Security

- 升级 `async-nats` 0.38 → 0.47、`tokio` 1.53.3、`ctutils` 0.4.4、
  `rustls-webpki` 0.103.16、`webpki-roots` 1.0.10，`cargo audit --deny warnings`
  通过（RUSTSEC-2026-0385 / 0382 / 0381 / 0386）。
- 剩余 `rustls-webpki` 0.102.8 仅经 `rumqttc` 0.25.1 传递引入；rumqttc 只把它用于
  一个从未构造的 `Error` 变体，实际证书校验走 rustls 0.23 + webpki 0.103.16，
  已在 `.cargo/audit.toml` 记录零暴露评估。
- MSRV 从 1.85 升至 1.88（`async-nats` 0.47 要求），README 与站点同步。

### Fixed

- **CI（MySQL 8.4 / 9）** —— `ecat-data-sqlx` 启用 `tls-rustls-ring`，修复
  `ssl-mode=REQUIRED` 在连接前报「built without TLS support」；live 测试与版本门
  改为先捕获 cargo 退出码再打印输出，失败时不再吞掉真实错误。
- **分片迁移** —— 回填/校验/切流前检查源表结构，发现 BLOB/BYTEA 等二进制列即
  `ShardError::Config` fail-closed，避免 base64 文本写坏目标表；MySQL/PostgreSQL
  用 `information_schema`，SQLite 用 `pragma_table_info`，元数据不可读同样拒绝。
- **双写** —— 新增 `DualWrite` / `DualWriteClient`：切流前旧为主、新为镜像，切流后
  新为主、旧为镜像；读只走主拓扑，镜像失败显式报错。物理同一性只认底层客户端
  的同一 `Arc`；同名但客户端不同默认报错，须显式 `assume_distinct()`（两边都写，
  要求 SQL 幂等/可重放）或 `assume_same()`（只写主拓扑）。镜像失败后通过
  `mirror_client()` 重放同一语句，不要重试 `DualWriteClient`；主/镜像崩溃窗口
  仍需 `verify()` 对账。
- **2PC 恢复** —— 仅 `prepared` / `committing` 行按 participant 的 `xa_recover`
  in-doubt 列表交叉核对；`rolling_back` / `started` 一律按日志重放（可能含未
  PREPARE 的活跃分支）。恢复只应在启动时、开始接受 2PC 工作之前调用；每个
  participant 的 pool 必须固定到持有其分支的单台服务器，`xa_recover` 的空列表
  才可作为“已解决”的证据。2PC 还假设同一协调库同一时刻只有一个写入者；恢复不得
  与仍持有活跃分支的进程并发，多实例需外部 leader/owner 租约。
- **冷热分层** —— 归档滞后状态查询受 `probe_timeout` 约束，协调库挂起不再拖住
  `/ready`；`ecat-tier` 支持 `ECAT_CLICKHOUSE_USERNAME` / `ECAT_CLICKHOUSE_PASSWORD`
  Basic Auth，只设置其中一个直接报配置错误。
- **后台 worker** —— 新增 `AppBuilder::background_worker_with_handle`，返回可克隆的
  `WorkerHandle`；`wait()` 串行化并发等待，只有 worker 真正退出后才返回。

### Changed / Notes

- 新增公开 API 均为增量：`DualWrite` / `DualWriteClient`、
  `background_worker_with_handle`、`WorkerHandle: Clone`；既有签名与默认行为不变。
- 验证：`cargo check/test --workspace`、`--no-default-features`、`cargo clippy
  -- -D warnings`、`cargo fmt --check`、`cargo audit --no-fetch --deny warnings`
  全绿；MySQL 8.4/9 真实 TLS、XA、ClickHouse 等 live gate 仍需按环境复核。

## [7.2.0] — 2026-10-25

> 数据层横向扩展版本。补齐 60 个 crate；既有单机 API 与默认行为不变。

### Added

- **`ecat-data-sharding`** —— 分库分表：`ShardCatalog` / `ShardRouter` / `KeyedClient`
  按请求绑定分片；`scatter` 跨分片归并；Snowflake 全局 ID；outbox 存储与 relay；
  ShardingSphere-Proxy 配置校验；池预算校验；`health` 探针；Consul/etcd 远程拓扑
  `TopologySource` + 热更新；`migrate` 执行器（`ShardPlan::diff` → backfill → verify →
  cutover → rollback），XOR checksum 不一致不切流。
- **`ecat-data-tiering`** —— 冷热分层：MySQL 分区归档状态机、ClickHouse/S3 `ColdSink`、
  `TieredQuery` 跨边界归并分页、ClickHouse `ColdQuery` 适配器、`ecat-tier run/verify` CLI、
  归档滞后 readiness 检查与分片备份/恢复演练脚本。
- **`ecat-saga`** —— 轻量 Saga 引擎：顺序执行、逆序补偿、`saga_instances` /
  `saga_steps` 持久化与 `resume`；补偿失败上报 `CompensationFailed`，不无限重试。
- **`ecat-data-2pc`** —— opt-in XA 2PC（仅 MySQL/PostgreSQL）：协调日志、固定物理连接、
  PREPARE 失败全回滚、协调器崩溃恢复与幂等提交；不接入 `KeyedClient` / `scatter`。
- **`ecat-lock`** —— `renew` 与 `FencedLock` / `FenceGuard`；Redis 锁实现单调 fencing token。
- **`ecat-data-redis`** —— `RedisPool` / `RedisPoolConfig`：cache 与 lock 共享 deadpool
  连接池；旧 `connect` / `from_config` / `from_connection` 仍走单连接。
- **`ecat` `worker` feature** —— `AppBuilder::background_worker`：启动时 spawn，停机时
  shutdown + 等待；不新增调度器。
- **MySQL 8.4 / 9 支持** —— 复制状态版本分支（`SHOW REPLICA STATUS` / `SHOW BINARY LOG
  STATUS`）、`caching_sha2_password`、CI 8.4/9 认证矩阵；不引入 `mysql_native_password`。
- **部署与文档** —— Helm/compose 双拓扑、parity、分片校验脚本；数据层扩展指南、API
  参考、README 12 份 i18n 镜像、静态站与 Social Preview 更新。

### Changed / Notes

- 兼容性：既有 trait、配置字段、方言与默认单机行为不变；所有新能力通过新 crate 或
  feature 接入且默认关闭。
- 依赖：新增 `deadpool`（Redis 池）、`uuid`（2PC xid）等；workspace 版本统一为 7.2.0。
- 验证：`cargo test --workspace`、`cargo clippy --workspace -- -D warnings`、
  `cargo check --workspace --no-default-features`、`cargo fmt --check` 全绿；
  MySQL 8.4/9、PostgreSQL 2PC、Redis、ClickHouse/S3、Consul/etcd、Helm 与备份演练
  仍需 live gate。

## [7.1.1] — 2026-10-19

### Security

- 升级 `rustls` 0.23.45 → 0.23.46，修复 RUSTSEC-2026-0346 / 0347 / 0348 / 0349
  （`cargo audit --deny warnings` 在 2026-10-14 新通告后失败）。
- 升级 `quinn-proto` 0.11.16 → 0.11.18，修复 RUSTSEC-2026-0338 / 0339 / 0340 /
  0341 / 0342（含两条 high）。纯依赖升级，无 API 变更。

## [7.1.0] — 2026-10-18

### Added

- **`ecat-cli`：`ecat pet` 子命令** —— `list` / `show` / `export` 浏览并导出项目宠物的
  13 个纯矢量形态（主形象 + 12 表情）。`PetForm` 枚举携带 slug、中英文名、README 短代码
  与内嵌 SVG；`show` 接受 slug、短代码、中文名或英文名（如 `smile` / `:emoji-smile:` / `笑`）。
  资源随 `ecat-cli` 打包，`ASSETS-LICENSE.md` 一并分发（SVG 不是 Apache-2.0）。
- **项目宠物纯矢量化** —— 主形象与 12 个表情全部改为纯矢量 SVG，不再内嵌位图；
  新增 `scripts/generate_pet_assets.py` 作为单一生成源，同步 `docs/`、12 份 i18n 与
  `ecat-cli/assets/pet/`，并以测试防止 CLI 内嵌资源与 `docs/` 漂移。
- **Social Preview 更新** —— 使用新矢量形象重新生成 1280×640 卡片；crate 数与数据后端数
  改为从 workspace members 推导，不再硬编码。

### Changed

- **发布脚本** —— `scripts/release.sh` 支持 `patch` / `minor` / `major` / 显式 `X.Y.Z`，
  并在发布时同步全部 Cargo.toml（含 workspace 依赖与成员）、14 份 README、配置示例中的
  版本串；新增 `main` 分支、干净工作树、CHANGELOG 段落与 tag 冲突前置检查。
- **文档** —— README 宠物章节补充 `ecat pet` 用法；`ecat-cli/README.md` 增加 Pet forms
  说明与授权提示。

### Fixed

- `scripts/mk-social-preview.py` 的圆形蒙版未乘 SVG 自身 alpha，导致 transparent 背景
  被渲染成黑色。

## [7.0.0] — 2026-10-08

### ⚠️ 破坏性变更

- **11 个后端 Config 新增公开字段**：`ArangoConfig` / `Neo4jConfig` / `NebulaGraphConfig` /
  `ElasticsearchConfig` / `OpenSearchConfig` / `InfluxConfig` / `IotdbConfig` /
  `TdengineConfig` / `QuestdbConfig` / `S3Config` 新增 `query_timeout_secs` / `breaker` /
  `max_concurrency`；`MongoConfig` 新增 `query_timeout_secs` / `breaker` / `max_pool_size` /
  `min_pool_size`。这些结构体既没有 `Default` 也没有 `#[non_exhaustive]`，用**结构体字面量**
  构造的用户代码需要补字段（E0063）；走 serde 配置的写法不受影响（新字段全部带
  `#[serde(default)]`，省略即默认）。判定与 6.0.0 对 `RedisConfig` / `ClickhouseConfig`
  的同一处改动一致 —— 同一个改动，同一套标准。

### Added — 出站韧性覆盖全部数据后端（批次 5b）

- 11 个后端接入统一出站外壳 **许可 → 熔断 → 超时**（`ecat_data::run_with_timeout` +
  `ecat_circuit_breaker::Breaker`）：`ecat-data-arangodb` / `neo4j` / `nebulagraph` /
  `elasticsearch` / `opensearch` / `influxdb` / `iotdb` / `tdengine` / `questdb` / `s3` /
  `mongodb`。`transaction()` / `dialect()` / `object_path()` 等**不含 I/O 或纯本地**的
  路径不包 —— 它们失败不是后端故障，包装会把本地错误算进熔断窗口。
- 各 `XxxConfig` 新增可选字段 `query_timeout_secs`（省略 = 30 秒，**`0` = 禁用**）与
  `breaker`；HTTP 后端另有 `max_concurrency`（默认 32）—— reqwest 只有
  `pool_max_idle_per_host`，**没有**最大总连接数旋钮，并发上限由各 crate 自己的
  `tokio::sync::Semaphore` 实现，许可取在**最外层**（排队中的请求还没碰后端，不该计入失败）。
- `MongoConfig` 新增 `max_pool_size` / `min_pool_size`：并发背压交给**驱动连接池**
  （`mongodb` 3.8.0 默认上限 **10**，不是 100），本 crate **没有**信号量层。
- 13 个 crate 各新增 `metrics` feature：把 `ecat_outbound_timeouts_total` /
  `ecat_outbound_breaker_opened_total` / `ecat_outbound_breaker_state` 挂进
  `ecat-metrics` 的共用 collector，标签 = **配置节名**（`"arangodb"` / `"mongodb"` / …）。
  **`from_config` 构造即注册**（本批统一裁决）：`--features metrics` 下用户代码零变化，
  不再需要手动调 `register_outbound_metrics`。覆盖 5b 的 11 个后端**加上 5a 的
  `ecat-data-redis` / `ecat-data-clickhouse`**（后者此前同样只有再导出、无生产调用点）。
  注意：同一配置节在**同一进程内建多个 client** 时，标签只有一份，**最后构造的那个生效**
  —— 这是「标签 = 配置节名」的固有含义，需要区分实例请用不同配置节名。
  另修：聚合 crate `ecat` 的 `metrics` feature 原先只启用 `dep:ecat-metrics`，**不透传**给
  数据后端 —— `ecat = { features = ["metrics", "redis"] }` 会拿到 registry 与 `/metrics`
  端点，但 `ecat-data-redis` 仍以默认特性构建、`from_config` 不注册，一个 `ecat_outbound_*`
  样本都不出。现用弱依赖语法透传（`ecat-data-redis?/metrics` 等）：只开 `metrics` 不会把
  后端拖进来，只开后端也不会被强加 `metrics`（四种组合实测，非破坏性变更）。
  （`ecat-data-sqlx` / `ecat-data-mssql` 的 `register_pool_metrics` **仍为显式调用**：
  它的标签语义是**实例名**（`"primary"` / `"replica-1"`，见 `ecat-metrics/src/rdbms.rs:33-35`），
  自动注册会替用户编一个名字、且读写分离下多个池会互相覆盖。）
- QuestDB 的 `query_timeout_secs` / `breaker` 走 `RdbmsError` 路径（`RdbmsError::Timeout` /
  `RdbmsError::Connection("circuit breaker is open")`），与其余 10 个的
  `ecat_errors::Error`（`DeadlineExceeded` / `Unavailable`）不同 —— 它实现的是 `SqlExecutor`。
- 文档：README「支持的数据库」表超时/熔断列 7 → **18**（19 行中除 memcached 外全部）；
  教程补齐 TDengine / MongoDB / S3 三节与其余 8 节的字段速查（13 份镜像）；
  `config/databases.example.yaml` 同步（并补上 5a 遗留的 Redis / ClickHouse 字段）。

### 说明

- 5a 遗留的「`ecat-data-sqlx` / `ecat-data-mssql` 声明未使用的 prometheus 依赖」本批**未处理**
  （与出站韧性无关，混进来会把版本号变更的 diff 搅浑）。
- `MongoConfig.tls` 仍是**未接线**字段（驱动 3.x 的 TLS 走 URI 选项），本批只加 `TODO` 注释留痕。

## [6.0.0] — 2026-10-08

### ⚠️ 破坏性变更

- **`ecat-data`：`run_with_timeout` 签名变更** —— `(Option<Duration>, F)` →
  `(BackendKind, Option<Duration>, F)`，返回的错误类型由写死的 `RdbmsError` 改为泛型
  `E: TimeoutError`。全仓 13 个既有调用点已迁移。
- **`ecat-data`：删除公开静态量 `QUERY_TIMEOUTS`** —— 由 `TIMEOUTS`（按 `BackendKind`
  分 7 维）+ `timeout_counter(kind)` 取代。它只覆盖 RDBMS，且在新维度下不再被递增 ——
  留着就是一颗哑弹：仍是公开 API，读它的人永远拿到冻结值。
- （次要）`RedisConfig` / `ClickhouseConfig` 新增公开字段。两个结构体都没有 `Default`
  也没有 `#[non_exhaustive]`，用**结构体字面量**构造的用户代码需要补字段；走 serde 配置的
  写法不受影响（新字段全部带 `#[serde(default)]`，省略即默认）。

### Added

- **`ecat-data`：泛型超时助手**（原 `run_with_timeout` 只服务 RDBMS 一条路径）：
  - `BackendKind` —— 7 个后端**类别**（`Rdbms` / `Cache` / `Search` / `Graph` /
    `Document` / `Storage` / `Tsdb`），判别值即 `TIMEOUTS` 下标，**顺序不可改**；
    `BackendKind::slug()` 给出 `Error::reason` 用的短标识。
    维度跟 **trait 家族**走而不是产品品类：ClickHouse 同时实现 `SqlExecutor` 与
    `TsdbClient`，按「调用点包着哪个 trait」分。
  - `TimeoutError` trait + 两个实现：`RdbmsError`（→ `RdbmsError::Timeout`）与
    `ecat_errors::Error`（→ `ErrorCode::DeadlineExceeded`，`reason` 填组件标识）——
    六个非 RDBMS trait 共用后者，不需要六套。
  - `TIMEOUTS: [AtomicU64; 7]` + `timeout_counter(kind)`。取槽走无 `_` 分支的 `match`：
    将来加第 8 个维度时**编译失败**，而不是运行期数错槽。
  - 泛型 `run_with_timeout(kind, timeout, fut)`：`None` = 禁用超时；
    `Some(Duration::ZERO)` = 立刻超时（**不是**禁用，别照抄本仓别处「`0` = 禁用」的惯例）。
- `ecat-data`：熔断器错误的映射公开 —— `map_breaker_error` 由 `pub(crate)` 改为 `pub`，
  并新增 `breaker_error_to_backend_error`（`ecat_errors::Error` 侧的同一套语义）。
  Redis / ClickHouse 的包装层与 `RdbmsRouting` 复用同一套：后端自身的错误**原样透出**，
  熔断打开/探测耗尽时后端根本没被调用，报「连接不可用」。
  分两个函数是因为 `RdbmsError`、`ecat_errors::Error` 与 `BreakerError` 都是外部类型，
  写不出统一的 `From`（孤儿规则）。
- `ecat-circuit-breaker`：
  - `Breaker::opened_total()` —— `Closed → Open` 的累计次数（半开探测失败重新打开也计入），
    供 `ecat_outbound_breaker_open_total`。用 `state()` 轮询猜测「开了几次」是错的
    （轮询间隔决定准确性，两次探测之间开又关抓不到）。
  - `BreakerState::code()` —— 指标数值编码 `0` = closed / `1` = open / `2` = half-open。
    放在枚举定义处而非指标侧，编码器与枚举才不会各改各的。
  - `BreakerConfig` 可反序列化：各字段 `#[serde(default)]`，配置文件里 `breaker: {}`
    与 `breaker: {"failure_ratio": 0.5}` 都能解析。
- `ecat-metrics`：三个出站指标的**全进程唯一** collector ——
  `register_outbound_metrics(backend, timeouts, breaker_opened, breaker_state)`。
  `ecat_outbound_timeouts_total` / `ecat_outbound_breaker_open_total` /
  `ecat_outbound_breaker_state`，维度 `backend`。幂等：同一个 `backend` 重复注册**覆盖**
  （避免同一标签出现两份样本被抓取端判为重复）。collector 必须在 `ecat-metrics` 只建一份 ——
  `registry()` 是全进程一个，每 crate 各建一份会在 `Registry` 里撞名（见 Fixed 第二条）。
- `ecat-metrics`：四个 `ecat_rdbms_*` 家族的唯一 collector ——
  `register_rdbms_metrics(backend, connections, pool_timeouts, query_timeouts,
  transactions_leaked)`；`ecat-data-sqlx` / `ecat-data-mssql` 的 `register_pool_metrics`
  改为往里挂数据源（**签名未变**）。
- **`ecat-data-redis`：`Cache` 路径内置超时 + 熔断**（用户代码零改动）：
  - `RedisConfig` 新增 `query_timeout_secs`（`0` = 禁用；未配置 = 30 秒）与 `breaker`
    （省略即保守默认：失败率 0.5 / 窗口 30 秒 / 打开 10 秒）。
  - `RedisCache::breaker()` 暴露熔断器句柄；超时计数按 `BackendKind::Cache` 维度。
  - opt-in feature `metrics`：`register_outbound_metrics(Arc<Breaker>)`，标签 `backend="redis"`。
- **`ecat-data-clickhouse`：`SqlExecutor` 与 `TsdbClient` 两条路径内置超时 + 熔断 + 并发上限**：
  - `ClickhouseConfig` 新增 `query_timeout_secs` / `breaker` / `max_concurrency`
    （未配置 = 32）。并发上限由本 crate 的信号量实现 —— reqwest 只有
    `pool_max_idle_per_host`（空闲保留数），没有「最大总连接数」，默认无背压。
  - 两条路径**共用一个** `Breaker`（同一个服务器、同一个故障域）；超时维度分别按
    `Rdbms` 与 `Tsdb` 计。
  - `TsdbClient` 实现搬到 `src/tsdb.rs`；`_with` 方法保持**不进熔断器**（见 Fixed 第三条）。
  - opt-in feature `metrics`：标签 `backend="clickhouse"` / `backend="clickhouse-tsdb"`。
- `docs/superpowers/checklists/backend-resilience-onboarding.md` —— 5b 逐 crate 照做的
  出站韧性接入 checklist（8 节）。
- `docs/database-config-tutorial.md` ×13 补 Redis / ClickHouse 的超时与熔断字段，
  并写明 Redis 多路复用的能力边界。

### Fixed

- **`ecat-circuit-breaker`：半开探测名额泄漏（5.0.0 已发布缺陷）。**
  `Breaker::call` 在半开分支于 `f().await` **之前**借出探测名额，而名额的归还只在
  await **之后**的记录逻辑里。于是 future 被**外部取消**（`tokio::select!`、调用方自己的
  超时层、请求处理被 drop）时名额有借无还 —— `half_open_probes`（默认 3）次之后
  `half_open_count >= half_open_probes` 恒成立，**每次调用立即返回 `ProbesExhausted`，
  状态永久停在 `HalfOpen`**，只能靠重启进程恢复。
  修法：探测名额改为 RAII 的 `ProbePermit`，`Drop` 时归还；探测已记入窗口则 `disarm`
  不再归还。归还用 `saturating_sub` 是承重的（探测 A 挂起 → 探测 B 失败重开 → 冷却期
  `Open → HalfOpen` 清零计数 → A 这时被取消，减在 0 上是可达的）。
- **`ecat-data-sqlx` / `ecat-data-mssql`：四个 `ecat_rdbms_*` 同名家族互相顶掉
  （5.0.0 已发布缺陷）。** 两个 crate 的 `register_pool_metrics` 各建一份同名 collector，
  而 `ecat-metrics` 的 `registry()` 是**全进程一个**：`prometheus::Registry` 按名字去重，
  后注册者整份被 `AlreadyReg` 吞掉 ⇒ **它的四个指标一条样本都不输出**，无报错、无日志，
  且单 crate 测试全绿（看不到另一个 crate 的注册）。
  修法：collector 唯一化到 `ecat-metrics::register_rdbms_metrics`，两个后端只挂数据源。
  指标名、HELP 文本与标签语义**一字未改**；新增跨 crate 回归测试
  （`ecat-metrics/tests/rdbms_shared_families.rs`，两个后端同进程时两族样本都在）。
- `ecat-data-clickhouse`：`transaction()`（硬编码「ClickHouse 不支持事务」）与 `_with`
  方法（落到 `SqlExecutor` 的 trait 默认实现）**不进熔断器** —— 两者都不含任何 I/O，
  包进去只会让「本就不支持的调用」被记成后端失败。加了两条把守测试防回归。

### Known limitations

- **熔断没有总开关**：`BreakerConfig` 只有阈值字段，没有 `enabled`。要停用只能把阈值
  调到不可能触发（如 `failure_ratio: 1.1`）。配置教程已写明，别写 `{"enabled": false}`
  （那是反序列化错误）。
- `ecat-data-redis` 仍走 `MultiplexedConnection`（多路复用），本版**不换连接池** ——
  超时 + 熔断下多路复用的边界见配置教程。
- `RedisLock` 的 `DistributedLock` 路径不在本版范围（用 `LockError`，不共用本套映射）。

- **两个后端仍声明未使用的 `prometheus` 直接依赖**：`ecat-data-sqlx` 与 `ecat-data-mssql` 的
  `Cargo.toml` 仍有 `prometheus = { version = "0.13", optional = true }`，`metrics` feature 也仍写着
  `["dep:ecat-metrics", "dep:prometheus"]` —— 但自本版起四个 `ecat_rdbms_*` 家族的 collector 搬到了
  `ecat-metrics`，这两个 crate 已**零 prometheus 引用**。**本版不删**：feature 列表是对外可见的，
  删它超出「换注册方式」的范围，留作后续清理。
- README 的后端能力表未更新（本版只改了版本号）：表里 ClickHouse / QuestDB 两行的
  `✅ 熔断` 仍指「可被 `CircuitBreakerExecutor` 包装」，而 ClickHouse 本版起已是**内置**；
  配置字段表（`ClickhouseConfig` 的 `base_url` 等）也还没列出三个新字段。
  整体留给下一批与其余 10 个后端一并同步 —— 14 份手写镜像同步一次就够，不做两遍。

## [5.0.0] — 2026-10-07

### ⚠️ 破坏性变更

- **`ecat-data`：`RdbmsError` 新增 `NoAvailableReplica` 变体。**
  副本全部熔断且 `RdbmsRouting::fallback_to_primary(false)` 时返回它。
  该 enum **不是 `#[non_exhaustive]`**，因此**下游任何穷举 `match` 会编译失败** ——
  这是本版进位主版本号的**唯一**理由。
  （给它加 `#[non_exhaustive]` 降级不行：对已有的公开 enum 加该属性**本身**也是破坏性变更。）

### Added

- **`ecat-circuit-breaker` 抽出公开的熔断状态机**（批次 5「14 个后端出站韧性」的前置）：
  - `Breaker` + `BreakerConfig` + `BreakerState` + `BreakerError`
  - `Breaker::state()` —— 供调用方读熔断状态；**含冷却期的 `Open → HalfOpen` 转换**
  - 原 tower 的 `CircuitBreakerLayer` / `CircuitBreakerService` 公开签名未变（内部改为委托 `Breaker`），
    12 个既有测试**逐条**保持全绿
  - 该 crate 从单文件 546 行拆为 4 个文件（原文件已超项目 500 行约定）
- `ecat-data`：`CircuitBreakerExecutor<S>` —— 给任意 `SqlExecutor` 逐端点包一层熔断。
  熔断打开时**内层一次都不被调用**；`dialect()` 不经熔断（纯本地判断）。
- `ecat-data`：`RdbmsRouting` —— 读写分离（写落主、读落从轮询、`query_write` 落主、
  事务落主且不经熔断），并**跳过熔断打开的副本**。
  只做逐端点包熔断是不够的：从库挂掉后轮询仍会把 1/N 的读转过去靠熔断快速失败 ——
  那不是故障隔离，是**稳定的 1/N 失败率**。`fallback_to_primary` 控制副本全不可用时降级还是报错。
- `ecat-data-sqlx` / `ecat-data-mssql`：三个 **opt-in feature**（默认关闭，避免把 axum 拖进核心依赖树）：
  - `metrics` —— `register_pool_metrics(backend, pool)`，四个指标
    （`ecat_rdbms_pool_connections` / `_pool_timeouts_total` / `_query_timeout_total` /
    `_transactions_leaked_total`）。后两个接既有的进程级计数 `QUERY_TIMEOUTS` /
    `TRANSACTIONS_LEAKED` —— 把日志变成可告警的指标。
  - `health` —— `RdbmsHealthCheck` 实现 `ecat_health::HealthCheck`（池连通性 `SELECT 1`）。
  - `tracing` —— 超阈值 SQL 打 warn，阈值 `slow_query_ms` 可配；SQL 按**字符**截断
    （不切半个 UTF-8），上限 `SQL_HEAD_CHARS = 200`。
- `ecat`（聚合入口）：两个 opt-in feature `orm` / `mssql`，并补上对应重导出。

### Fixed

- `ecat-circuit-breaker`：`state()` 此前**不做冷却期转换** —— 而 `RdbmsRouting` 靠它跳过
  `Open` 的端点，于是被跳过的端点永远没人调 `call`（转换在 `call` 里），
  冷却期过后也不会被重新放行。后果不是「暂时少一个副本」，是**任何失败过的副本被永久排除**，
  读能力单调缩水。现 `state()` 报告**有效**状态（冷却已过则报 `HalfOpen`）。

### Docs

- 修正多处**文档与代码矛盾**（均为既有问题，非本版引入）：
  - TLS 教程里的 `tls: {}  # 保留字段` —— `SqlxConfig.tls` 实际是**配了就报错**
    （批次 1 改的「响亮失败而非静默忽略」），照抄该 yaml 会启动失败。
  - 「所有后端均支持 `tls` 字段」—— 两处反例：`ecat-data-sqlx` 配了报错、
    `ecat-data-memcached` 声明了但**全 crate 无人读**（静默无效）。
  - 生态规划里「三项破坏性变更尚未发布；3.0.3 → 4.0.0」—— v4.0.0 / v4.1.0 均已发布。
  - README 的 crate 数（51 → 56）、`README.en.md` 标题的后端数（18 → 19）、
    多数据源列表补 SQL Server、目录树删除两个不存在的目录。
  - `docs/i18n/{id,en,es,fr,ja,pt,ru}` 的目录树注释为中文残留 → 各语言译文
    （4.1.0 新增的行本就已翻译，旧 56 行是半截翻译）。
- 新增 `docs/social-preview.png`（1280×640）。
- 12 语言 README / 生态规划 / 数据库配置教程同步更新。

### Known limitations

- **`ecat-data-memcached` 的 `tls` 字段是死字段**：声明了但全 crate 无人读，配了静默无效。
  与批次 1 修掉的 `SqlxConfig.tls` 同族，但改它是行为变更，留作独立任务。
- **`ecat-data-clickhouse`（OLAP）未列入 README 的「多数据源」一行**（表内有），既有遗漏。
- `RdbmsRouting` 的内置 `Endpoint` 会在调用方已用 `CircuitBreakerExecutor` 包装端点时**双重包装**。


## [4.1.0] — 2026-10-06

### Added

- **新 crate `ecat-orm` + `ecat-orm-derive`（完整 ORM）**。建立在 4.0.0 拆出的
  `SqlExecutor` 之上 —— 所有数据操作取 `&impl SqlExecutor`，因此**客户端与 `Transaction` 通吃**。
  - `#[derive(Entity)]`：表名/列/主键/标志位、`from_row`/`to_values`、关联与 `XxxRelation` 枚举、`set_relation` 写回口
  - **方言层** `DialectSpec`：SQLite / PostgreSQL / MySQL / SQL Server / ANSI 五套**纯函数** SQL 生成
  - **查询构建器**：类型状态 `Unfiltered → Filtered`（**无过滤条件无法删改**，编译期保证）+ **标识符白名单**（未声明的列名不拼进 SQL）
  - CRUD（`insert` / `find_by_id` / `find_all` / `update` / `delete_by_id` / `hard_delete_by_id` / `save`）
  - **批量分块**：按各方言参数上限（SQLite 999 / SQL Server 2100 / 其余 65535）切分
  - 分页（`Page<T>` / `paginate` / `paginate_without_count`）
  - **关联预加载**：一次 `IN` 查询取回全部关联，**杜绝 N+1**（三种方向：`has_many` / `has_one` / `belongs_to`）
  - 自动行为：`created_at` / `updated_at` 填充、**软删除**、**乐观锁**（`version` 冲突报 `OptimisticLockConflict`）
  - **迁移系统**：`Migrator`（`add` / `status` / `run` / `down`）+ 实体工厂 `create_table::<E>()` + 版本表 `_ecat_migrations`
- `ecat-data`：`SqlExecutor::execute_then_query`（**有默认实现**，向后兼容）——
  在同一条连接上原子地跑两条语句。`Transaction` 覆写为「直接在自己身上跑」，
  `SqlxClient` 覆写为「开事务跑完提交」。**这是「事务内 insert」能成立的前提**
  （MySQL 的 `LAST_INSERT_ID()` 是连接作用域的）。

### Changed

- `ecat-data`：`DialectSpec::table_exists_sql` 改名 **`create_table_prefix`** 并改语义 ——
  旧名承诺「一条语句」，但在 SQL Server 上返回**空串**，调用方照名字用会生成没有
  `CREATE TABLE` 关键字的非法 SQL。新名**始终返回完整前缀**（MSSQL 为 `CREATE TABLE [x]`），
  另加 `needs_exists_check_before_create()` 表达「建表前需先查存在性」。
- `ecat-data`：`DialectSpec::limit_clause` 的 `limit` 参数改 `Option<u64>` ——
  旧版用 `u64::MAX` 表示「未设置」，`offset()` 不带 `limit()` 时会生成
  `LIMIT 18446744073709551615 OFFSET 20`，**超出 BIGINT、真库拒收**。
- `ecat-data` / `ecat-data-sqlx`：`find_by_id` / `find_all` 改走统一的查询构建器路径
  （列清单、方言引号、占位符编号、**软删除闸门**全在一处，不另写第二条 SQL 生成路径）。

### Known limitations

- **`sqlite::memory:` 不支持跨连接事务场景**：池只有一条被事务占住的连接，事务内第二条
  语句会等到超时。需要多连接时用文件路径（`sqlite:<path>?mode=rwc`）。
- **`join` 的列清单不带表前缀**：被连表与主体有同名列时真库报 `ambiguous column name`。
- **批量 `update_many` 的乐观锁冲突无法定位到行**：只能靠「返回行数 < 传入行数」察觉，
  需要定位时用逐行 `update`。
- `join` 的表名与 ON 条件**不做白名单校验**（`join(table, on)` 收的是字符串，
  字符串里没有类型信息）；与 `filter_raw` 同一信任边界，文档已注明。

### Tests

- `ecat-orm` 的 SQLite 全链路集成测试：实体定义 → 迁移建表 → CRUD → 关联预加载 →
  分页 → 事务提交/回滚 → 软删除 → 乐观锁冲突，外加**时间列无 CAST 往返**
  （断言在**绑定参数**上 —— SQLite 读路径会重新格式化偏移量文本，读回路断言是空的）。
- 发布前 `cargo test --workspace`：**1076 passed / 0 failed**（4.0.0 时为 771）。
  `--doc` 有 **4 条 doctest 实际执行**（2 条 `compile_fail` + 2 条正向对照）——
  编译期断言**必须放在 `src/` 的非 `#[cfg(test)]` 位置**：写在 `tests/*.rs` 里
  rustdoc 不收，写在 `#[cfg(test)] mod` 里 `--doc` 编译时不开 `cfg(test)`，两处都不会执行。


## [4.0.0] — 2026-10-06

### ⚠️ 破坏性变更

- **`ecat-data`：`RdbmsClient` 拆出 `SqlExecutor` supertrait**。执行与方言能力
  （`execute` / `query` / `execute_with` / `query_with` / `query_write` / `dialect`）
  移入 `SqlExecutor`，`RdbmsClient` 只剩 `transaction()`。直接实现过 `RdbmsClient`
  的下游会编译失败。仓库内 4 个实现者（`SqlxClient` / `ClickhouseClient` /
  `QuestdbClient` / 测试桩）已同步适配。
- **`ecat-data`：`TransactionInner` 签名扩张**，`Transaction` 现在实现 `SqlExecutor`
  —— **事务内可执行 SQL**（此前只能 `commit` / `rollback`）。
  空事务（`Transaction::new()`）执行 SQL 现在**报错**而非静默返回 0 行影响。
- **`ecat-data-sqlx`：`from_pool(AnyPool, Dialect)` → `from_pool(Pool)`**，
  并**弃用 `AnyPool`，改用 PG / MySQL / SQLite 三路原生池**。
- **`ecat-data-sqlx`：`SqlxConfig.tls` 设了就报错**（此前被 serde 接受但代码从不读，
  是静默无效的配置项）；TLS 请走 URL 参数（如 `?sslmode=require`）。

### Added

- **新数据后端 `ecat-data-mssql`（SQL Server）** —— 数据后端从 15 个增至 **16 个**。
  基于 `tiberius-ng` 0.13 + `deadpool` 0.13，实现完整 `SqlExecutor` +
  `RdbmsClient`。支持 URL 形态（`mssql://user:pass@host:1433/db`，含
  `encrypt` / `trustservercertificate` 查询参数）与 ADO 形态
  （`Server=host,1433;Database=db;User Id=...`）两种连接串。
- `ecat-data`：`Dialect` 枚举与 `Dialect::from_url`（大小写与首尾空白/控制字符均容忍）。
- `ecat-data`：查询超时助手 `run_with_timeout`，以及进程级超时计数
  `QUERY_TIMEOUTS` / 事务泄漏计数 `TRANSACTIONS_LEAKED`。
- `ecat-data-sqlx`：**连接池参数**（`max_connections` / `min_connections` /
  `acquire_timeout_secs` / `idle_timeout_secs` / `max_lifetime_secs` /
  `query_timeout_secs` / `test_before_acquire`）与 `session_init`
  （会话初始化，默认按方言把库侧时区设为 UTC）、`warm_up()` 预热。
- `docker-compose.dev.yml`：本地联调三库一键起（SQL Server 2022 / PostgreSQL 16 / MySQL 8.0），
  不进 CI。

### Fixed

- `ecat-data-sqlx`：**类型映射的 5 个静默错值**（均由真库 A/B 实测发现）——
  MySQL `UNSIGNED` 整数此前在 `Bool`/`Null` 之间跳（`BIGINT UNSIGNED` 正是最常见的自增主键）、
  PG `smallint` 返回 `Null`、`bool` 分支抢走整数、NULL 无闸门（sqlite 下 NULL 会静默变 `false`）、
  `OffsetDateTime` 的 `Display` 被误当作 RFC3339。未支持类型（`numeric` / `uuid` / `jsonb` 等）
  现在**响亮报错**（带列名与类型名）而非静默返回 null。
- `ecat-data-sqlx`：`DATE` 输出**纯 `YYYY-MM-DD`**，不伪造源数据里不存在的时刻与时区。
- `ecat-data-sqlx`：池默认值单一来源（`pool()` 与 `PoolParams::default()` 此前会静默分叉）；
  `connect()` 与 `from_config()` 的方言默认会话初始化此前不一致。
- `ecat-data-mssql`：`idle_timeout_secs` 是**空配置**（deadpool 不提供空闲回收），已删除；
  `MssqlConfig` 加了 `deny_unknown_fields`（拼错的键名此前被静默忽略）。
- `ecat-data` / `ecat-data-sqlx` / `ecat-data-mssql`：事务方法补上查询超时
  （此前事务内挂死的查询会永久占住连接）。
- `ecat-mq-nats`：**显式安装 rustls crypto provider**。此前依赖「`ring` 与 `aws-lc-rs`
  两个特性恰好启用一个」这一脆弱不变量 —— 任何引入第二个 provider 的依赖都会让它 panic
  （且只在 `cargo test --workspace` 的特性合并下暴露）。全仓其余 4 处早已显式安装，
  此处是唯一遗漏。
- `ecat-data-clickhouse`：建表缓存的 TTL 测试去掉时间依赖（5ms 余量导致 ~0.67% 概率假失败）。

### Security

- 升级 `h2` 0.4.15 → **0.4.19**（RUSTSEC-2026-0258）、`rustls` 0.23.43 → **0.23.45**
  （RUSTSEC-2026-0285，5.3 medium）、`chacha20` 0.10.1 → **0.10.2**（此前版本已 yanked），
  连带 `rustls-webpki` 0.103.13 → 0.103.15。`cargo audit --deny warnings` 闸门转绿。

### Tests

- `ecat-data-sqlx` / `ecat-data-mssql`：env 门控真库集成测试
  （`ECAT_TEST_PG_URL` / `ECAT_TEST_MYSQL_URL` / `ECAT_TEST_MSSQL_URL`；
  `ECAT_REQUIRE_LIVE_DB=1` 让 CI 里「跳过即失败」）。三者与 SQLite 一起覆盖四类后端。
- 真库用例做过**三向验证**：真 URL 通过 / 死端口必须失败（证明真在连库）/ 未设 URL 且
  `REQUIRE` 时 panic 并点名缺失键。
- 发布前 `cargo test --workspace`：**771 passed / 0 failed / 0 panic**（115 个测试二进制，
  67 个套件）。跨 crate 特性合并是必需的一层 —— 本版 `ecat-mq-nats` 的 rustls provider
  panic 只在这一层暴露，单 crate 跑 60 次全过。

## [3.0.3] — 2026-08-27

### Added
- 全球转账打赏：README / README.en 及全部 12 语言 README 新增 ZA Bank 汇款信息（WANG KEXUN / SWIFT AABLHKHHXXX / 银行编号 387），含 Citibank（港元/人民币/美元）与 BNY Mellon（其他币种）跨境汇款代理行附注
- API 参考文档 `docs/api.md`：端口约定、/health /ready /metrics 内置端点、错误格式、GraphQL/OpenAPI/WebSocket/版本路由扩展接口
- 12 语言文档目录 `docs/i18n/{en,ja,ko,ru,de,fr,es,pt,hi,ar,bn,id}/`：全部 24 份文档翻译 + 3 张图片副本，README 顶部语言切换器互链

## [3.0.2] — 2026-08-27

### Fixed
- `ecat-security` SQL 注入扫描绕过：URI 百分号编码载荷（`?q=SELECT%20*%20...`）此前可绕过 header 层检测（检测正则要求字面空白），现先 percent-decode 再匹配，仅检测用解码、转发/日志 URI 不变
- `ecat-data-sqlx` AnyPool 未安装驱动：`connect()/from_config()` 首次连接即 panic "No drivers installed"，现入口处一次安装（幂等，覆盖全部连接路径）
- `ecat-data-influxdb` line protocol 过度转义：字符串 field 值不再转义空格（规范只需转义 `"` 与 `\`）；tag/field 输出经排序保证确定性
- `ecat-data-clickhouse` 建表缓存永不失效：TTL 60s 过期重建；INSERT 报缺表错误时清缓存重试一次
- `ecat-events` dev-dependencies 补 tokio features（macros/rt/time）：此前单独编译该 crate 测试目标必失败，被 workspace feature 并集掩盖

### Tests
- 全面单元测试补写：51 个 crate 全覆盖，+206 测试（核心 40 / data 66 / mq-transport 54 / app 46），workspace 总计 675 测试全绿

## [3.0.1] — 2026-08-17

### Fixed
- `ecat-mq-kafka` auto_commit=true 消息丢失量化告警：消费者流被 drop 时 warn 记录通道内未消费条数（librdkafka 已交付 offset 无法恢复，告警为可达最优解；默认 auto_commit=false 保持安全基线）
- `ecat-data` rdbms rollback 误报：显式 `rollback()` 后 Drop 不再触发 "dropped without commit — rolling back" 误导性 warn（新增 rolled_back 标志）
- `ecat-auth` OAuth2 内省安全：响应体 1MiB 有界读取（防无界内存）、`active=true` 但 sub 缺失/为空即拒绝

### Performance
- 根 Cargo.toml 新增 `[profile.release] lto = "thin"`：60 个跨 crate 热点调用可跨 crate 内联

### Tests
- `ecat-config` FileSource::load() 补 4 个测试（JSON/YAML 值断言、解析错误、顶层非 object 报错）——启动必经路径此前零测试
- `ecat-circuit-breaker` 补状态机迁移测试（open 拒绝请求、half-open 失败重开）

## [3.0.0] — 2026-08-14

### Breaking
- `ecat-mq` MessageStream Bytes 化：`poll_recv` 返回 `Vec<u8>` → `bytes::Bytes`（新增 `bytes = "1"` 依赖）；`publish(&[u8])` 签名不变零迁移。mqtt/nats 原生 Bytes 零拷贝透传、rabbitmq Vec→Bytes 所有权转移；`ecat-events` Handler 消费路径同步 Bytes 化，消除每消息拷贝
- `from_config` 签名统一：12 个数据 crate 统一为 `Result<Self, XxxError>`（保留领域错误）；`ecat-data-memcached` 由 `Self` → `Result<Self, CacheError>`（恒 Ok，唯一功能性破坏），redis/sqlx/mongodb 核实已符合
- workspace 依赖同步：`workspace.dependencies` 15 处 `ecat-*` 版本统一 3.0.0（修复 v2.4.3 发布时的遗漏）

### Added
- `ecat-bench` BenchResult 新增 `pub p95_latency_us`：p95 计算与 p50/p99 同公式（count*0.95 索引界内、空样本 0.0）、`print` 与 `http_bench compare` 补 p95 行、不变式测试 p95_between_p50_and_p99

## [2.4.3] — 2026-08-14

### Added
- `ecat-graphql` 字段参数与嵌套 selection 支持：`FieldRequest`（args/variables/selection）与 `GraphQLField` 富 resolver（`query_field` / `mutation_field` 注册）；两阶段手写解析器（字面量参数、`$var` 解引用、嵌套 selection 树、MAX_DEPTH=32）；legacy resolver 自动获得字段参数（合并进 variables），无参时逐字节兼容旧行为
- `ecat-auth` OAuth2 内省缓存加固：claims 白名单过滤（默认缓存 sub/exp/iat/role + extra 的 iss/aud/scope/roles，`cache_claims_whitelist` 可配置、"*" 逃生门；miss 仍返回完整 claims）；TTL 过期条目写路径主动清除（`purge_expired`）
- CI：`.github/workflows/ci.yml` 新增独立 cargo-audit 闸门 job（预编译 musl 二进制 + `--deny warnings` + `.cargo/audit.toml` 8 项已评估 ignore）

### Fixed
- `ecat-data-s3` quick-xml 0.32.0→0.41.0：修复 2 个高危 CVE（RUSTSEC-2026-0194/0195），`parse_list_xml` 适配新事件模型（文本追加累积 + 实体 GeneralRef 还原）
- CI 原 cargo-audit 步骤失效：`--deny medium` 为 cargo-audit ≥0.20 已废弃语法（被 continue-on-error 掩盖），改为 `--deny warnings` 并移除 continue-on-error

### Docs
- docs/dependency-cve-tracking.md：CI 接入说明、新增 protobuf / instant 评估、各条目补 RUSTSEC 编号
- README×2：Known Limitations 更新（GraphQL 支持字段参数与嵌套 selection；OAuth2 缓存白名单过滤 + TTL 清除）

## [2.4.2] — 2026-08-14

### Added
- `ecat-middleware` M3 `ValidateLayer`：请求校验中间件——`RequestValidator` trait（`validate(&Request) -> Result<(), ValidateError>`）、`ValidateError`（支持自定义 HTTP 状态码，默认 400）、`ValidateLayer::from_fn` 闭包入口（`FnValidator` 包装）；校验失败短路返回错误响应，不进入内层服务
- `ecat-middleware` M4 CORS：`cors` feature 引入 `tower-http`（optional，0.6 线）并 re-export `AllowOrigin` / `Any` / `CorsLayer`
- 示例补齐 U2（3 个）：`examples/databases`（多数据库后端连接）、`examples/middleware`（中间件组合）、`examples/websocket`（WebSocket）
- `ecat-bench`：新增 `http_bench.rs` 正式 bench 示例——bare（裸 axum）/ metrics（+MetricsLayer）/ full（+MetricsLayer+TracingLayer+LoggingLayer）三端点对比，输出 requests/QPS/p50/p99 及相对 bare 的开销；`BENCH_TOTAL` / `BENCH_CONCURRENCY` / `BENCH_WARMUP` / `BENCH_BASE_URL` 环境变量可调

### Fixed
- `ecat-metrics` MetricsLayer 挂载缺陷：`Service::Error` 由 `Box<dyn Error>` 改为透传 `S::Error`——修复 axum `Router::layer` 的 `Into<Infallible>` 约束失败（错误类型不匹配导致 layer 无法挂载）
- `ecat-middleware` ValidateLayer 同款两处：`Service::Error` 透传 `S::Error`；`FnValidator` 手动实现 `Clone`（泛型闭包无法自动 derive）

### Docs
- 新增 docs/dependency-cve-tracking.md：依赖 CVE 跟踪表（rustls-webpki 0.102.8 RUSTSEC-2026-0049 系列、rdkafka-sys cJSON CVE-2025-57052、rustls-pemfile / rsa 低危）+ 跟踪原则
- README×2：构造器命名约定注（`ecat-mq-*` 用 connect、`ecat-data-*` 多数 new，redis/sqlx 例外 connect、mongodb/s3 仅 from_config；既有约定不强制统一，3.0 窗口可评估）

## [2.4.1] — 2026-08-14

### Added
- `ecat-metrics` M1 `MetricsLayer`（tower Layer）：记录请求计数与时延直方图到全局 registry（与 /metrics 端点共享）；指标 `ecat_http_requests_total` / `ecat_http_request_duration_seconds`，标签 method/path/status；`with_path_fn` 自定义 path 标签（高基数路径归一化/脱敏，避免指标基数爆炸）
- `ecat-middleware` M2 `RetryLayer` / `RetryRule`：指数退避重试（`new(max_attempts, base_delay, max_delay)`，含首次共 max_attempts 次）；`RetryRule` trait 自定义重试判定（如按 HTTP 状态码/响应内容），默认规则仅重试服务错误；⚠️ 仅对幂等请求（GET/HEAD/PUT/DELETE）安全
- `ecat` U1 聚合 crate：feature-gated re-export 入口——12 个 feature（http/grpc/middleware/auth/client/events/metrics/tracing/circuit-breaker/consul/remote/redis），默认 http+grpc，`--no-default-features --features <组件>` 精简依赖树

### Fixed
- `ecat-transport-http`：tls_listener accept 通道关闭 panic——accept 循环退出（任务 abort/panic 致 sender 释放、通道关闭）时记录错误并挂起，不再 panic 杀死服务线程；在途连接与优雅停机信号照常处理
- `ecat-middleware` 限流：P1 flaky 测试重构——日志捕获断言改为 limiter 状态断言（消除 writer 捕获竞态）
- `ecat-metrics`：空指标体可区分——无指标注册时输出 `# no metrics registered`（原空响应体无法区分「无数据」与「有数据但输出为空」）
- 数据后端补测（4 个 crate 16 个测试）：`ecat-data-iotdb`（5）、`ecat-data-neo4j`（2）、`ecat-data-arangodb`（4）、`ecat-data-mongodb`（5）

### Security
- `ecat-auth` OAuth2 内省缓存：缓存 key 由 token 明文改为 SHA-256 hash（明文 token 不再驻留内存）；解析出的 claims 仍以明文存于 FIFO 有界缓存（默认 10_000）

### Docs
- README×2：新增聚合 crate（ecat）用法（12 feature 列表/默认 http+grpc）、M1 MetricsLayer 用法（指标名/标签/with_path_fn）、M2 RetryLayer 用法（指数退避/自定义规则/幂等性警告）；已知限制移除 2 条（WebSocket 优雅关闭、熔断判定——均已落地），保留 3 条（GraphQL、OAuth2 内省缓存、Kafka offset）
- README×2 已知限制：Kafka offset 行为说明——默认 `auto_commit=false` 重启从分区末尾（latest）重读、停机期消息被跳过；显式 `auto_commit=true` 才具备 at-least-once 语义
- docs/ecosystem-plan-v3.md：数据后端表按实测逐 crate 核对修正（驱动/能力列）
- CI：新增 cargo-audit 步骤（依赖漏洞扫描，--deny medium，continue-on-error）

## [2.4.0] — 2026-08-14

### Added
- `ecat-auth` JWT：新增 `required_issuer()` / `required_audience()` builder，强制校验 iss/aud 声明（默认不校验，向后兼容）
- `ecat-auth` OAuth2：新增 `cache_capacity(n)` builder（FIFO 有界缓存，默认 10_000，达容量逐出最旧条目）

### Fixed
- `ecat-transport-http`：TLS 握手 DoS 修复——新增 src/tls_listener.rs（后台 accept_loop + 每连接独立 spawn 握手 + 10s 握手超时），慢握手连接不再阻塞其他连接；行为不变，无 API 变更
- `ecat-auth` OAuth2：内省结果缓存由无界改为 FIFO 有界（默认 10_000），防海量唯一 token 内存无界增长
- `ecat-tls`：`skip_verify=true` 与 `ca_cert` 同时配置改为构建报错（跳过校验却配置信任锚的矛盾配置）
- `ecat-events`：消费任务退出（正常/panic）后清理占位，再次 subscribe 可重启消费，修复事件永久静默丢失
- `ecat-data-s3`：TLS 配置面重写——`tls` 字段由 bool 改为 `TlsClientConfig`，复用 `ecat_tls::build_reqwest_client`（rust-s3 → reqwest+rustls）；请求签名改为自实现 AWS SigV4（path-style 寻址，AUTHORIZATION / x-amz-date / x-amz-content-sha256 请求头），修复 S3-1/S3-2 的签名请求头装配与双重 percent-encoding
- `ecat-mq-kafka`：消费改 StreamConsumer（tokio 驱动），消除 ~200ms 固定轮询延迟
- `ecat-mq-kafka`（语义变更，⚠️ 破坏性）：group_id 派生规则——显式配置时派生为 `{group_id}-{topic_hash}`（SHA-256 取 8 位 hex：同一 (group, topic) 跨实例一致，共享消费组负载均衡、offset 组名稳定，hash 后缀消除 "-" 直接拼接的歧义碰撞）；未配置时生成随机组 `ecat-mq-{uuid}`。⚠️ 升级影响：有 group_id 的部署组名由 `{g}-{topic}` 变为 `{g}-{hash8}`，旧 committed offset 孤儿化——升级后按 offset 重置策略（默认 latest）从分区末尾重读，停机期间产生的消息会被跳过；未配置 group_id 的实例各自独立消费组（不再共享负载均衡）。新增 `auto_commit` 配置（默认 false，向后兼容）：true 时 `enable.auto.commit=true`（librdkafka 每 ~5s 自动提交，at-least-once，重启从最近提交点继续，避免停机期消息静默跳过）。消费错误分支新增 tracing::warn
- `ecat-tracing`：TracingLayer span 记录 trace_id（提取自请求头，canonical `x-ecat-trace-id` 优先、`traceparent` 兜底，无 id 时空字段）；⚠️ `TracingService` 的 `Service` 实现由完全泛型特化为 `Service<http::Request<B>>`——使用非 HTTP 请求类型的调用方需调整（编译期变更）
- `ecat-transport`：地址规范化共享——normalize_addr 统一空 host（`:8000`）→ `0.0.0.0:8000`，http/grpc/ws 三端一致，避免无 IPv6 环境绑定失败
- `ecat-scheduler`：任务 panic 韧性——job 改 JoinSet 子任务，panic 记日志后继续下一 tick（不再静默死亡）；run() 同步 panic 记录 warn
- `ecat-versioning`：未知版本 404 路径去掉 builder+unwrap（消除生产 panic 面）

### Docs
- README×2 同步：S3 实现状态表更新（rust-s3 → reqwest+rustls）、JWT 中间件示例补充 `required_issuer` / `required_audience` 用法

## [2.3.5] — 2026-08-07

> 2.3.4 未发布：workspace 版本由 2.3.3 直接跳至 2.3.5（无 v2.3.4 tag）。

### Fixed
- mTLS 测试竞态（2 个 crate）：全量 workspace 测试下 rustls 因同时编译 aws-lc-rs + ring 无法自动选择 CryptoProvider 而 panic——`ecat-transport-grpc` 两个 TLS 测试开头同步调用 `ensure_crypto_provider()`；`ecat-transport-http` 新增 OnceLock 保护的 `ensure_crypto_provider()`，在 `build_server_config`（生产路径）与测试辅助 `client_config` 内调用，一次覆盖全部 3 个 TLS/mTLS 测试
- clippy 告警清零（5 个 crate，11 处）：之前修复引入的嵌套 if / unused_mut / map_or 告警，全部折叠为 let-chain 或等价形式（ecat-cli 5、ecat-auth 2、ecat-events 1、ecat-data-questdb 1、ecat-circuit-breaker 2）

### Docs
- README×2 版本号同步 v2.3.5；docs/alipay.png、docs/weixinpay.png 底部增加 44px 边界并加水印 https://erik.xyz（已验证不遮挡二维码）
- docs/ecosystem-plan-v3.md 更新；Helm Chart appVersion 同步 2.3.5
- 新增团队协作设计（docs/superpowers/specs/2026-08-14-team-design.md）与建队实施计划（docs/superpowers/plans/2026-08-14-team-setup.md）

## [2.3.3] — 2026-08-07

### Added
- mTLS 接入 transport：`HttpServer::tls` / `GrpcServer::tls` 真正生效（tokio-rustls / tonic rustls，支持 CA 校验与强制客户端证书），附自签证书握手测试
- `ecat-cli` proto 子命令真实实现：`proto add` 创建 proto 文件；`proto client/server` 生成 tonic-build `build.rs` 并自动补齐 Cargo.toml 依赖
- `ecat run --watch`：unix 下按进程组终止服务（libc::kill），修复服务二进制成孤儿占端口
- `ecat upgrade`：真实批量升级 ecat-* 依赖版本（改写 Cargo.toml 版本要求 + cargo update）
- `ecat new` 模板：ecat-* 依赖版本与当前版本一致（原硬编码 1.0）
- `ecat-testing` MockServer：真实 axum mock（set_response / received_requests），不再仅翻转布尔标志
- Dockerfile：CMD 改为运行示例服务（helloworld），新增 .dockerignore

### Fixed
- `ecat` App::run()：已有 tracing subscriber 时跳过 `ecat_logging::init()`，修复与 ecat-tracing / ecat-tracing-otlp 的 init 冲突
- `ecat-tracing`：inject/extract 头名统一为 `x-ecat-trace-id`（与 ecat-metadata 一致），trace_id 改用 uuid 生成，TracingLayer span 注入 trace_id
- `ecat-circuit-breaker`：half-open 探活成功后清空滑动窗口，修复闭环后旧失败率立刻再次触发 open
- `ecat-transport-ws`：实现 stop()（关闭信号 + 等待结束），修复 App 关闭时挂起
- `ecat-middleware` 限流：内存/Redis store 放行语义统一（`>=` → `>`）；超限响应状态码 429
- `ecat-security`：攻击拦截响应按 `to_http_status` 映射（403）
- `ecat-auth` OAuth2：introspect 结果按 cache_ttl 缓存，不再每请求打 introspection
- `ecat-encoding` ProtoCodec：真实 prost encode/decode（原恒返回 Err）
- `ecat-transport`：删除无引用的 Request/Response/Context 死代码
- `ecat-data-redis`：Cache 补齐 increment（INCRBY）/ ttl（TTL）/ multi_get（MGET）
- `ecat-registry-etcd`：注册后后台 keepalive 续约（lease_ttl/3 周期），修复 30s 注册自动失效；deregister 取消续约
- `ecat-registry-consul`：register 附带 HTTP 健康检查（/health，10s 间隔）；discover 路径参数 URL 编码
- `ecat-data-influxdb` / `ecat-data-questdb`：query 增加 HTTP 状态码检查，错误不再静默吞掉
- `ecat-data-nebulagraph`：params 非空返回明确错误（不再静默丢弃）
- `ecat-data-tdengine` / `ecat-data-arangodb`：URL 路径段 percent-encoding
- `ecat-events`：remote 模式真实订阅——后台消费循环按事件类型分发到本地 handler（无回环重复）
- `ecat-graphql`：轻量解析器重写（嵌套字段/括号配对/字符串字面量/指令跳过），失败返回明确错误
- `ecat-bench`：修复请求数整除截断与空样本 p50/p99 越界 panic

### Docs
- README×2 同步 v2.3.3；许可证统一 Apache-2.0（与全部 Cargo.toml 一致）
- README 中间件示例修复（补 CircuitBreakerLayer / SecurityLayer 导入、JWT 密钥 ≥32 字节）
- 数据库表：Memcached 标注 ⚠️ 内存实现（非生产）
- 项目结构树补齐 6 个数据后端 crate
- CLI 快速开始对齐 proto/ 目录实际行为
- Helm `appVersion` 同步 2.3.3
- 支付码图片底部边界扩展并添加水印 https://erik.xyz

## [2.3.2] — 2026-08-07

### Fixed
- `ecat-mq` InMemoryMq：`poll_recv` 改用 `Arc<Notify>` 唤醒（`OwnedNotified`），修复空队列时的忙等自旋
- `ecat-middleware` 限流：默认 key 优先取 `ConnectInfo` 客户端地址，不再信任可伪造的转发头
- `ecat-transport-http`：用户 router 与内置 `/metrics` 路径冲突时捕获 panic 并降级为用户路由（原直接 panic）
- `ecat-data-sqlx`：Blob/BYTEA 列以 base64 字符串返回（原静默变 Null）；NaN/Inf 浮点转为字符串；Any 驱动不支持时间类型，fetch 时报错而非静默（调用方需 CAST 成文本）
- `ecat-data-clickhouse`：`write` 按 measurement 分组改为引用传递，消除全量点克隆
- `ecat-config-remote`：watch 首帧强制推送（兼容缺 X-Consul-Index 服务器）；缺 index 时 1s 退避防紧循环；阻塞查询响应缺失 X-Consul-Index 视为错误
- `ecat-registry-consul`：discover 支持 IPv6 地址（方括号）与 `https` service tag 自动切换 scheme

## [2.3.1] — 2026-08-06

### Fixed
- 端口绑定规范化：`HttpServer` 空 host 统一为 `0.0.0.0`，示例/文档/CLI 模板的监听地址从 `:8000` 改为 `0.0.0.0:8000`（修复无 IPv6 环境启动失败）
- 全部 HTTP 数据库适配器（ES/OpenSearch/ClickHouse/InfluxDB/IoTDB/QuestDB/TDengine/Neo4j/NebulaGraph/ArangoDB）与 TLS 客户端统一设置 connect/timeout，修复请求永久悬挂
- `ecat-data-memcached` 标记为内存实现并明确文档警告，禁止生产误用（静默数据丢失风险）
- TDengine 写入 SQL 拼接转义标识符与字符串值（`"`/`\`），修复注入逃逸
- 限流修复：`key_fn` 支持按请求取客户端 key；Redis 限流区分存储错误（fail-open）；内存桶定期清理防止无界增长
- JWT 最小密钥长度校验（≥32 字节随机密钥）与错误泛化；OAuth2 客户端复用、设置超时并强制 HTTPS
- Redis 凭据改为 `ConnectionInfo` 单独传参，错误消息不再泄露口令；锁 TTL 溢出统一钳制
- Elasticsearch `search`/`delete` 补充 HTTP 状态码检查；index/id 路径 URL 编码（IDOR）
- etcd deregister 修正为按完整注册键删除，修复实例退出后注册信息残留
- GitHub Actions CI 增加 `protobuf-compiler` 安装，与 GitLab CI 对齐（修复 protoc 缺失必然失败）
- Dockerfile 修复：拷贝实际 `ecat` 二进制（原 `ecat-app` 不存在）、安装 curl 以支持 HEALTHCHECK、builder 镜像升至 1.85（edition 2024）
- 其他：Helm appVersion 更新为 2.3.0；配置示例默认口令全部注释化；consul 注册端口从端点解析、discover 版本不再硬编码；MQ `from_config` 签名统一为 async；11 处 Cargo.toml 依赖收敛至 `workspace.dependencies`；`ecat new` 增加 crate 名校验（防路径穿越与注入）；README.en.md 同步至 v2.3.0

## [2.3.0] — 2026-08-06

### Added
- `ecat-mq-kafka` 真 Kafka 实现（rdkafka，替换内存存根）
- 消息后端：`ecat-mq-rabbitmq`（lapin）、`ecat-mq-mqtt`（rumqttc）、`ecat-mq-nats`（async-nats）
- 数据后端：`ecat-data-mongodb`（DocumentClient）、`ecat-data-s3`（StorageClient，rust-s3）、`ecat-data-tdengine`（REST 时序）
- `ecat-lock` 分布式锁 trait + `ecat-data-redis` 的 `RedisLock`（SET NX PX + token 校验）
- `ecat-scheduler` tokio 定时任务调度（every / once）
- `ecat-tracing-otlp` OpenTelemetry OTLP/gRPC 追踪导出
- `ecat-data` trait 扩展：`DocumentClient`、`StorageClient`；`Cache::increment/ttl/multi_get`、`SearchClient::bulk_index/update`、`TsdbClient::delete` 加法默认方法
- `ecat-middleware` 限流后端抽象（`RateLimitStore`）+ `RedisRateLimitStore`（可选 feature）
- CLI：`--version`、`upgrade`（批量更新 ecat-* 依赖）、`run --watch`（notify 文件监听 + 500ms 防抖重启）
- `.gitlab-ci.yml`（镜像 GitHub Actions CI）

### Changed
- Workspace 扩展至 55 crates
- 数据库后端增至 18 个（+MongoDB、S3、TDengine）

## [2.1.8] — 2026-08-01

### Added
- Per-crate `license.workspace` and `description` metadata for crates.io publishing
- Workspace `repository` and `documentation` URLs
- `.gitignore` for Rust project conventions

### Changed
- `EncryptedSource` → `ObfuscatedSource` (honest naming: XOR is obfuscation, not encryption)
- Config prefix `enc:` → `obfs:`
- All `from_config()` methods return `Result` instead of panicking on TLS errors
- `RdbmsError` gains `Config` variant
- `execute_with`/`query_with` default impls return error instead of silently dropping params
- QuestDB client: GET → POST for SQL execution
- Redis TTL: `set_ex` → `pset_ex` for sub-second precision
- `ecat-data-memcached`: `std::sync::Mutex` → `tokio::sync::Mutex`
- `ecat-registry-etcd`: hand-rolled base64 → `base64` crate
- `ecat-client`: `RandomBalancer` uses `RandomState` instead of `Instant::now()` hash
- `ecat-client`: `StaticResolver::add_service` uses `blocking_write` instead of `try_write`

### Fixed
- `ecat-versioning` header-based routing now actually validates version headers
- Credential URL encoding in `connect_with_auth` methods
- Missing `json` feature for reqwest in `ecat-data-influxdb` and `ecat-data-clickhouse`
- Content-Type headers on HTTP requests (InfluxDB, ClickHouse, IoTDB)
- Removed `#[allow(dead_code)]` annotations via field renaming

### Split
- `ecat-auth` (540 lines) → `claims.rs` + `jwt.rs` + `apikey.rs` + `oauth2.rs` + `helpers.rs` + `lib.rs`

## [2.1.7] — 2026-07-29

### Added
- 11 new database backends: ArangoDB, ClickHouse, Elasticsearch, InfluxDB, IoTDB,
  Memcached, NebulaGraph, Neo4j, OpenSearch, QuestDB, Redis
- `ecat-tls` crate for shared TLS configuration
- `ecat-transport-ws` WebSocket server
- `ecat-versioning` API version routing
- `ecat-deploy` Docker/K8s/Helm deployment templates
- `ecat-registry-etcd` backend
- `ecat-mq-kafka` backend

### Changed
- All data backend configs include optional TLS fields
- `ecat-data` trait system: RdbmsClient, Cache, GraphClient, SearchClient, TsdbClient
