# Ecat 数据层横向扩展

> 状态：`12.0.1`（当前版本）。本页描述 7.2.0 新增、7.2.1 加固、默认关闭的数据层能力。
> 兼容性约束：既有 `SqlExecutor` / `RdbmsClient` / `Cache` / `Entity` / `Dialect` 与配置字段不变；
> 新能力通过新 crate 和 feature 接入，不改变单机默认行为。

![Ecat 数据层横向扩展架构](data-layer-scaleout.svg)

## 能力与开关

| 能力 | Crate | Feature / 入口 | 默认 |
|---|---|---|---|
| 分库分表、scatter、Snowflake、outbox、迁移、跨分片 XA 辅助 | `ecat-data-sharding` | `health` / `consul` / `etcd` / `migrate` / `2pc` | 关 |
| 冷热分层、ClickHouse/S3 sink、跨边界查询、CLI | `ecat-data-tiering` | `clickhouse` / `s3` / `health` / `cli` | 关 |
| Saga 引擎 | `ecat-saga` | 独立 crate | 可选依赖 |
| opt-in XA 2PC | `ecat-data-2pc` | `sqlx`（默认开，仅 MySQL/PostgreSQL） | 默认关（聚合 crate `2pc`） |
| 后台 worker 生命周期 | `ecat` | `worker` | 关 |
| 共享 Redis cache+lock 池 | `ecat-data-redis` | 恒可用 | 旧构造器仍走单连接 |
| Redis 缓存穿透/击穿/雪崩防护 | `ecat-data-redis` | `CacheProtection`（可选 `DistributedLock`） | 恒可用 |
| 规划中（未实现）：Flink 直写 Doris / Flink + Paimon + Doris | `ecat-data-flink` / `ecat-data-sqlx` | 计划 feature `jobs` / `doris` / `paimon`（聚合 `flink-doris` / `flink-paimon-doris`） | 关 |

聚合 crate 的对应 feature：`sharding` / `tiering` / `saga` / `"2pc"` / `worker`。
MySQL 版本目标为 8.4 LTS / 9.x；8.0 仅保留兼容分支。

## 1. 分库分表

### 1.1 拓扑

```yaml
sharding:
  mode: proxy            # proxy: ShardingSphere-Proxy 决定路由；client: e-cat 直连分片
  catalog:
    tables:
      - name: orders
        key: user_id
        pk: id
        algorithm:
          hash_mod: { shards: 4 }
        shards:
          - { name: s0 }
          - { name: s1 }
          - { name: s2 }
          - { name: s3 }
```

`proxy` 模式禁止每个分片自带 `url`；`client` 模式要求每个分片有 `url`。
`ShardCatalog::validate` 校验表名/键/主键、分片数量、端点唯一性与区间边界。
哈希算法必须与代理配置逐字节一致；不可移植的 Java `hashCode` 等算法不能假设天然一致。

`client` 模式可为每个分片指定物理表名 `physical_table`（单段 `table` 或两段
`schema.table`，默认即逻辑表名），用于同库分表 / 分库分表；`proxy` 模式禁止覆盖。
`ShardCatalog::validate` 校验标识符安全（只允许 ASCII 字母/数字/下划线，首字符不能是数字）。

```yaml
sharding:
  mode: client
  catalog:
    tables:
      - name: orders
        key: user_id
        pk: id
        algorithm: { hash_mod: { shards: 2 } }
        shards:
          - { name: s0, url: "mysql://user:pass@127.0.0.1:3306/app0", physical_table: orders_0 }
          - { name: s1, url: "mysql://user:pass@127.0.0.1:3306/app1", physical_table: orders_1 }
```

启用物理表覆盖后，`KeyedClient` 的六个执行方法、`transaction()` 中的语句、`scatter`
（按分片分别改写）与 `DualWrite` 都会把 SQL 中等于逻辑表名的标识符替换为该分片的
物理表名；未设置覆盖时 SQL 原样透传。改写器是词法级（跳过字符串/注释，识别引号与
`schema.table`），不是完整 SQL 解析器，详见「已知限制」。迁移执行器对任何
`physical_table` 覆盖 fail closed（返回配置错误）。

### 1.2 按请求绑定分片

```rust
let keyed = router.for_key("orders", &json!(42))?;
// 六个方法（execute/query/execute_with/query_with/dialect/transaction）都走同一分片
let rows = keyed.query("SELECT * FROM orders WHERE user_id = 42").await?;
let tx = keyed.transaction().await?;
```

没有分片键就报错，不猜默认分片。跨分片读取必须显式使用 `scatter`：

```rust
let rows = router.scatter(&ScatterRequest {
    table: "orders".into(),
    sql: "SELECT * FROM orders WHERE status = ?".into(),
    params: vec![json!("paid")],
    order_by: "id".into(),
    limit: 100,
    offset: 0,
    timeout: Duration::from_secs(5),
    max_concurrency: 8,
}).await?;
```

`scatter` 任一分片失败或总超时即整体报错；排序、按主键去重与分页在内存中完成；
若启用 `physical_table`，发往每个分片的 SQL 会先改写为该分片的物理表名。
`Snowflake` 生成全局 ID；`outbox` 存储与 relay 负责跨分片事件的幂等投递。

### 1.3 迁移 / 扩缩容

```rust
let plan = ShardPlan::diff(&old_catalog, &new_catalog)?;
let migrator = ShardMigrator::new(plan, clients, state_db, old_catalog, new_catalog)?
    .with_chunk_size(1000);

migrator.backfill().await?;   // 主键游标、幂等 upsert、可断点续跑
migrator.verify().await?;     // 源/目标行数 + XOR checksum；不一致不切流
migrator.cutover(&router, new_catalog.clone()).await?;
// 出问题时：
migrator.rollback(&router).await?; // 只切回旧拓扑，旧分片保留

// hash 重分片期间由调用方双写（切流前：旧为主、新为镜像）。
// 新拓扑使用不同客户端：显式 assume_distinct()，SQL 必须幂等/可重放；
// 该调用假定每个同名分片都已真正重建，未变化的分片必须复用客户端 Arc，或改用 assume_same()。
let dual = DualWrite::before_cutover(&old_router, &new_router).assume_distinct();
dual.for_key("orders", &json!(id))?
    .execute_with(
        "UPDATE orders SET status = ? WHERE id = ?",
        &[json!("paid"), json!(id)],
    )
    .await?;
```

- hash 变更按全表复制并逐行按新拓扑路由；range 变更按区间搬移。
- 回填/校验/切流前会检查源表结构（MySQL/PostgreSQL 用 `information_schema`，SQLite 用
  `pragma_table_info`）；只拆分两段 `schema.table` / `db.table`，三段 `db.schema.table`
  与含点的引号标识符不支持，直接 fail closed，不做拆名。BLOB/BYTEA 等二进制列直接报错，
  绝不把 base64 文本写进目标表。
- hash 重分片期间用 `DualWrite`：切流前 `before_cutover(&old_router, &new_router)`（旧为主、
  新为镜像），切流后 `after_cutover(&new_router, &old_router)`（新为主、旧为镜像，便于
  `rollback`）。物理同一性只认底层客户端的同一 `Arc`；URL 与分片名都不是证据，分片名
  只用于错误信息。客户端不同时，无论分片名是否相同，默认都报错，调用方必须显式选择：
  `assume_distinct()` 两边都写（要求 SQL 幂等/可重放；须确认每个同名分片确实已重建，
  未变化的分片复用客户端 `Arc` 或改用 `assume_same()`），`assume_same()` 只写主拓扑
  （显式断言两侧是同一物理目标）。镜像写失败返回 `dual-write mirror failed`，此时主写
  已提交：不要用 `DualWriteClient` 重试（会重复主写），应通过 `mirror_client()` 重放同一
  语句；切流前务必用 `verify()` 对账，主写与镜像写之间的崩溃窗口仍然存在。`after_cutover`
  后若在主写与镜像写之间崩溃，旧（回滚）拓扑可能落后；依赖回滚前必须对账两侧。
- 状态表 `shard_migration_jobs` 记录 phase/cursor/rows/checksum；迁移可用 `FencedLock` 保证单执行。
- 回滚后再次迁移会重新进入回填/校验流程。
- 迁移执行器不支持 `physical_table` 覆盖：old/new catalog 任一分片设置了物理表名即返回
  `ShardError::Config`。
- B 阶段直接使用 ShardingSphere-Scaling；本执行器覆盖 A 阶段。

## 2. 冷热分层

### 2.1 配置

```yaml
tiering:
  enabled: true
  hot_days: 180
  partition_months: 1
  batch_size: 1000
  verify_sample: 0.01
  tables:
    - name: events
      time_col: ts
      id_col: id
      retention_days: 365
      target: clickhouse   # 或 s3
```

热层本期为 MySQL（`RANGE COLUMNS` 分区）；冷层为 ClickHouse（可查询）或 S3/MinIO
（恢复/审计）。ClickHouse 与 S3 的 sink 都实现 `ColdSink`：

```rust
pub trait ColdSink {
    async fn write_chunk(&self, table: &str, partition: &str, chunk: u64, rows: &[Row]) -> Result<String, TieringError>;
    async fn verify_chunk(&self, table: &str, partition: &str, chunk: u64, checksum: &str) -> Result<bool, TieringError>;
    async fn health_check(&self) -> Result<(), TieringError>;
}
```

### 2.2 跨边界查询

```rust
let query = TieredQuery::new(hot_db, cold_query, vec![TieredTable {
    name: "events".into(),
    time_col: "ts".into(),
    id_col: "id".into(),
    hot_days: 180,
}]);
let page = query.query_range("events", from, to, &[], 100, 0).await?;
```

全热只查 MySQL，全冷只查冷层；跨边界两侧各下推 `limit + offset`，按主键合并去重再分页。
ClickHouse 冷读适配器为 `ClickhouseColdQuery`；`ClickhouseClient` 无参数绑定，因此只接受
由表元数据与时间区间构造的 SQL，非空 `params` 直接拒绝（不静默忽略）。

### 2.3 CLI 与 readiness

```bash
# 配置文件需包含顶层 database: 与 tiering:
ecat-tier plan   --config app.yaml
ecat-tier run    --config app.yaml --dry-run
ecat-tier verify --config app.yaml
# restore 保持显式：先把冷数据装入 staging，再调用 prepare_staging + restore_partition
ecat-tier restore --config app.yaml
```

`run` 与 `verify` 需要 `cli` feature；冷后端连接通过环境变量提供：
`ECAT_CLICKHOUSE_URL` / `ECAT_CLICKHOUSE_DATABASE`，
`ECAT_CLICKHOUSE_USERNAME` / `ECAT_CLICKHOUSE_PASSWORD`（必须同时设置才启用 Basic Auth；
空值视为未设置，只设置一个非空值会报配置错误，不会退化为匿名连接），
`ECAT_S3_ENDPOINT` / `ECAT_S3_REGION` / `ECAT_S3_ACCESS_KEY` /
`ECAT_S3_SECRET_KEY` / `ECAT_S3_BUCKET` / `ECAT_S3_PREFIX`。

`TieringHealthCheck::with_archive_lag(store, max_lag)` 在冷层可达性之外检查状态表最新
`updated_at`；没有状态行视为尚无归档历史。`probe_timeout` 分别约束冷层探针与归档滞后
状态查询（各段独立预算，最坏约 2×），任一段超预算即不健康，避免 `/ready` 被挂起的协调库拖住。

## 3. 分布式原语

### 3.1 Fencing lock

```rust
let guard = lock.acquire_fenced("migration:orders", ttl).await?
    .ok_or_else(|| LockError::Other("另一个执行者持有锁".into()))?;
// 资源侧记录已见的最大 fence，拒绝更小的写入
assert!(lock.validate_fence("migration:orders", guard.fence).await?);
lock.release("migration:orders", &guard.token).await?;
```

获取失败也会递增 fence（保持单调）；因此迁移的排他性依赖 `renew` 的 token 校验，
`validate_fence` 用于资源侧的 max-seen 检查，而不是“当前是否仍持锁”的唯一判据。

### 3.2 Saga

```rust
let saga = Saga::new(vec![step_a, step_b, step_c], store)
    .with_lease_timeout(Duration::from_secs(60));
saga.run("order-42", ctx).await?;       // 失败：逆序补偿
saga.resume("order-42").await?;         // 从持久化 current_step 续跑
```

步骤/补偿必须幂等；`SagaContext` 带 `idempotency_key`；状态存 `saga_instances` /
`saga_steps`。执行权由 owner 租约 + 版本 CAS 保护：`run`/`resume` 认领后后台按
`lease_timeout / 3` 周期调用 `SagaStateStore::renew_claim` 续租（只刷新 `updated_at`，
不推进 `version`；默认租约 300s，`with_lease_timeout(0)` 禁用续租），执行结束、报错或
被取消时自动停止心跳；续租失败或失去所有权会记录告警并停止续租。并发 `run`/`resume`
在租约有效期内返回 `Conflict`。补偿失败保持 `Compensating` 并可再次 `resume()` 重试；
旧版本写入的 `Failed` 状态同样按补偿重试处理。

### 3.3 opt-in XA 2PC（仅 MySQL/PostgreSQL）

```rust
let coordinator = TwoPhaseCoordinator::new(coordinator_db, participants)
    .with_fence(lock, "2pc:recovery", Duration::from_secs(60));
let tx = coordinator.begin(&[("orders", orders_xa), ("stock", stock_xa)]).await?;
tx.execute("orders", "INSERT INTO orders ...", &[json!(42)]).await?;
tx.commit().await?;                      // END -> PREPARE all -> decision -> COMMIT all
```

- 协调日志 `distributed_tx(id, status, participants, decision, created_at)`。
- 任一 prepare 失败全部回滚；恢复扫描 `started` / `prepared` / `committing` / `rolling_back`。
- 恢复只对 `prepared` / `committing` 按 participant `xa_recover` 的 in-doubt 列表交叉核对：
  XID 不在列表视为已解决（不重发 COMMIT/ROLLBACK）；`rolling_back` / `started` 一律按日志
  重放（列表看不到 END 但未 PREPARE 的 active 分支）。`xa_recover` 失败则回退日志重放并保留重试。
- 恢复只应在启动时、开始接受 2PC 工作之前调用（或确认本进程没有 active 2PC 事务）；
  不要在服务进程中周期调用，否则会回滚本进程活跃的 `started` 分支。崩溃进程的 active
  分支随固定连接断开由数据库回滚，因此 `started` 行只对已停止的进程有意义。
- XA 生命周期固定在一条物理连接上；每个 participant 的 pool 必须固定到持有其分支的
  单台服务器，不要在 XA participant 前放负载均衡代理，除非它保证 XA RECOVER 与
  prepared XID 的会话/服务器亲和性；协调器数据库是单点，生产需外部 HA。
- 协调器在 `begin` 期间为日志行发送心跳租约（默认 60s，可 `with_lease_timeout`），
  `recover()` 跳过租约未过期的行；`DistributedTx` 被 Drop 或 commit/rollback future
  被取消时尽力清理（尚无提交决定则回滚，已有提交决定则释放固定连接交给恢复）。
- 2PC 不会被 `KeyedClient` / `scatter` 自动调用；`ecat-data-sharding` 的 `2pc` feature
  提供显式跨分片辅助，按分片键只为命中的去重分片开启分支并应用物理表改写：

```rust
// participants: 键 = 分片名，值 = 连接到该分片同一 DB 的 XA 参与者（需已注册进 coordinator）
let tx = router
    .begin_xa(&coordinator, &participants, "orders", &[json!(42), json!(43)])
    .await?;
tx.execute_for_key("orders", &json!(42),
    "UPDATE orders SET status = ? WHERE id = ?", &[json!("paid"), json!(42)]).await?;
tx.commit().await?; // 或 tx.rollback().await?
```

  前置：仅 MySQL/PostgreSQL；每个分片的参与者可用 `SqlxXaParticipant::new(&SqlxClient)`
  构造；协调日志库 `distributed_tx` 可与业务分片分离；`execute_for_key` 只支持单条写语句。

### 3.4 共享 Redis 池与远程拓扑

```rust
let cfg: RedisPoolConfig = serde_json::from_value(json!({
    "url": "redis://localhost:6379",
    "max_size": 16
}))?;
let pool = RedisPool::connect(cfg).await?;
let cache = pool.cache();   // 与 lock 共享 Arc<Pool>
let lock = pool.lock();
```

旧 `connect` / `from_config` 仍走单条多路复用连接。
远程拓扑用 `ConsulTopologySource` / `EtcdTopologySource` 的 `load/watch`；启动无拓扑
fail-closed，后续坏 JSON 保留最后已知拓扑。

### 3.5 后台 worker

```rust
App::builder()
    .background_worker(|mut shutdown| async move {
        archive_job.run_until(&mut shutdown).await.ok();
    })
    .build()?
    .run().await?;
```

`on_start` 启动任务，`on_stop` 先发停机信号再等待退出；worker future 自己负责单次运行预算。
需要提前停机时可改用 `background_worker_with_handle`，它返回 `(Self, WorkerHandle)`，
调用方可用 `handle.shutdown()` / `handle.wait().await` 主动触发并等待退出（幂等）。

## 4. 缓存防护与请求幂等

### 4.1 Redis 缓存穿透 / 击穿 / 雪崩防护（ecat-data-redis）

```rust
use ecat_data_redis::{CacheProtection, ProtectConfig, RedisLock};

let lock = RedisLock::connect("redis://127.0.0.1:6379").await?;
let protected = CacheProtection::new(cache, ProtectConfig::default())
    .with_lock(Arc::new(lock)); // 任意 DistributedLock；RedisLock 已实现
let value = protected
    .get_or_load("user:42", Duration::from_secs(300), || async {
        // 回源；Ok(None) 表示数据不存在
        Ok(Some(b"payload".to_vec()))
    })
    .await?;
```

- 穿透：loader 返回 `Ok(None)` 时把负缓存写入独立前缀键 `NULL_KEY_PREFIX`（`null_ttl`，
  默认 30s；0 关闭负缓存），后续命中直接返回 `Ok(None)`；`CacheProtection` 拒绝与该前缀
  冲突的用户 key。`BloomFilter` 提供无依赖的存在性过滤器（单进程、由调用方在回源后维护）。
- 击穿：同进程同键并发未命中通过 singleflight 合并为一次 loader 调用；配置
  `.with_lock(...)` 后跨进程用 Redis `SET NX PX` 互斥重建，拿锁后再次检查缓存，等锁
  超时或锁后端报错时降级为直接回源（保证活性）。锁在成功、失败与取消时释放（取消时
  的异步释放需要 Tokio runtime，否则依赖锁 TTL 过期）。
- 雪崩：`jitter_ttl(key, ttl, ratio)` 基于 key+时间做 splitmix64 确定性抖动，结果落在
  `[ttl*(1-ratio), ttl]`，也可直接用于普通 `Cache::set`。
- 正值按原 key、原始字节写入（无额外信封），与普通 `Cache` 读取兼容；loader 错误不写
  缓存并传播给同键等待者。

### 4.2 HTTP 请求幂等（ecat-middleware）

```rust
use std::sync::Arc;
use std::time::Duration;
use ecat_middleware::IdempotencyLayer;

// 默认：Idempotency-Key 头、POST/PUT/PATCH/DELETE、完成 TTL 24h、占位租约 30s、响应体上限 1 MiB
let layer = IdempotencyLayer::new()
    .with_completed_ttl(Duration::from_secs(3600))
    .with_lease_ttl(Duration::from_secs(15));
// Redis 存储（feature "redis"）：
// IdempotencyLayer::new().with_store(Arc::new(RedisIdempotencyStore::connect(url).await?))
let app = Router::new().route("/orders", post(create_order)).layer(layer);
```

- 首个带 key 的请求原子认领（owner token + 请求指纹），执行内层后保存状态码、安全
  响应头与响应体；重复请求在完成后重放相同响应并带 `Idempotency-Replayed: true`。
- 首个请求仍在执行时重复请求返回 `409 Conflict` + `Retry-After`；同 key 不同指纹
  （`method path?query`）返回 `409`；响应体超过 `max_body_bytes` 时不缓存并释放占位。
- 请求 future 被取消或 panic 时 Drop 守卫释放占位；陈旧占位可在租约过期后被原子接管，
  原持有者迟到的 complete/release 因 owner token 不匹配而失败。
- 内存存储带上限与过期清理；Redis 存储（`redis` feature）使用 Lua 原子脚本，命令
  2s 超时，失败 fail-closed。

## 5. MySQL 8.4 / 9 与兼容性

- 复制状态用 `SHOW REPLICA STATUS`；`SHOW BINARY LOG STATUS` 取代 8.0 的 `SHOW MASTER STATUS`。
- 认证仅使用 `caching_sha2_password`；9.x 已移除 `mysql_native_password`，不得用它绕过连接失败。
- `RANGE COLUMNS` 分区语法未变；首次分区转换的算法/锁级别需在 8.4/9 实测。
- 分片代理认证、TLS、Helm/compose、真实 XA/冷层/备份演练仍属于 live gate，未在离线测试中声称通过。

## 6. 已知限制

- 迁移执行器只搬移标量列：回填/校验/切流前发现 BLOB/BYTEA 等二进制列即拒绝。SQLite
  只能按声明类型判断，声明为非 BLOB affinity 的列里若实际存了 blob 值仍可能漏检。
- 迁移预检只支持不带引号的单段表名或两段 `schema.table` / `db.table`；三段
  `db.schema.table` 与含点的引号标识符直接 fail closed，不尝试拆名。
- `DualWrite` 只镜像单条写语句；主写与镜像写不在同一事务内。镜像失败时主写已提交，
  调用方须通过 `mirror_client()` 重放（不能重试 `DualWriteClient`）；`transaction()` 只在
  主拓扑执行，跨库事务内的双写需调用方自行拆分。
- `rollback` 只恢复路由并保留旧分片，不做反向数据搬移。
- 2PC 协调器数据库单点。恢复只应在启动时/接受 2PC 工作前调用（或本进程没有 active
  2PC 事务时），不要周期调用：否则会把本进程活跃的 `started` 分支按日志回滚；崩溃进程的
  active 分支随连接断开由数据库回滚。`xa_recover` 交叉核对只覆盖 `prepared`/`committing`，
  `rolling_back`/`started` 一律重放。每个 participant 的 pool 必须固定到持有其分支的
  单台服务器，XA participant 前不要放负载均衡代理，除非保证 XA RECOVER 与 prepared XID
  的会话/服务器亲和性；否则交叉核对的空列表结论不可信。2PC 还假设同一协调库同一时刻
  只有一个写入者：恢复不得与另一个仍持有活跃分支的进程并发，fence 只串行化恢复者，
  不串行化活跃事务；多实例部署需外部 leader/owner 租约。
- 物理表名改写器是词法级而非完整 SQL 解析器：只替换与逻辑表名逐字节相等（区分大小写）的
  标识符，与逻辑表同名的列/别名/函数也会被改写；不识别 `#` 注释与 MySQL 非 ANSI 双引号
  字符串；未闭合的引号/注释 fail closed。迁移执行器对物理表覆盖 fail closed；事务内
  `execute_then_query` 的第二条语句若改写失败，第一条已经执行，调用方必须回滚。
- 缓存防护（ecat-data-redis）：跨进程锁获取失败/超时或锁后端报错时降级为直接回源，可能
  重复回源；Drop 时的异步释放依赖 Tokio runtime，否则等待锁 TTL（上限 60s）过期；
  `BloomFilter` 为单进程内存结构，需调用方自行与数据源保持同步；负缓存键以 NUL 开头
  的保留前缀隔离。
- HTTP 幂等（ecat-middleware）：请求指纹仅含 `method + path?query`，不对请求 body 做哈希
  （为保持流式请求不缓冲），同 key 不同 body 不会被识别；只缓存不超过 `max_body_bytes`
  的响应体，超出时流式透传且不缓存；仅保存 UTF-8 响应头；Redis 存储的 Lua 脚本只用
  单元/伪 RESP 测试，未在真实 Redis 上演练。
- 事务超时语义（ecat-data / ecat-data-sqlx / ecat-data-mssql）：事务内语句超时会立即
  丢弃底层事务并标记 poisoned，后续语句与 commit/rollback 均返回错误（绝不再返回 `Ok`）；
  `commit().await` 中途被取消时服务端提交结果本质不可知，无法由 wrapper 消解。
- Saga 租约（ecat-saga）：心跳按 `lease_timeout / 3` 续租，补偿路径由同一守卫覆盖
  （无独立阻塞补偿测试）；租约测试使用真实短时长（100/80ms 级）而非暂停时钟。
- `ecat-tier` 的 ClickHouse 认证仅支持 Basic Auth；用户名/密码必须成对设置（空值视为
  未设置），只设置一个非空值会直接报配置错误。

## 7. 规划中：大数据读写模式（尚未实现）

> 仅为设计与实现计划，尚未在 crate 中提供实现。

- **模式 A：Flink 直写 Doris**：适合实时看板、高并发 OLAP，数据以聚合/宽表为主、热保留
  7–30 天、下游主要是 Doris/BI。
- **模式 B：Flink + Paimon + Doris**：适合原始明细长期留存/回放/回算、多引擎共享，或
  Paimon 作为单一事实源、Doris 作为热服务层。
- 计划全部通过默认关闭的 feature 提供：`ecat-data-flink` 的 `jobs` / `doris` / `paimon`，
  聚合 crate 的 `flink-doris` / `flink-paimon-doris`。
- 详见[设计稿](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)与
  [实现计划](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)。

## 相关文档

- [大数据读写设计（规划中）](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)
- [大数据读写实现计划（规划中）](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)
- [API 参考](api.md)
- [数据库配置教程](database-config-tutorial.md)
