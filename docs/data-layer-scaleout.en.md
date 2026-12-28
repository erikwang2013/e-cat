# Ecat data-layer scale-out

> Status: `12.0.1` (current). This page describes additive, default-off data-layer
> capabilities introduced in 7.2.0 and hardened in 7.2.1. Existing `SqlExecutor` / `RdbmsClient` / `Cache` / `Entity` /
> `Dialect` APIs and config fields are unchanged; new behavior ships in new crates and features.

![Ecat data-layer scale-out architecture](data-layer-scaleout.svg)

## Capabilities and switches

| Capability | Crate | Feature / entry point | Default |
|---|---|---|---|
| Sharding, scatter, Snowflake, outbox, migration, cross-shard XA helper | `ecat-data-sharding` | `health` / `consul` / `etcd` / `migrate` / `2pc` | off |
| Hot/cold tiering, ClickHouse/S3 sinks, cross-boundary query, CLI | `ecat-data-tiering` | `clickhouse` / `s3` / `health` / `cli` | off |
| Saga engine | `ecat-saga` | standalone crate | opt-in |
| opt-in XA 2PC | `ecat-data-2pc` | `sqlx` (default on, MySQL/PostgreSQL only) | off in the facade (`2pc`) |
| Background worker lifecycle | `ecat` | `worker` | off |
| Shared Redis cache+lock pool | `ecat-data-redis` | always available | old constructors stay single-connection |
| Redis cache penetration/breakdown/avalanche protection | `ecat-data-redis` | `CacheProtection` (optional `DistributedLock`) | always available |
| Planned (not implemented): Flink direct-to-Doris / Flink + Paimon + Doris | `ecat-data-flink` / `ecat-data-sqlx` | planned features `jobs` / `doris` / `paimon` (facade `flink-doris` / `flink-paimon-doris`) | off |

Facade features: `sharding` / `tiering` / `saga` / `"2pc"` / `worker`.
The target MySQL line is 8.4 LTS / 9.x; 8.0 support is compatibility-only.

## 1. Sharding

### 1.1 Topology

```yaml
sharding:
  mode: proxy            # proxy: ShardingSphere-Proxy routes; client: e-cat connects directly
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

`proxy` forbids per-shard `url`; `client` requires one. The hash algorithm must match the
proxy configuration byte-for-byte; non-portable Java `hashCode` algorithms are not assumed
to agree. `ShardCatalog::validate` checks names, key/pk, shard count, duplicate endpoints,
and range boundaries.

In `client` mode each shard may declare a physical table name `physical_table` (one-part
`table` or two-part `schema.table`, defaulting to the logical table name) for same-database
table sharding; `proxy` mode forbids the override. `ShardCatalog::validate` enforces safe
identifiers (ASCII letters/digits/underscore, not starting with a digit).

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

With a physical-table override, the six `KeyedClient` methods, statements inside
`transaction()`, `scatter` (rewritten per shard), and `DualWrite` replace identifiers equal
to the logical table name with the shard's physical name; without an override SQL passes
through unchanged. The rewriter is lexical (skips strings/comments, understands quotes and
`schema.table`), not a full SQL parser; see Known limitations. The migration executor fails
closed on any `physical_table` override (configuration error).

### 1.2 Request-bound shards

```rust
let keyed = router.for_key("orders", &json!(42))?;
// all six methods stay on that shard
let rows = keyed.query("SELECT * FROM orders WHERE user_id = 42").await?;
let tx = keyed.transaction().await?;
```

No key means an error; there is no guessed default shard. Cross-shard reads use explicit
`scatter`:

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

Any shard failure or the total timeout fails the whole call; merge, primary-key dedupe, and
pagination happen in memory. With `physical_table`, each shard's SQL is rewritten to its
physical table before dispatch. `Snowflake` supplies global IDs; the outbox store and relay
provide idempotent cross-shard event delivery.

### 1.3 Migration / rebalance

```rust
let plan = ShardPlan::diff(&old_catalog, &new_catalog)?;
let migrator = ShardMigrator::new(plan, clients, state_db, old_catalog, new_catalog)?
    .with_chunk_size(1000);

migrator.backfill().await?;   // PK cursor, idempotent upsert, resumable
migrator.verify().await?;     // source/target rows + XOR checksum; mismatch blocks cutover
migrator.cutover(&router, new_catalog.clone()).await?;
// if needed:
migrator.rollback(&router).await?; // switch routing back; old shards are retained

// caller-side dual write during hash re-sharding (before cutover: old primary, new mirror).
// The new topology uses distinct clients: assume_distinct() explicitly; SQL must be idempotent/replay-safe.
// This assumes every same-name pair was genuinely re-provisioned; unchanged shards must share their client Arc or use assume_same().
let dual = DualWrite::before_cutover(&old_router, &new_router).assume_distinct();
dual.for_key("orders", &json!(id))?
    .execute_with(
        "UPDATE orders SET status = ? WHERE id = ?",
        &[json!("paid"), json!(id)],
    )
    .await?;
```

- Hash changes copy the whole table and route each row through the new topology; range
  changes move key intervals.
- Before backfill/verify/cutover the executor inspects source columns (`information_schema`
  on MySQL/PostgreSQL, `pragma_table_info` on SQLite). Only two-part `schema.table` /
  `db.table` names are split; three-part `db.schema.table` and quoted identifiers containing
  dots are unsupported and fail closed without splitting. A BLOB/BYTEA column fails the run
  instead of writing base64 text into the target.
- For hash re-sharding use `DualWrite`: `before_cutover(&old_router, &new_router)` (old
  primary, new mirror) before cutover, `after_cutover(&new_router, &old_router)` afterwards
  (new primary, old mirror, so `rollback` stays usable). Physical identity is proven only by
  the same underlying client `Arc`; URLs and shard names are not proof, and names appear only
  in errors. Different clients are never proof of distinct targets; an explicit policy is
  always required, whether or not names match. `assume_distinct()` writes both (requires
  idempotent/replay-safe SQL; it assumes every same-name pair was genuinely re-provisioned,
  and unchanged shards must share their client `Arc` or use `assume_same()`);
  `assume_same()` writes the primary only (an explicit assertion that both clients target the
  same physical shard). Mirror failures return `dual-write mirror failed` after the primary
  committed: do not retry through `DualWriteClient` (it re-applies the primary); replay the
  same statement via `mirror_client()`, and run `verify()` before cutover. The crash window
  between primary and mirror writes remains; after `after_cutover`, a crash between the
  primary and mirror writes can leave the old (rollback) topology stale, so reconcile both
  sides before relying on rollback.
- `shard_migration_jobs` stores phase/cursor/rows/checksum; `FencedLock` protects a single
  executor.
- Re-running after rollback re-enters backfill/verify instead of getting stuck.
- The migration executor does not support `physical_table` overrides: any shard with a
  physical table in the old or new catalog returns `ShardError::Config`.
- Phase B uses ShardingSphere-Scaling directly; this executor covers Phase A.

## 2. Hot/cold tiering

### 2.1 Config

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
      target: clickhouse   # or s3
```

The hot layer is MySQL (`RANGE COLUMNS` partitions); cold data goes to ClickHouse (queryable)
or S3/MinIO (restore/audit). Both sinks implement `ColdSink`:

```rust
pub trait ColdSink {
    async fn write_chunk(&self, table: &str, partition: &str, chunk: u64, rows: &[Row]) -> Result<String, TieringError>;
    async fn verify_chunk(&self, table: &str, partition: &str, chunk: u64, checksum: &str) -> Result<bool, TieringError>;
    async fn health_check(&self) -> Result<(), TieringError>;
}
```

### 2.2 Cross-boundary query

```rust
let query = TieredQuery::new(hot_db, cold_query, vec![TieredTable {
    name: "events".into(),
    time_col: "ts".into(),
    id_col: "id".into(),
    hot_days: 180,
}]);
let page = query.query_range("events", from, to, &[], 100, 0).await?;
```

All-hot queries go to MySQL; all-cold queries go to the cold layer. A boundary-crossing query
pushes `limit + offset` to both sides, merges by primary key, dedupes, and paginates.
`ClickhouseColdQuery` is the cold read adapter; `ClickhouseClient` has no parameter binding,
so the adapter only accepts SQL built from table metadata and time bounds and rejects
non-empty `params` instead of silently ignoring them.

### 2.3 CLI and readiness

```bash
# the config needs top-level database: and tiering:
ecat-tier plan   --config app.yaml
ecat-tier run    --config app.yaml --dry-run
ecat-tier verify --config app.yaml
# restore stays explicit: load cold data into staging, then call prepare_staging + restore_partition
ecat-tier restore --config app.yaml
```

`run` and `verify` require the `cli` feature. Cold-backend endpoints come from
`ECAT_CLICKHOUSE_URL` / `ECAT_CLICKHOUSE_DATABASE`,
`ECAT_CLICKHOUSE_USERNAME` / `ECAT_CLICKHOUSE_PASSWORD` (Basic Auth requires both; empty values
count as unset, and setting only one non-empty value is a config error, not an anonymous
connection),
plus `ECAT_S3_ENDPOINT` / `ECAT_S3_REGION` / `ECAT_S3_ACCESS_KEY` /
`ECAT_S3_SECRET_KEY` / `ECAT_S3_BUCKET` / `ECAT_S3_PREFIX`.

`TieringHealthCheck::with_archive_lag(store, max_lag)` checks the newest `updated_at` in the
state table in addition to cold reachability; no state rows means no archive history.
`probe_timeout` bounds the cold probe and the archive-lag state query separately; each stage
gets its own full budget (worst case ~2×), so a hung coordinator DB cannot stall `/ready`
beyond that.

## 3. Distributed primitives

### 3.1 Fencing lock

```rust
let guard = lock.acquire_fenced("migration:orders", ttl).await?
    .ok_or_else(|| LockError::Other("another executor holds the lock".into()))?;
// resource side keeps max-seen and rejects smaller fences
assert!(lock.validate_fence("migration:orders", guard.fence).await?);
lock.release("migration:orders", &guard.token).await?;
```

A failed acquisition also increments the fence (monotonic). Migration exclusivity therefore
uses `renew` with the token; `validate_fence` is the resource-side max-seen check, not the
sole “am I still the holder?” test.

### 3.2 Saga

```rust
let saga = Saga::new(vec![step_a, step_b, step_c], store)
    .with_lease_timeout(Duration::from_secs(60));
saga.run("order-42", ctx).await?;       // failure => reverse compensation
saga.resume("order-42").await?;         // resume from persisted current_step
```

Steps and compensations must be idempotent. `SagaContext` carries `idempotency_key`; state
lives in `saga_instances` / `saga_steps`. Ownership is protected by an owner lease plus
version CAS: after claiming, `run`/`resume` renew it via `SagaStateStore::renew_claim` every
`lease_timeout / 3` (refreshing `updated_at` only, never `version`; default lease 300s,
`with_lease_timeout(0)` disables renewal); the heartbeat stops automatically on completion,
error, or cancellation, and logging stops renewing if ownership is lost. Concurrent
`run`/`resume` calls return `Conflict` while the lease is live. A failed compensation stays
`Compensating` and can be retried with `resume()`; legacy `Failed` state is retried through
compensation too.

### 3.3 opt-in XA 2PC (MySQL/PostgreSQL only)

```rust
let coordinator = TwoPhaseCoordinator::new(coordinator_db, participants)
    .with_fence(lock, "2pc:recovery", Duration::from_secs(60));
let tx = coordinator.begin(&[("orders", orders_xa), ("stock", stock_xa)]).await?;
tx.execute("orders", "INSERT INTO orders ...", &[json!(42)]).await?;
tx.commit().await?;                      // END -> PREPARE all -> decision -> COMMIT all
```

- Coordination log: `distributed_tx(id, status, participants, decision, created_at)`.
- Any prepare failure rolls every participant back; recovery scans
  `started` / `prepared` / `committing` / `rolling_back`.
- Recovery cross-checks only `prepared` / `committing` against each participant's
  `xa_recover` in-doubt list: an absent XID is treated as already resolved (no
  COMMIT/ROLLBACK replay). `rolling_back` / `started` always replay from the log because
  the list cannot see ENDed-but-never-PREPAREd active branches. If `xa_recover` itself
  fails, recovery falls back to replaying the log decision and retrying later.
- Run recovery only at startup/before accepting 2PC work (or when this process owns no
  active 2PC transactions); never periodically in a serving process, or it will roll back
  this process's live `started` branches. A crashed process's active branches are rolled
  back by the database when the pinned connection drops, so `started` rows are only
  meaningful to a process that is no longer alive.
- The XA lifecycle is pinned to one physical connection. Each participant's pool must be
  pinned to the single server holding its branches; do not put a load-balanced proxy in
  front of an XA participant unless it guarantees session/server affinity for XA RECOVER
  and the prepared XID. The coordinator DB is a single point; production needs external HA.
- The coordinator heartbeats its log row during `begin` (default 60s lease, configurable via
  `with_lease_timeout`), and `recover()` skips rows whose lease is still fresh.
  Dropping `DistributedTx` or cancelling commit/rollback cleans up best-effort (rolls back
  when no commit decision exists; otherwise releases pinned connections for recovery).
- 2PC is not invoked automatically by `KeyedClient` / `scatter`; the `2pc` feature of
  `ecat-data-sharding` adds an explicit cross-shard helper that opens branches only for the
  distinct shards targeted by the keys and applies physical-table rewriting:

```rust
// participants: key = shard name, value = XA participant on that shard's DB (registered in coordinator)
let tx = router
    .begin_xa(&coordinator, &participants, "orders", &[json!(42), json!(43)])
    .await?;
tx.execute_for_key("orders", &json!(42),
    "UPDATE orders SET status = ? WHERE id = ?", &[json!("paid"), json!(42)]).await?;
tx.commit().await?; // or tx.rollback().await?
```

  Prerequisites: MySQL/PostgreSQL only; build each shard participant with
  `SqlxXaParticipant::new(&SqlxClient)`; the coordinator log DB may be separate from business
  shards; `execute_for_key` runs a single write statement only.

### 3.4 Shared Redis pool and remote topology

```rust
let cfg: RedisPoolConfig = serde_json::from_value(json!({
    "url": "redis://localhost:6379",
    "max_size": 16
}))?;
let pool = RedisPool::connect(cfg).await?;
let cache = pool.cache();   // shares Arc<Pool> with lock
let lock = pool.lock();
```

Old `connect` / `from_config` constructors still use one multiplexed
connection. `ConsulTopologySource` / `EtcdTopologySource` provide `load/watch`; startup
without topology fails closed, and later bad JSON keeps the last known topology.

### 3.5 Background worker

```rust
App::builder()
    .background_worker(|mut shutdown| async move {
        archive_job.run_until(&mut shutdown).await.ok();
    })
    .build()?
    .run().await?;
```

`on_start` spawns the task; `on_stop` signals shutdown and waits for exit. The worker future
owns its own run budget. `background_worker_with_handle` returns `(Self, WorkerHandle)` for
callers that need to trigger `handle.shutdown()` / `handle.wait().await` early; both are
idempotent and the handle is cheap to clone.

## 4. Cache protection and request idempotency

### 4.1 Redis cache penetration / breakdown / avalanche protection (`ecat-data-redis`)

```rust
use ecat_data_redis::{CacheProtection, ProtectConfig, RedisLock};

let lock = RedisLock::connect("redis://127.0.0.1:6379").await?;
let protected = CacheProtection::new(cache, ProtectConfig::default())
    .with_lock(Arc::new(lock)); // any DistributedLock; RedisLock implements it
let value = protected
    .get_or_load("user:42", Duration::from_secs(300), || async {
        // load from source; Ok(None) means the row does not exist
        Ok(Some(b"payload".to_vec()))
    })
    .await?;
```

- Penetration: a loader `Ok(None)` is negative-cached under the reserved `NULL_KEY_PREFIX`
  key with `null_ttl` (default 30s; 0 disables); later hits return `Ok(None)` without calling
  the loader, and `CacheProtection` rejects user keys starting with that prefix.
  `BloomFilter` is a dependency-free existence filter (single-process, maintained by callers
  after positive loads).
- Breakdown: concurrent misses for the same key in one process coalesce through singleflight;
  `.with_lock(...)` adds cross-process mutual exclusion via a Redis `SET NX PX` lock with a
  cache re-check. Waiters poll up to `lock_wait`, then fall back to a direct load when the
  lock is unavailable or errors (liveness over dedup). Locks are released on success, error,
  and cancellation (async release on drop needs a Tokio runtime, otherwise the bounded lock
  TTL expires it).
- Avalanche: `jitter_ttl(key, ttl, ratio)` spreads TTLs downward using deterministic
  splitmix64 over key+time, landing in `[ttl*(1-ratio), ttl]`; also usable with plain `Cache::set`.
- Positive values are stored under the original key as raw bytes (no envelope), keeping plain
  `Cache` reads compatible; loader errors are not cached and propagate to coalesced waiters.

### 4.2 HTTP request idempotency (`ecat-middleware`)

```rust
use std::sync::Arc;
use std::time::Duration;
use ecat_middleware::IdempotencyLayer;

// Defaults: Idempotency-Key header, POST/PUT/PATCH/DELETE, completed TTL 24h, lease 30s, body cap 1 MiB
let layer = IdempotencyLayer::new()
    .with_completed_ttl(Duration::from_secs(3600))
    .with_lease_ttl(Duration::from_secs(15));
// Redis store (feature "redis"):
// IdempotencyLayer::new().with_store(Arc::new(RedisIdempotencyStore::connect(url).await?))
let app = Router::new().route("/orders", post(create_order)).layer(layer);
```

- The first request with a key atomically claims it (owner token + request fingerprint),
  runs the inner service, and stores status, safe headers, and body; duplicates replay the
  stored response with `Idempotency-Replayed: true` without invoking the handler.
- A duplicate while the first request is in progress gets `409 Conflict` plus `Retry-After`;
  the same key with a different fingerprint (`method path?query`) gets `409`; responses over
  `max_body_bytes` are streamed through uncached and release the claim.
- Cancelling or panicking the first request drops a guard that releases the claim; stale
  in-progress claims can be atomically taken over after lease expiry, and a late
  complete/release from the old owner fails the owner-token check.
- The memory store is bounded with periodic expiry; the Redis store (`redis` feature) uses
  atomic Lua scripts with a 2s command timeout and fails closed.

## 5. MySQL 8.4 / 9 and compatibility

- Replication status uses `SHOW REPLICA STATUS`; 8.4/9 use `SHOW BINARY LOG STATUS` instead of
  the 8.0-only `SHOW MASTER STATUS`.
- Authentication uses `caching_sha2_password` only; 9.x removed `mysql_native_password`, and
  it must not be used to work around connection failures.
- `RANGE COLUMNS` syntax is unchanged; the first partition conversion still needs a real
  8.4/9 lock/algorithm check.
- Proxy auth, TLS, Helm/compose, real XA, cold stores, and the backup drill remain live gates;
  offline tests do not claim they passed.

## 6. Known limitations

- The migration executor moves scalar columns only: backfill/verify/cutover reject BLOB/BYTEA
  sources. SQLite is checked by declared type, so a blob value stored in a column with
  non-BLOB affinity can still slip through.
- Preflight supports only unquoted one-part table names and two-part `schema.table` /
  `db.table`; three-part `db.schema.table` and quoted identifiers containing dots fail closed
  without splitting.
- `DualWrite` mirrors single write statements only; primary and mirror writes are not in the
  same transaction. When a mirror write fails the primary is already committed: replay via
  `mirror_client()`, never by retrying `DualWriteClient`. `transaction()` runs on the primary
  topology alone, so callers needing transactional dual writes must split them.
- `rollback` only restores routing and keeps old shards; it does not copy data back.
- The 2PC coordinator DB is a single point. Run recovery only at startup/before accepting
  2PC work (or when this process owns no active 2PC transactions), never periodically in a
  serving process: it would roll back this process's live `started` branches (a crashed
  process's branches are rolled back by the database when the pinned connection drops).
  `xa_recover` cross-checking covers only `prepared`/`committing`; `rolling_back`/`started`
  always replay. 2PC also assumes a single writer per coordinator DB at a time: recovery
  must not run concurrently with another process that still owns active branches; the fence
  serializes recoverers, not live transactions. Multi-instance deployments need an external
  leader/owner lease. Each participant's pool must be pinned to the single server holding its
  branches; do not put a load-balanced proxy in front of an XA participant unless it
  guarantees session/server affinity for XA RECOVER and the prepared XID; otherwise an
  empty in-doubt list is not conclusive.
- The physical-table rewriter is lexical, not a full SQL parser: it replaces identifiers
  byte-equal to the logical table name (case-sensitive), so same-named columns/aliases/
  functions are rewritten too; `#` comments and MySQL non-ANSI double-quoted strings are not
  recognized; malformed quotes/comments fail closed. The migration executor fails closed on
  physical-table overrides; inside a transaction, a rewrite failure on the second statement
  of `execute_then_query` happens after the first executed, so callers must roll back.
- Cache protection (`ecat-data-redis`): when the distributed lock cannot be acquired/errors,
  loading falls back to a direct load, so duplicate loads are possible; async release on drop
  needs a Tokio runtime, otherwise the lock TTL (capped at 60s) expires it; `BloomFilter` is
  single-process memory that callers must keep in sync with the source; negative entries live
  under a reserved NUL-prefixed key namespace.
- HTTP idempotency (`ecat-middleware`): the fingerprint is `method + path?query` only and
  does not hash the request body (to keep streaming bodies untouched), so the same key with a
  different body is not detected; only responses up to `max_body_bytes` are cached (larger
  bodies stream through uncached); only UTF-8 headers are stored; Redis Lua scripts are
  covered by unit/fake-RESP tests, not a live Redis.
- Transaction timeout semantics (`ecat-data` / `ecat-data-sqlx` / `ecat-data-mssql`): a
  statement timeout inside a transaction immediately drops the underlying transaction and
  marks it poisoned, so later statements and commit/rollback all return errors (commit never
  returns `Ok`); cancelling `commit().await` mid-flight leaves the server-side outcome
  inherently unknown and the wrapper cannot resolve it.
- Saga leases (`ecat-saga`): the heartbeat renews every `lease_timeout / 3`; the same guard
  covers compensation structurally (no dedicated blocking-compensation test); lease tests use
  short real durations (100/80ms class) rather than paused time.
- `ecat-tier` ClickHouse auth supports only Basic Auth; the username/password pair is
  all-or-nothing (empty values count as unset; a lone non-empty variable is rejected).

## 7. Planned: big-data read/write modes (not implemented yet)

> Design and implementation plan only; no code or features exist in the crates yet.

- **Mode A: Flink writes directly to Doris** — fits real-time dashboards and
  high-concurrency OLAP, mostly aggregate/wide tables with a 7–30 day hot window
  and a single Doris/BI consumer.
- **Mode B: Flink + Paimon + Doris** — fits long-term raw retention,
  replay/backfill and multi-engine sharing, with Paimon as the single source of
  truth and Doris as the hot serving layer.
- Planned as default-off features: `jobs` / `doris` / `paimon` in
  `ecat-data-flink`, and `flink-doris` / `flink-paimon-doris` in the `ecat`
  facade.
- See the [design](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)
  and [implementation plan](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md).

## Related

- [Big-data read/write design (planned)](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/specs/2026-12-28-bigdata-flink-doris-paimon-design.md)
- [Big-data read/write implementation plan (planned)](https://github.com/erikwang2013/e-cat/blob/dev/docs/superpowers/plans/2026-12-28-bigdata-flink-doris-paimon.md)
- [API reference](api.md)
- [Database config tutorial](database-config-tutorial.md)
