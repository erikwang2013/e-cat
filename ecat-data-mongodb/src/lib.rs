// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use ecat_circuit_breaker::{Breaker, BreakerConfig};
use ecat_data::{BackendKind, DocumentClient, breaker_error_to_backend_error, run_with_timeout};
use ecat_errors::{Error, ErrorCode};
use ecat_tls::TlsClientConfig;
use futures_util::TryStreamExt;
use mongodb::bson;
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "metrics")]
mod metrics;
#[cfg(feature = "metrics")]
pub use metrics::register_outbound_metrics;

#[derive(Clone, Deserialize)]
pub struct MongoConfig {
    pub url: String,
    pub database: String,
    /// TLS 配置：`ca_cert` 为 CA 文件路径，`client_cert`/`client_key` 为
    /// PEM 文件路径（两者须成对；分开时构建 combined PEM 交给驱动），
    /// `skip_verify` 仅测试/开发用。未启用时保留 URI 自带的 TLS 选项。
    #[serde(default)]
    pub tls: Option<TlsClientConfig>,
    /// 单次命令超时秒数。`0` = 禁用；未配置 = 30 秒。
    #[serde(default)]
    pub query_timeout_secs: Option<u64>,
    /// 熔断配置；省略则用保守默认（失败率 0.5、窗口 30 秒、打开 10 秒）。
    ///
    /// 熔断**默认开启** —— 保守阈值下只在持续失败时打开。**当前没有总开关**：
    /// `BreakerConfig` 只有阈值字段，没有 `enabled`（不许写 `{"enabled": false}`：
    /// 那是反序列化错误，或被 `#[serde(default)]` 静默吞掉后以为关掉了）。
    /// 真要停用，只能把阈值调到不可能触发（如 `failure_ratio: 1.1`）。
    #[serde(default)]
    pub breaker: Option<BreakerConfig>,
    /// 连接池上限。未配置 = 驱动默认（mongodb 3.8.0 实测 **10**，`src/cmap.rs:50`；
    /// **不是** spec §5 写的 100 —— 那是 Node 驱动的默认值）。
    #[serde(default)]
    pub max_pool_size: Option<u32>,
    /// 连接池下限（后台保活连接数）。未配置 = 驱动默认 0。
    #[serde(default)]
    pub min_pool_size: Option<u32>,
}

/// Hide credentials embedded in a URL's userinfo for Debug output.
fn redact_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    match rest.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://***@{host}"),
        None => url.to_string(),
    }
}

impl std::fmt::Debug for MongoConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoConfig")
            .field("url", &redact_url(&self.url))
            .field("database", &self.database)
            .field("tls", &self.tls)
            .field("query_timeout_secs", &self.query_timeout_secs)
            .field("breaker", &self.breaker)
            .field("max_pool_size", &self.max_pool_size)
            .field("min_pool_size", &self.min_pool_size)
            .finish()
    }
}

/// Driver only accepts a single combined cert+key PEM file; merge separate
/// client cert/key files into a 0600 temp file.
/// shortcut: temp combined PEM lives until OS tmp cleanup; replace once driver
/// accepts separate cert/key paths.
fn combine_cert_key(cert_path: &str, key_path: &str) -> Result<std::path::PathBuf, String> {
    use std::io::Write;
    let mut pem =
        std::fs::read(cert_path).map_err(|e| format!("read client_cert {cert_path}: {e}"))?;
    let key = std::fs::read(key_path).map_err(|e| format!("read client_key {key_path}: {e}"))?;
    pem.extend_from_slice(&key);
    static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let path = std::env::temp_dir().join(format!(
        "ecat-mongodb-tls-{}-{}.pem",
        std::process::id(),
        SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts
        .open(&path)
        .map_err(|e| format!("create combined pem {}: {e}", path.display()))?;
    file.write_all(&pem)
        .map_err(|e| format!("write combined pem {}: {e}", path.display()))?;
    Ok(path)
}

fn apply_tls(
    cfg: &TlsClientConfig,
    options: &mut mongodb::options::ClientOptions,
) -> Result<(), Error> {
    if !cfg.is_enabled() {
        return Ok(());
    }
    let tls_err =
        |msg: String| Error::new(ErrorCode::Internal, "mongodb_tls", format!("TLS: {msg}"));
    if cfg.skip_verify == Some(true) && cfg.ca_cert.is_some() {
        return Err(tls_err(
            "skip_verify=true cannot be combined with ca_cert: certificate verification \
             would be disabled while a trust anchor is configured"
                .into(),
        ));
    }
    if cfg.client_cert.is_some() != cfg.client_key.is_some() {
        return Err(tls_err(
            "client_cert and client_key must be set together".into(),
        ));
    }
    let mut tls = mongodb::options::TlsOptions::default();
    if let Some(ca) = &cfg.ca_cert {
        tls.ca_file_path = Some(std::path::PathBuf::from(ca));
    }
    if let Some(skip) = cfg.skip_verify {
        tls.allow_invalid_certificates = Some(skip);
    }
    if let (Some(cert), Some(key)) = (&cfg.client_cert, &cfg.client_key) {
        tls.cert_key_file_path = Some(if cert == key {
            std::path::PathBuf::from(cert)
        } else {
            combine_cert_key(cert, key).map_err(tls_err)?
        });
    }
    options.tls = Some(mongodb::options::Tls::Enabled(tls));
    Ok(())
}

/// `0` 表示显式禁用超时；未配置时为 30 秒。
fn query_timeout(secs: Option<u64>) -> Option<Duration> {
    match secs {
        None => Some(Duration::from_secs(30)),
        Some(0) => None,
        Some(s) => Some(Duration::from_secs(s)),
    }
}

pub struct MongoClient {
    client: mongodb::Client,
    database: String,
    query_timeout: Option<Duration>,
    /// 逐 client 一个 —— 熔断器要挂在**后端实例**上，不是进程上。
    breaker: Arc<Breaker>,
}

impl MongoClient {
    /// 从配置建 `ClientOptions`。**单独成函数是为了可测**：`mongodb://` URI 的解析
    /// 不发网络请求，所以池大小的接线能在没有服务器的单测里被断言到
    /// （删掉下面两行赋值，`config_wires_timeout_pool_and_breaker` 立刻红）。
    async fn build_options(cfg: &MongoConfig) -> Result<mongodb::options::ClientOptions, Error> {
        // `ClientOptions::parse` 不是 async fn，返回的是可 await 的 action builder
        // （mongodb 3.8.0 `src/action/client_options.rs:68-79`）。
        let mut options = mongodb::options::ClientOptions::parse(&cfg.url)
            .await
            .map_err(|e| {
                Error::new(
                    ErrorCode::Internal,
                    "mongodb",
                    format!("mongodb connect: {e}"),
                )
            })?;
        // 池大小走**驱动的旋钮**：本 crate 没有信号量。`None` = 不覆盖，交给驱动默认。
        options.max_pool_size = cfg.max_pool_size;
        options.min_pool_size = cfg.min_pool_size;
        if let Some(tls) = &cfg.tls {
            apply_tls(tls, &mut options)?;
        }
        Ok(options)
    }

    pub async fn from_config(cfg: MongoConfig) -> Result<Self, Error> {
        let options = Self::build_options(&cfg).await?;
        let client = mongodb::Client::with_options(options).map_err(|e| {
            Error::new(
                ErrorCode::Internal,
                "mongodb",
                format!("mongodb connect: {e}"),
            )
        })?;
        let breaker = Arc::new(Breaker::new(cfg.breaker.unwrap_or_default()));
        // 自动接线（lead 裁决 2026-10-08）：`metrics` feature 下**构造即注册**，
        // 用户代码零变化。`ecat_metrics::register_outbound_metrics` 是幂等的
        // （同一 backend 重复注册是覆盖闭包），所以多 client 不会炸。
        // 探针：注释掉下面两行 ⇒ from_config_registers_outbound_metrics 红。
        #[cfg(feature = "metrics")]
        crate::register_outbound_metrics(Arc::clone(&breaker));
        Ok(Self {
            client,
            database: cfg.database,
            query_timeout: query_timeout(cfg.query_timeout_secs),
            breaker,
        })
    }

    /// 本 client 的熔断器。`metrics` feature 注册指标时要读它的状态与打开次数。
    pub fn breaker(&self) -> Arc<Breaker> {
        Arc::clone(&self.breaker)
    }

    /// 一次出站调用的外壳：**熔断 → 超时**（**没有许可层** —— 并发背压交给
    /// 驱动连接池 `max_pool_size`，见 spec §5）。
    ///
    /// 这个顺序不能改：**超时若在外层，熔断器会对卡死的后端永久失明** ——
    /// 超时触发时 `tokio::time::timeout` 会 drop 内层 future，而熔断器记失败的那句
    /// 在 `f().await` **之后**，于是每次都只留下一次 drop、窗口里什么都不记，
    /// 熔断器永远不打开。详见批次 5a 计划的「出入 4」。
    ///
    /// `kind` **写死**不收参数：本 crate 的四个 I/O 方法同属 `DocumentClient` 一个家族。
    async fn guarded<F, T: 'static>(&self, fut: F) -> Result<T, Error>
    where
        F: std::future::Future<Output = Result<T, Error>> + Send,
    {
        self.breaker
            .call(|| run_with_timeout(BackendKind::Document, self.query_timeout, fut))
            .await
            .map_err(|e| breaker_error_to_backend_error(e, "mongodb"))
    }
}

#[async_trait]
impl DocumentClient for MongoClient {
    async fn insert(&self, collection: &str, doc: &Value) -> Result<String, Error> {
        // bson 转换是**调用方的输入错误**（不是后端故障），留在外壳外面 ——
        // 否则 5 次「传了非文档」就会把熔断器打开、之后正常写入全被拒绝。
        let doc = bson::to_document(doc).map_err(|e| {
            Error::new(ErrorCode::Internal, "mongodb", format!("mongodb bson: {e}"))
        })?;
        self.guarded(async {
            let result = self
                .client
                .database(&self.database)
                .collection::<bson::Document>(collection)
                .insert_one(doc)
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::Internal,
                        "mongodb",
                        format!("mongodb insert: {e}"),
                    )
                })?;
            Ok(result.inserted_id.to_string())
        })
        .await
    }

    async fn find(&self, collection: &str, filter: &Value) -> Result<Vec<Value>, Error> {
        let filter = bson::to_document(filter).map_err(|e| {
            Error::new(ErrorCode::Internal, "mongodb", format!("mongodb bson: {e}"))
        })?;
        self.guarded(async {
            let cursor = self
                .client
                .database(&self.database)
                .collection::<bson::Document>(collection)
                .find(filter)
                .await
                .map_err(|e| {
                    Error::new(ErrorCode::Internal, "mongodb", format!("mongodb find: {e}"))
                })?;
            let docs: Vec<bson::Document> = cursor.try_collect().await.map_err(|e| {
                Error::new(ErrorCode::Internal, "mongodb", format!("mongodb find: {e}"))
            })?;
            docs.iter()
                .map(|d| {
                    serde_json::to_value(d).map_err(|e| {
                        Error::new(ErrorCode::Internal, "mongodb", format!("mongodb json: {e}"))
                    })
                })
                .collect()
        })
        .await
    }

    async fn update(&self, collection: &str, filter: &Value, update: &Value) -> Result<u64, Error> {
        let filter = bson::to_document(filter).map_err(|e| {
            Error::new(ErrorCode::Internal, "mongodb", format!("mongodb bson: {e}"))
        })?;
        let update = bson::to_document(update).map_err(|e| {
            Error::new(ErrorCode::Internal, "mongodb", format!("mongodb bson: {e}"))
        })?;
        self.guarded(async {
            let result = self
                .client
                .database(&self.database)
                .collection::<bson::Document>(collection)
                .update_many(filter, update)
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::Internal,
                        "mongodb",
                        format!("mongodb update: {e}"),
                    )
                })?;
            Ok(result.modified_count)
        })
        .await
    }

    async fn delete(&self, collection: &str, filter: &Value) -> Result<u64, Error> {
        let filter = bson::to_document(filter).map_err(|e| {
            Error::new(ErrorCode::Internal, "mongodb", format!("mongodb bson: {e}"))
        })?;
        self.guarded(async {
            let result = self
                .client
                .database(&self.database)
                .collection::<bson::Document>(collection)
                .delete_many(filter)
                .await
                .map_err(|e| {
                    Error::new(
                        ErrorCode::Internal,
                        "mongodb",
                        format!("mongodb delete: {e}"),
                    )
                })?;
            Ok(result.deleted_count)
        })
        .await
    }
}

#[cfg(test)]
mod tests;
