// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
mod message_limit;
#[cfg(test)]
mod tests;

use ecat_transport::{Server as TransportServer, TlsConfig, normalize_addr};
use message_limit::MessageSizeLimitLayer;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::watch;
use tonic::service::Routes;
use tonic::transport::ServerTlsConfig;

const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

pub struct GrpcServer {
    addr: String,
    routes: Option<Routes>,
    shutdown_tx: Mutex<Option<watch::Sender<()>>>,
    shutdown_requested: AtomicBool,
    tls_config: Option<TlsConfig>,
    max_message_size: Option<usize>,
    concurrency_limit: Option<usize>,
    shutdown_timeout: Duration,
}

impl GrpcServer {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            // 空 host（如 ":50051"）会解析到 IPv6 通配 [::]，在无 IPv6 环境
            // 绑定失败；规范化为 IPv4 通配 "0.0.0.0"
            addr: normalize_addr(addr.into()),
            routes: None,
            shutdown_tx: Mutex::new(None),
            shutdown_requested: AtomicBool::new(false),
            tls_config: None,
            max_message_size: None,
            concurrency_limit: None,
            shutdown_timeout: DEFAULT_SHUTDOWN_TIMEOUT,
        }
    }

    pub fn routes(mut self, routes: Routes) -> Self {
        self.routes = Some(routes);
        self
    }

    pub fn tls(mut self, config: TlsConfig) -> Self {
        self.tls_config = Some(config);
        self
    }

    /// 单条 gRPC 消息的最大字节数（同时限制解码请求与编码响应）。
    pub fn max_message_size(mut self, max: usize) -> Self {
        self.max_message_size = Some(max);
        self
    }

    /// 每连接允许的并发请求上限。
    pub fn concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit = Some(limit);
        self
    }

    /// 收到停机信号后等待在途连接排空的最长时间（默认 10s），超时强制中止。
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = timeout;
        self
    }
}

/// 统一 workspace 内同时存在 aws-lc-rs（tonic tls 默认）与 ring（reqwest/hyper-rustls）
/// 两个 provider 时 rustls 无法自动选择，需显式安装默认 provider（首装生效，忽略 Err）。
fn ensure_crypto_provider() {
    static INSTALLED: OnceLock<()> = OnceLock::new();
    if INSTALLED.get().is_none() {
        let _ = rustls::crypto::CryptoProvider::install_default(
            rustls::crypto::ring::default_provider(),
        );
        let _ = INSTALLED.set(());
    }
}

fn build_server_tls_config(tls: &TlsConfig) -> Result<ServerTlsConfig, io::Error> {
    let cert = std::fs::read_to_string(&tls.cert_path)
        .map_err(|e| io::Error::new(e.kind(), format!("read cert: {e}")))?;
    let key = std::fs::read_to_string(&tls.key_path)
        .map_err(|e| io::Error::new(e.kind(), format!("read key: {e}")))?;
    let mut cfg = ServerTlsConfig::new().identity(tonic::transport::Identity::from_pem(cert, key));
    if tls.require_client_auth {
        let ca = tls.ca_cert_path.as_ref().ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "mTLS requires ca_cert_path")
        })?;
        let ca = std::fs::read_to_string(ca)
            .map_err(|e| io::Error::new(e.kind(), format!("read ca: {e}")))?;
        cfg = cfg.client_ca_root(tonic::transport::Certificate::from_pem(ca));
    }
    Ok(cfg)
}

#[async_trait::async_trait]
impl TransportServer for GrpcServer {
    async fn start(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if self.shutdown_requested.load(Ordering::SeqCst) {
            return Ok(());
        }
        let addr = self.addr.parse()?;
        let routes = self.routes.clone().unwrap_or_default();
        let (tx, mut rx) = watch::channel(());
        *self.shutdown_tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        // stop() 可能在存储 sender 前已置位：补发信号，避免 start 永久阻塞。
        if self.shutdown_requested.load(Ordering::SeqCst) {
            if let Some(tx) = self
                .shutdown_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
            {
                let _ = tx.send(());
            }
        }
        let mut timeout_rx = rx.clone();
        let shutdown_signal = async move {
            let _ = rx.changed().await;
        };
        // tonic 的 Server 默认 tcp_nodelay=false；gRPC 小消息在 Nagle +
        // 延迟 ACK 下会出现毫秒级抖动。客户端 Endpoint 默认 true，服务端需显式开。
        // tonic 0.14 的 transport Server 不再有全局 max_decoding/encoding_message_size，
        // 用 MessageSizeLimitLayer 在 Routes 外层同时约束请求/响应帧大小。
        let mut builder =
            tonic::transport::Server::builder()
                .tcp_nodelay(true)
                .layer(MessageSizeLimitLayer {
                    max: self.max_message_size,
                });
        if let Some(tls) = &self.tls_config {
            // tonic 在 tls_config() 中立即构建 rustls acceptor，必须先装好 provider
            ensure_crypto_provider();
            builder = builder.tls_config(build_server_tls_config(tls)?)?;
        }
        if let Some(limit) = self.concurrency_limit {
            builder = builder.concurrency_limit_per_connection(limit);
        }
        let serve = builder
            .add_routes(routes)
            .serve_with_shutdown(addr, shutdown_signal);
        tokio::pin!(serve);
        // 计时只在停机信号到达后开始；正常服务期间不受 shutdown_timeout 影响。
        let timeout_after_signal = async move {
            let _ = timeout_rx.changed().await;
            tokio::time::sleep(self.shutdown_timeout).await;
        };
        tokio::select! {
            result = &mut serve => {
                result?;
                Ok(())
            }
            _ = timeout_after_signal => {
                tracing::warn!(
                    timeout_secs = self.shutdown_timeout.as_secs(),
                    "grpc graceful shutdown timed out; aborting open connections"
                );
                Ok(())
            }
        }
    }

    async fn stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.shutdown_requested.store(true, Ordering::SeqCst);
        if let Some(tx) = self
            .shutdown_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tx.send(());
        }
        Ok(())
    }
}
