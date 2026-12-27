// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// 失败端点冷却时长：期间优先选择其它已解析端点。
const FAILURE_COOLDOWN: Duration = Duration::from_secs(5);

// ── Service Resolver ──

#[async_trait]
pub trait ServiceResolver: Send + Sync {
    async fn resolve(&self, name: &str) -> Result<Vec<String>, String>;
}

#[derive(Clone, Default)]
pub struct StaticResolver {
    endpoints: Arc<RwLock<HashMap<String, Vec<String>>>>,
}

impl StaticResolver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn single(name: impl Into<String>, endpoint: impl Into<String>) -> Self {
        let mut map = HashMap::new();
        map.insert(name.into(), vec![endpoint.into()]);
        Self {
            endpoints: Arc::new(RwLock::new(map)),
        }
    }
}

#[async_trait]
impl ServiceResolver for StaticResolver {
    async fn resolve(&self, name: &str) -> Result<Vec<String>, String> {
        self.endpoints
            .read()
            .await
            .get(name)
            .cloned()
            .ok_or_else(|| format!("no endpoints for service '{name}'"))
    }
}

// ── Load Balancer ──

pub trait LoadBalancer: Send + Sync {
    fn pick(&self, endpoints: &[String]) -> Option<String>;
}

pub struct RoundRobin {
    counter: std::sync::atomic::AtomicUsize,
}

impl RoundRobin {
    pub fn new() -> Self {
        Self {
            counter: std::sync::atomic::AtomicUsize::new(0),
        }
    }
}

impl Default for RoundRobin {
    fn default() -> Self {
        Self::new()
    }
}

impl LoadBalancer for RoundRobin {
    fn pick(&self, endpoints: &[String]) -> Option<String> {
        if endpoints.is_empty() {
            return None;
        }
        let idx = self
            .counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            % endpoints.len();
        Some(endpoints[idx].clone())
    }
}

pub struct RandomBalancer;

impl LoadBalancer for RandomBalancer {
    fn pick(&self, endpoints: &[String]) -> Option<String> {
        if endpoints.is_empty() {
            return None;
        }
        use std::collections::hash_map::RandomState;
        use std::hash::{BuildHasher, Hasher};
        let idx = RandomState::new().build_hasher().finish() as usize % endpoints.len();
        endpoints.get(idx).cloned()
    }
}

// ── HTTP Client ──

pub struct HttpClient {
    client: reqwest::Client,
    resolver: Arc<dyn ServiceResolver>,
    balancer: Arc<dyn LoadBalancer>,
    timeout: Duration,
    failed_until: Arc<std::sync::Mutex<HashMap<String, std::time::Instant>>>,
}

impl HttpClient {
    pub fn builder() -> HttpClientBuilder {
        HttpClientBuilder::default()
    }

    pub async fn get(&self, service: &str, path: &str) -> Result<reqwest::Response, String> {
        self.request(reqwest::Method::GET, service, path, None)
            .await
    }

    pub async fn post(
        &self,
        service: &str,
        path: &str,
        body: &[u8],
    ) -> Result<reqwest::Response, String> {
        self.request(reqwest::Method::POST, service, path, Some(body.to_vec()))
            .await
    }

    /// 候选端点：跳过冷却中的失败端点（全部冷却时回退全部），先 balancer
    /// 选中的端点，再按顺序尝试其余端点。
    fn candidates(&self, endpoints: &[String]) -> Vec<String> {
        let now = std::time::Instant::now();
        let mut failed = self.failed_until.lock().unwrap_or_else(|e| e.into_inner());
        failed.retain(|_, until| *until > now);
        let healthy: Vec<String> = endpoints
            .iter()
            .filter(|e| !failed.contains_key(*e))
            .cloned()
            .collect();
        let pool = if healthy.is_empty() {
            endpoints.to_vec()
        } else {
            healthy
        };
        let Some(pick) = self.balancer.pick(&pool) else {
            return Vec::new();
        };
        let mut out = vec![pick.clone()];
        for e in pool {
            if e != pick {
                out.push(e);
            }
        }
        out
    }

    fn mark_failed(&self, endpoint: &str) {
        self.failed_until
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                endpoint.to_string(),
                std::time::Instant::now() + FAILURE_COOLDOWN,
            );
    }

    fn mark_ok(&self, endpoint: &str) {
        self.failed_until
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(endpoint);
    }

    async fn request(
        &self,
        method: reqwest::Method,
        service: &str,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<reqwest::Response, String> {
        // 路径非法与端点无关，逐端点重试没有意义。
        validate_path(path)?;
        let endpoints = self.resolver.resolve(service).await?;
        let candidates = self.candidates(&endpoints);
        if candidates.is_empty() {
            return Err(format!("no available endpoint for '{service}'"));
        }
        let idempotent = method != reqwest::Method::POST;
        let mut last_err = None;
        for (i, endpoint) in candidates.iter().enumerate() {
            let last = i + 1 == candidates.len();
            let url = join_url(endpoint, path)?;
            tracing::debug!(%url, %method, "http client request");
            let mut req = self
                .client
                .request(method.clone(), &url)
                .timeout(self.timeout);
            if let Some(b) = &body {
                req = req.body(b.clone());
            }
            match req.send().await {
                Ok(resp) => {
                    if idempotent && resp.status().is_server_error() {
                        self.mark_failed(endpoint);
                        if !last {
                            continue;
                        }
                    } else {
                        self.mark_ok(endpoint);
                    }
                    return Ok(resp);
                }
                Err(e) => {
                    // 非幂等请求可能已到达服务端，只在连接阶段失败时重试。
                    let retryable = e.is_connect() || (idempotent && e.is_timeout());
                    self.mark_failed(endpoint);
                    last_err = Some(format!("http request failed: {e}"));
                    if !retryable {
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| format!("http request failed for '{service}'")))
    }
}

// ── Builder ──

pub struct HttpClientBuilder {
    resolver: Option<Arc<dyn ServiceResolver>>,
    timeout: Duration,
}

impl Default for HttpClientBuilder {
    fn default() -> Self {
        Self {
            resolver: None,
            timeout: Duration::from_secs(5),
        }
    }
}

impl HttpClientBuilder {
    pub fn resolver(mut self, r: impl ServiceResolver + 'static) -> Self {
        self.resolver = Some(Arc::new(r));
        self
    }

    pub fn timeout(mut self, d: Duration) -> Self {
        self.timeout = d;
        self
    }

    pub fn build(self) -> Result<HttpClient, String> {
        let resolver = self
            .resolver
            .ok_or_else(|| "resolver is required".to_string())?;
        let balancer = Arc::new(RoundRobin::new());
        Ok(HttpClient {
            client: reqwest::Client::builder()
                // 不跟随任何重定向：注册服务可能把内部地址暴露给客户端
                // （SSRF 风格），跨主机跳转一律拒绝
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|e| format!("failed to build http client: {e}"))?,
            resolver,
            balancer,
            timeout: self.timeout,
            failed_until: Arc::new(std::sync::Mutex::new(HashMap::new())),
        })
    }
}

/// RFC 3986 路径拼接：`endpoint` 带基础路径（如 `http://h:8080/base`）时
/// `join("/health")` 会替换整段路径；保留 endpoint 的 scheme/host。
fn join_url(endpoint: &str, path: &str) -> Result<String, String> {
    validate_path(path)?;
    reqwest::Url::parse(endpoint)
        .and_then(|base| base.join(path))
        .map(|u| u.to_string())
        .map_err(|e| format!("invalid endpoint '{endpoint}': {e}"))
}

/// 拒绝协议相对路径（`//host` 会替换 host，SSRF）与绝对 URL。
fn validate_path(path: &str) -> Result<(), String> {
    if path.starts_with("//") || path.starts_with("/\\") || path.starts_with('\\') {
        return Err(format!("path must not be protocol-relative: '{path}'"));
    }
    if reqwest::Url::parse(path).is_ok() {
        return Err(format!("path must be relative, got absolute URL: '{path}'"));
    }
    Ok(())
}

// ── gRPC Client ──

/// PEM 证书文件配置；`client_cert` 与 `client_key` 必须成对提供。
#[derive(Clone, Debug, Default)]
pub struct TlsConfig {
    pub ca_cert: Option<std::path::PathBuf>,
    pub client_cert: Option<std::path::PathBuf>,
    pub client_key: Option<std::path::PathBuf>,
}

impl TlsConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_ca_cert(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_cert = Some(path.into());
        self
    }

    pub fn with_client_cert(
        mut self,
        cert: impl Into<std::path::PathBuf>,
        key: impl Into<std::path::PathBuf>,
    ) -> Self {
        self.client_cert = Some(cert.into());
        self.client_key = Some(key.into());
        self
    }

    fn into_tonic(self) -> Result<tonic::transport::ClientTlsConfig, String> {
        use tonic::transport::{Certificate, ClientTlsConfig, Identity};
        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err("tls: client_cert and client_key must be set together".into());
        }
        let mut cfg = ClientTlsConfig::new();
        if let Some(path) = self.ca_cert {
            let pem = std::fs::read(&path)
                .map_err(|e| format!("tls: read ca cert {}: {e}", path.display()))?;
            cfg = cfg.ca_certificate(Certificate::from_pem(pem));
        }
        if let (Some(cert_path), Some(key_path)) = (self.client_cert, self.client_key) {
            let cert = std::fs::read(&cert_path)
                .map_err(|e| format!("tls: read client cert {}: {e}", cert_path.display()))?;
            let key = std::fs::read(&key_path)
                .map_err(|e| format!("tls: read client key {}: {e}", key_path.display()))?;
            cfg = cfg.identity(Identity::from_pem(cert, key));
        }
        Ok(cfg)
    }
}

pub struct GrpcClient {
    resolver: Arc<dyn ServiceResolver>,
    balancer: Arc<dyn LoadBalancer>,
    tls: Option<tonic::transport::ClientTlsConfig>,
    timeout: Option<Duration>,
}

impl GrpcClient {
    pub fn builder() -> GrpcClientBuilder {
        GrpcClientBuilder::default()
    }

    /// 端点必须带 scheme（`http://` 或 `https://`）；tonic 不提供默认
    /// scheme，缺省会令 `Endpoint::from_shared` 报错。
    pub async fn connect(&self, service: &str) -> Result<tonic::transport::Channel, String> {
        let endpoints = self.resolver.resolve(service).await?;
        let endpoint = self
            .balancer
            .pick(&endpoints)
            .ok_or_else(|| format!("no available endpoint for '{service}'"))?;
        let mut ep = tonic::transport::Endpoint::from_shared(endpoint)
            .map_err(|e| format!("invalid endpoint: {e}"))?;
        if let Some(timeout) = self.timeout {
            ep = ep.timeout(timeout);
        }
        if let Some(tls) = &self.tls {
            ep = ep
                .tls_config(tls.clone())
                .map_err(|e| format!("invalid tls config: {e}"))?;
        }
        ep.connect()
            .await
            .map_err(|e| format!("grpc connect failed: {e}"))
    }
}

#[derive(Default)]
pub struct GrpcClientBuilder {
    resolver: Option<Arc<dyn ServiceResolver>>,
    tls: Option<TlsConfig>,
    timeout: Option<Duration>,
}

impl GrpcClientBuilder {
    pub fn resolver(mut self, r: impl ServiceResolver + 'static) -> Self {
        self.resolver = Some(Arc::new(r));
        self
    }

    pub fn tls(mut self, tls: TlsConfig) -> Self {
        self.tls = Some(tls);
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    pub fn build(self) -> Result<GrpcClient, String> {
        Ok(GrpcClient {
            resolver: self
                .resolver
                .ok_or_else(|| "resolver is required".to_string())?,
            balancer: Arc::new(RoundRobin::new()),
            tls: self.tls.map(TlsConfig::into_tonic).transpose()?,
            timeout: self.timeout,
        })
    }
}

#[cfg(test)]
mod tests;
