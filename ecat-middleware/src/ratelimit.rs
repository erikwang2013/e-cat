// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tower::{Layer, Service};

/// How often the in-memory store sweeps expired buckets.
const SWEEP_INTERVAL: Duration = Duration::from_secs(60);
/// Buckets idle for longer than this are removed by the sweep, which keeps
/// the map bounded by the distinct keys seen in the last day.
const MAX_IDLE: Duration = Duration::from_secs(24 * 60 * 60);
/// 内存桶数量上限：达到后用最久未使用逐出，防止海量 key 无限占用内存。
const MAX_ENTRIES: usize = 100_000;

type KeyFn<B> = Arc<dyn Fn(&http::Request<B>) -> String + Send + Sync>;

#[async_trait]
pub trait RateLimitStore: Send + Sync {
    async fn check(&self, key: &str, max: u32, window: Duration) -> Result<(), String>;
}

struct Bucket {
    count: u32,
    window_start: Instant,
    last_seen: Instant,
}

struct MemoryStoreInner {
    buckets: HashMap<String, Bucket>,
    last_sweep: Instant,
}

pub struct MemoryStore {
    inner: Mutex<MemoryStoreInner>,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(MemoryStoreInner {
                buckets: HashMap::new(),
                last_sweep: Instant::now(),
            }),
        }
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl RateLimitStore for MemoryStore {
    async fn check(&self, key: &str, max: u32, window: Duration) -> Result<(), String> {
        if max == 0 {
            return Err("rate limit exceeded".into());
        }
        let mut inner = self.inner.lock().await;
        let now = Instant::now();
        // Lazy expiry cleanup: periodically drop buckets that have been idle
        // longer than MAX_IDLE so the map cannot grow without bound.
        if inner.last_sweep.elapsed() >= SWEEP_INTERVAL {
            let cutoff = now.checked_sub(MAX_IDLE);
            inner
                .buckets
                .retain(|_, b| cutoff.is_none_or(|c| b.last_seen > c));
            inner.last_sweep = now;
        }
        if !inner.buckets.contains_key(key) && inner.buckets.len() >= MAX_ENTRIES {
            // 容量满且要建新桶：逐出最久未使用的桶（O(n) 仅在此路径发生）。
            if let Some(oldest) = inner
                .buckets
                .iter()
                .min_by_key(|(_, b)| b.last_seen)
                .map(|(k, _)| k.clone())
            {
                inner.buckets.remove(&oldest);
            }
        }
        let entry = inner.buckets.entry(key.to_string()).or_insert(Bucket {
            count: 0,
            window_start: now,
            last_seen: now,
        });
        // 与 Redis 实现一致：真实 Duration 比较（支持亚秒窗口），先计数再 > max。
        if entry.window_start.elapsed() >= window {
            entry.count = 0;
            entry.window_start = now;
        }
        entry.count = entry.count.saturating_add(1);
        entry.last_seen = now;
        if entry.count > max {
            return Err("rate limit exceeded".into());
        }
        Ok(())
    }
}

/// Error returned when the rate limit is exceeded. Maps to HTTP 429
/// (Too Many Requests) via `IntoResponse`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitError(pub String);

impl std::fmt::Display for RateLimitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for RateLimitError {}

impl axum::response::IntoResponse for RateLimitError {
    fn into_response(self) -> axum::response::Response {
        (
            axum::http::StatusCode::TOO_MANY_REQUESTS,
            axum::body::Body::from(self.0),
        )
            .into_response()
    }
}

/// Default key extraction: real peer address from `ConnectInfo` (axum::serve
/// 从 TCP 连接填充，客户端无法伪造)。
///
/// `trust_proxy` 为 false（默认）时不信任任何代理头——直连客户端可伪造
/// `X-Forwarded-For` 绕过限流，默认忽略；仅在明确配置
/// [`RateLimitLayer::trust_proxy_headers`] 后（服务确实位于可信代理之后）
/// 才回退解析 `X-Forwarded-For` 的最后一跳（最右侧，由可信代理追加，
/// 最左侧可被客户端伪造）、`X-Real-IP`。均缺失时用共享 `"global"` 桶。
fn default_key_fn<B>(req: &http::Request<B>, trust_proxy: bool) -> String {
    if let Some(axum::extract::ConnectInfo(addr)) = req
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
    {
        return addr.ip().to_string();
    }
    if trust_proxy {
        if let Some(hop) = req
            .headers()
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.rsplit(',').next().map(str::trim))
            .filter(|hop| !hop.is_empty())
        {
            return hop.to_string();
        }
        if let Some(hop) = req
            .headers()
            .get("x-real-ip")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .filter(|hop| !hop.is_empty())
        {
            return hop.to_string();
        }
    }
    "global".into()
}

struct RateLimiter {
    store: Arc<dyn RateLimitStore>,
    max_requests: u32,
    window: Duration,
}

impl RateLimiter {
    fn new(max_requests: u32, window: Duration) -> Self {
        Self::with_store(max_requests, window, Arc::new(MemoryStore::new()))
    }

    fn with_store(max_requests: u32, window: Duration, store: Arc<dyn RateLimitStore>) -> Self {
        Self {
            store,
            max_requests,
            window,
        }
    }

    async fn allow(&self, key: &str) -> bool {
        self.store
            .check(key, self.max_requests, self.window)
            .await
            .is_ok()
    }
}

/// A rate-limiting tower layer.
///
/// 默认请求体类型是 `axum::body::Body`，可直接挂到 axum Router；
/// 需要从其他请求体类型提取 key 时用 [`with_key_fn`](Self::with_key_fn)。
pub struct RateLimitLayer<B = axum::body::Body> {
    limiter: Arc<RateLimiter>,
    max_requests: u32,
    window: Duration,
    key_fn: KeyFn<B>,
}

// 手写 Clone：derive 会加 B: Clone，而 axum::body::Body 不是 Clone。
impl<B> Clone for RateLimitLayer<B> {
    fn clone(&self) -> Self {
        Self {
            limiter: Arc::clone(&self.limiter),
            max_requests: self.max_requests,
            window: self.window,
            key_fn: Arc::clone(&self.key_fn),
        }
    }
}

impl RateLimitLayer<axum::body::Body> {
    pub fn new(max_requests: u32, window: Duration) -> Self {
        Self {
            limiter: Arc::new(RateLimiter::new(max_requests, window)),
            max_requests,
            window,
            key_fn: Arc::new(|req| default_key_fn(req, false)),
        }
    }

    /// 信任 `X-Forwarded-For` / `X-Real-IP` 解析客户端地址。默认关闭：
    /// 这些头可由客户端伪造，仅当服务确定位于可信代理之后时开启。
    pub fn trust_proxy_headers(mut self, trust: bool) -> Self {
        self.key_fn = Arc::new(move |req| default_key_fn(req, trust));
        self
    }
}

impl<B> RateLimitLayer<B> {
    /// Use a shared rate-limit store, e.g. a Redis-backed one
    /// (see the `redis` feature).
    pub fn with_store(mut self, store: Arc<dyn RateLimitStore>) -> Self {
        self.limiter = Arc::new(RateLimiter::with_store(
            self.max_requests,
            self.window,
            store,
        ));
        self
    }

    /// Set a custom key extraction function that receives the full request
    /// (e.g. per-client-IP, per-route, per-user).
    ///
    /// The body type `B2` is inferred from the closure's argument, so write
    /// e.g. `|req: &http::Request<axum::body::Body>| ...`.
    pub fn with_key_fn<B2>(
        self,
        f: impl Fn(&http::Request<B2>) -> String + Send + Sync + 'static,
    ) -> RateLimitLayer<B2> {
        RateLimitLayer {
            limiter: self.limiter,
            max_requests: self.max_requests,
            window: self.window,
            key_fn: Arc::new(f),
        }
    }
}

impl<S, B> Layer<S> for RateLimitLayer<B> {
    type Service = RateLimitService<S, B>;
    fn layer(&self, inner: S) -> Self::Service {
        RateLimitService {
            inner,
            limiter: Arc::clone(&self.limiter),
            key_fn: Arc::clone(&self.key_fn),
            pending_error: None,
        }
    }
}

pub struct RateLimitService<S, B = axum::body::Body> {
    inner: S,
    limiter: Arc<RateLimiter>,
    key_fn: KeyFn<B>,
    pending_error: Option<String>,
}

impl<S: Clone, B> Clone for RateLimitService<S, B> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            limiter: Arc::clone(&self.limiter),
            key_fn: Arc::clone(&self.key_fn),
            pending_error: self.pending_error.clone(),
        }
    }
}

fn internal_error_response() -> axum::response::Response {
    use axum::response::IntoResponse;
    (
        http::StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"internal server error"}"#,
    )
        .into_response()
}

impl<S, B> Service<http::Request<B>> for RateLimitService<S, B>
where
    S: Service<http::Request<B>, Response = axum::response::Response> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: std::fmt::Display + Send + 'static,
    B: Send + 'static,
{
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(Ok(())),
            std::task::Poll::Ready(Err(e)) => {
                tracing::error!(error = %e, "rate limit inner service not ready");
                self.pending_error = Some(e.to_string());
                std::task::Poll::Ready(Ok(()))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let limiter = Arc::clone(&self.limiter);
        let key_fn = Arc::clone(&self.key_fn);
        let key = key_fn(&req);
        let mut inner = self.inner.clone();
        let pending_error = self.pending_error.take();
        Box::pin(async move {
            if pending_error.is_some() {
                return Ok(internal_error_response());
            }
            // 先限流再调用内层：被拒绝的请求绝不触达下游。
            if !limiter.allow(&key).await {
                use axum::response::IntoResponse;
                return Ok(RateLimitError("rate limit exceeded".into()).into_response());
            }
            match inner.call(req).await {
                Ok(resp) => Ok(resp),
                Err(e) => {
                    tracing::error!(error = %e, "rate limit inner service error");
                    Ok(internal_error_response())
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
