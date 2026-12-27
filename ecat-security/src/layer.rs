// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use crate::{SecurityError, SecurityScanner, evaluate, request_parts};
use axum::response::IntoResponse;
use http::{Request, StatusCode};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskCtx, Poll};

fn internal_error_response() -> axum::response::Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"internal server error"}"#,
    )
        .into_response()
}

// ── Tower Layer ──

#[derive(Clone)]
pub struct SecurityLayer {
    scanner: Arc<SecurityScanner>,
}

impl SecurityLayer {
    pub fn new() -> Self {
        Self {
            scanner: Arc::new(SecurityScanner::new()),
        }
    }

    /// 使用自定义配置的扫描器（如自定义 blocked_attack_types）。
    pub fn with_scanner(scanner: SecurityScanner) -> Self {
        Self {
            scanner: Arc::new(scanner),
        }
    }

    /// 配置拦截的 attack_type 集合（重建默认扫描器）。
    pub fn blocked_attack_types<I, S>(self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::with_scanner(SecurityScanner::new().blocked_attack_types(types))
    }
}

impl Default for SecurityLayer {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> tower::Layer<S> for SecurityLayer {
    type Service = SecurityService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        SecurityService {
            inner,
            scanner: Arc::clone(&self.scanner),
            pending_error: None,
        }
    }
}

#[derive(Clone)]
pub struct SecurityService<S> {
    inner: S,
    scanner: Arc<SecurityScanner>,
    pending_error: Option<String>,
}

impl<S, B> tower::Service<Request<B>> for SecurityService<S>
where
    S: tower::Service<Request<B>> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    // 拦截/错误时直接返回 HTTP 响应而非 Err（axum Router 要求 Error=Infallible）。
    S::Response: From<axum::response::Response> + Send,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut TaskCtx<'_>) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => {
                let e: Box<dyn std::error::Error + Send + Sync> = e.into();
                tracing::error!(error = %e, "security inner service not ready");
                self.pending_error = Some(e.to_string());
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: Request<B>) -> Self::Future {
        if self.pending_error.take().is_some() {
            let resp: S::Response = internal_error_response().into();
            return Box::pin(async move { Ok(resp) });
        }
        let scanner = Arc::clone(&self.scanner);
        let parts = request_parts(&req);
        let strings: Vec<&str> = parts.iter().map(|s| s.as_str()).collect();
        let results = scanner.scan_parts(&strings);

        if let Some(err) = evaluate(&results, scanner.blocked_types()) {
            let resp: S::Response = err.into_response().into();
            return Box::pin(async move { Ok(resp) });
        }

        let fut = self.inner.call(req);
        Box::pin(async move {
            match fut.await {
                Ok(resp) => Ok(resp),
                Err(e) => {
                    let e: Box<dyn std::error::Error + Send + Sync> = e.into();
                    tracing::error!(error = %e, "security inner service error");
                    let resp: S::Response = internal_error_response().into();
                    Ok(resp)
                }
            }
        })
    }
}

// ── Body-scanning variant ──

/// Tower layer that scans URI, headers, **and** the request body.
///
/// The body is read exactly once (up to [`body_limit`](Self::body_limit)
/// bytes) and passed through to the inner service, so handlers still receive
/// the full payload. Use this instead of [`SecurityLayer`] when request
/// bodies must also be checked for SQLi/XSS payloads.
#[derive(Clone)]
pub struct SecurityBodyLayer {
    scanner: Arc<SecurityScanner>,
    pub(crate) body_limit: usize,
}

impl SecurityBodyLayer {
    pub fn new() -> Self {
        Self {
            scanner: Arc::new(SecurityScanner::new()),
            body_limit: 1024 * 1024,
        }
    }

    /// Maximum body size (in bytes) that will be buffered and scanned.
    /// Larger bodies are rejected with a 413 (Payload Too Large) rather
    /// than buffered.
    pub fn body_limit(mut self, limit: usize) -> Self {
        self.body_limit = limit;
        self
    }

    /// 使用自定义配置的扫描器（如自定义 blocked_attack_types）。
    pub fn with_scanner(scanner: SecurityScanner) -> Self {
        Self {
            scanner: Arc::new(scanner),
            body_limit: 1024 * 1024,
        }
    }

    /// 配置拦截的 attack_type 集合（重建默认扫描器）。
    pub fn blocked_attack_types<I, S>(self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            scanner: Arc::new(SecurityScanner::new().blocked_attack_types(types)),
            body_limit: self.body_limit,
        }
    }
}

impl Default for SecurityBodyLayer {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> tower::Layer<S> for SecurityBodyLayer {
    type Service = SecurityBodyService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        SecurityBodyService {
            inner,
            scanner: Arc::clone(&self.scanner),
            body_limit: self.body_limit,
            pending_error: None,
        }
    }
}

#[derive(Clone)]
pub struct SecurityBodyService<S> {
    inner: S,
    scanner: Arc<SecurityScanner>,
    body_limit: usize,
    pending_error: Option<String>,
}

impl<S> tower::Service<Request<axum::body::Body>> for SecurityBodyService<S>
where
    S: tower::Service<Request<axum::body::Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    S::Response: From<axum::response::Response> + Send,
{
    type Response = S::Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut TaskCtx<'_>) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => {
                let e: Box<dyn std::error::Error + Send + Sync> = e.into();
                tracing::error!(error = %e, "security body inner service not ready");
                self.pending_error = Some(e.to_string());
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: Request<axum::body::Body>) -> Self::Future {
        if self.pending_error.take().is_some() {
            let resp: S::Response = internal_error_response().into();
            return Box::pin(async move { Ok(resp) });
        }
        let scanner = Arc::clone(&self.scanner);
        let body_limit = self.body_limit;
        let mut inner = self.inner.clone();
        let parts = request_parts(&req);
        let strings: Vec<&str> = parts.iter().map(|s| s.as_str()).collect();
        let header_results = scanner.scan_parts(&strings);

        // 先判 header/URI：命中即拒绝，不读取 body。
        if let Some(err) = evaluate(&header_results, scanner.blocked_types()) {
            let resp: S::Response = err.into_response().into();
            return Box::pin(async move { Ok(resp) });
        }

        Box::pin(async move {
            let (parts, body) = req.into_parts();
            // Read the body exactly once; the collected bytes become the new
            // body so downstream handlers can still access the payload.
            let bytes = match axum::body::to_bytes(body, body_limit).await {
                Ok(bytes) => bytes,
                Err(e) => {
                    // LengthLimitError = 超限：413；其余读体错误为 500
                    let inner_err: Box<dyn std::error::Error + Send + Sync> = e.into_inner();
                    let err = if inner_err
                        .downcast_ref::<http_body_util::LengthLimitError>()
                        .is_some()
                    {
                        SecurityError::BodyTooLarge
                    } else {
                        SecurityError::Inner(inner_err)
                    };
                    let resp: S::Response = err.into_response().into();
                    return Ok(resp);
                }
            };

            if let Some(err) = evaluate(&scanner.scan_body(&bytes), scanner.blocked_types()) {
                let resp: S::Response = err.into_response().into();
                return Ok(resp);
            }

            let req = Request::from_parts(parts, axum::body::Body::from(bytes));
            match inner.call(req).await {
                Ok(resp) => Ok(resp),
                Err(e) => {
                    let e: Box<dyn std::error::Error + Send + Sync> = e.into();
                    tracing::error!(error = %e, "security body inner service error");
                    let resp: S::Response = internal_error_response().into();
                    Ok(resp)
                }
            }
        })
    }
}
