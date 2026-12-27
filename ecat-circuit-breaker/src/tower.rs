// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskCtx, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::response::{IntoResponse, Response};
use tower::{Layer, Service};

use crate::breaker::{Breaker, BreakerConfig, BreakerError, Classify, sanitize_config};

#[derive(Clone)]
pub struct CircuitBreakerLayer {
    config: BreakerConfig,
    classify: Option<Classify>,
    /// 在 layer 构造/重建时建一次，`layer()` 只 clone 这个 Arc，
    /// 保证同一 layer 派生的多个 service 共享熔断状态。
    breaker: Arc<Breaker>,
}

impl CircuitBreakerLayer {
    pub fn new() -> Self {
        let config = sanitize_config(BreakerConfig::default());
        let breaker = Arc::new(Breaker::new(config.clone()));
        Self {
            config,
            classify: None,
            breaker,
        }
    }

    /// 配置分类回调：返回 true 的响应视为失败计入窗口（如 HTTP 5xx）。
    /// 默认（不配置）时传输成功的响应一律计成功，与旧行为兼容。
    /// `T` 必须与下游服务响应的具体类型一致；不一致时安全降级为成功。
    pub fn classify<F, T>(mut self, f: F) -> Self
    where
        T: 'static,
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        self.classify = Some(Arc::new(move |resp: &dyn std::any::Any| {
            resp.downcast_ref::<T>().map(&f).unwrap_or(false)
        }));
        self.rebuild();
        self
    }

    pub fn failure_ratio(mut self, ratio: f64) -> Self {
        self.config.failure_ratio = ratio;
        self.rebuild();
        self
    }

    pub fn window(mut self, window: Duration) -> Self {
        self.config.window = window;
        self.rebuild();
        self
    }

    pub fn half_open_probes(mut self, probes: u32) -> Self {
        self.config.half_open_probes = probes;
        self.rebuild();
        self
    }

    pub fn open_duration(mut self, duration: Duration) -> Self {
        self.config.open_duration = duration;
        self.rebuild();
        self
    }

    fn rebuild(&mut self) {
        self.config = sanitize_config(self.config.clone());
        self.breaker =
            Arc::new(Breaker::new(self.config.clone()).with_classify(self.classify.clone()));
    }
}

impl Default for CircuitBreakerLayer {
    fn default() -> Self {
        Self::new()
    }
}

impl<S> Layer<S> for CircuitBreakerLayer {
    type Service = CircuitBreakerService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        CircuitBreakerService {
            inner,
            breaker: Arc::clone(&self.breaker),
            pending_error: None,
        }
    }
}

#[derive(Clone)]
pub struct CircuitBreakerService<S> {
    inner: S,
    breaker: Arc<Breaker>,
    pending_error: Option<String>,
}

fn internal_error_response() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"internal server error"}"#,
    )
        .into_response()
}

fn service_unavailable_response(message: &str) -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        format!(r#"{{"error":"{message}"}}"#),
    )
        .into_response()
}

impl<S> Service<Request<Body>> for CircuitBreakerService<S>
where
    S: Service<Request<Body>, Response = Response> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: std::fmt::Display + Send + 'static,
{
    type Response = Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut TaskCtx<'_>) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => {
                tracing::error!(error = %e, "circuit breaker inner service not ready");
                self.pending_error = Some(e.to_string());
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: Request<Body>) -> Self::Future {
        if let Some(err) = self.pending_error.take() {
            tracing::error!(error = %err, "circuit breaker inner service had pending error");
            return Box::pin(async move { Ok(internal_error_response()) });
        }
        let mut inner = self.inner.clone();
        let breaker = Arc::clone(&self.breaker);

        Box::pin(async move {
            match breaker.call(move || inner.call(req)).await {
                Ok(resp) => Ok(resp),
                Err(BreakerError::Open) => {
                    Ok(service_unavailable_response("circuit breaker is open"))
                }
                Err(BreakerError::ProbesExhausted) => Ok(service_unavailable_response(
                    "circuit breaker: too many probes",
                )),
                Err(BreakerError::Inner(e)) => {
                    tracing::error!(error = %e, "circuit breaker inner service error");
                    Ok(internal_error_response())
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
