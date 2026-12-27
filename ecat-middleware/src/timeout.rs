// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use http::{Request, StatusCode};
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;
use tower::{Layer, Service};

#[derive(Clone)]
pub struct TimeoutLayer {
    timeout: Duration,
}

impl TimeoutLayer {
    pub fn new(timeout: Duration) -> Self {
        Self { timeout }
    }
}

impl<S> Layer<S> for TimeoutLayer {
    type Service = TimeoutService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        TimeoutService {
            inner,
            timeout: self.timeout,
            pending_error: None,
        }
    }
}

#[derive(Clone)]
pub struct TimeoutService<S> {
    inner: S,
    timeout: Duration,
    pending_error: Option<String>,
}

fn internal_error_response() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"internal server error"}"#,
    )
        .into_response()
}

impl<S> Service<Request<Body>> for TimeoutService<S>
where
    S: Service<Request<Body>, Response = Response> + Send + 'static,
    S::Future: Send + 'static,
    S::Error: std::fmt::Display + Send + 'static,
{
    type Response = Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            std::task::Poll::Ready(Ok(())) => std::task::Poll::Ready(Ok(())),
            std::task::Poll::Ready(Err(e)) => {
                tracing::error!(error = %e, "timeout inner service not ready");
                self.pending_error = Some(e.to_string());
                std::task::Poll::Ready(Ok(()))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn call(&mut self, req: Request<Body>) -> Self::Future {
        if let Some(err) = self.pending_error.take() {
            tracing::error!(error = %err, "timeout inner service had pending error");
            return Box::pin(async move { Ok(internal_error_response()) });
        }
        let fut = self.inner.call(req);
        let timeout = self.timeout;
        Box::pin(async move {
            match tokio::time::timeout(timeout, fut).await {
                Ok(Ok(resp)) => Ok(resp),
                Ok(Err(e)) => {
                    tracing::error!(error = %e, "timeout inner service error");
                    Ok(internal_error_response())
                }
                Err(_) => Ok((
                    StatusCode::REQUEST_TIMEOUT,
                    r#"{"error":"request timed out"}"#,
                )
                    .into_response()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    #[derive(Clone)]
    struct EchoService;

    impl Service<Request<Body>> for EchoService {
        type Response = Response;
        type Error = std::io::Error;
        type Future = Pin<Box<dyn Future<Output = Result<Response, std::io::Error>> + Send>>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, _req: Request<Body>) -> Self::Future {
            Box::pin(async move { Ok(Response::new(Body::from("hello"))) })
        }
    }

    #[test]
    fn layer_constructs_with_duration() {
        let layer = TimeoutLayer::new(Duration::from_secs(30));
        let _svc = layer.layer(EchoService);
    }

    #[test]
    fn layer_clones() {
        let layer = TimeoutLayer::new(Duration::from_millis(500));
        let _layer2 = layer.clone();
    }

    #[tokio::test]
    async fn calls_inner_service_within_timeout() {
        let layer = TimeoutLayer::new(Duration::from_secs(5));
        let mut svc = layer.layer(EchoService);
        let resp = svc
            .call(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn times_out_slow_service_with_408() {
        #[derive(Clone)]
        struct SlowService;

        impl Service<Request<Body>> for SlowService {
            type Response = Response;
            type Error = std::io::Error;
            type Future = Pin<Box<dyn Future<Output = Result<Response, std::io::Error>> + Send>>;

            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Ok(()))
            }

            fn call(&mut self, _req: Request<Body>) -> Self::Future {
                Box::pin(async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok(Response::new(Body::from("done")))
                })
            }
        }

        let layer = TimeoutLayer::new(Duration::from_millis(10));
        let mut svc = layer.layer(SlowService);
        let resp = svc
            .call(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::REQUEST_TIMEOUT);
    }

    #[tokio::test]
    async fn inner_error_maps_to_500() {
        let svc = TimeoutLayer::new(Duration::from_secs(5)).layer(tower::service_fn(
            |_req: Request<Body>| async move {
                Err::<Response, std::io::Error>(std::io::Error::other("boom"))
            },
        ));
        let resp = svc
            .oneshot(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    /// poll_ready 返回 Err 时记下错误，下一次 call 直接 500，不调用内层。
    #[tokio::test]
    async fn poll_ready_error_yields_500_without_calling_inner() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU32, Ordering};

        #[derive(Clone)]
        struct NotReady(Arc<AtomicU32>);

        impl Service<Request<Body>> for NotReady {
            type Response = Response;
            type Error = std::io::Error;
            type Future = Pin<Box<dyn Future<Output = Result<Response, std::io::Error>> + Send>>;

            fn poll_ready(
                &mut self,
                _cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Result<(), Self::Error>> {
                std::task::Poll::Ready(Err(std::io::Error::other("not ready")))
            }

            fn call(&mut self, _req: Request<Body>) -> Self::Future {
                self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(Response::new(Body::from("ok"))) })
            }
        }

        let calls = Arc::new(AtomicU32::new(0));
        let svc = TimeoutLayer::new(Duration::from_secs(5)).layer(NotReady(Arc::clone(&calls)));
        let resp = svc
            .oneshot(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn timeout_layer_mounts_on_axum_router() {
        let app = axum::Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .layer(TimeoutLayer::new(Duration::from_secs(5)));
        let resp = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        let slow_app = axum::Router::new()
            .route(
                "/slow",
                axum::routing::get(|| async {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    "late"
                }),
            )
            .layer(TimeoutLayer::new(Duration::from_millis(10)));
        let resp = slow_app
            .oneshot(Request::builder().uri("/slow").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::REQUEST_TIMEOUT);
    }
}
