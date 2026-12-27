// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use axum::body::Body;
use axum::response::{IntoResponse, Response};
use http::{Request, StatusCode};
use std::future::Future;
use std::pin::Pin;
use tower::{Layer, Service};
use tracing::Instrument;

#[derive(Clone)]
pub struct RecoveryLayer;

impl<S> Layer<S> for RecoveryLayer {
    type Service = RecoveryService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        RecoveryService {
            inner,
            pending_error: None,
        }
    }
}

#[derive(Clone)]
pub struct RecoveryService<S> {
    inner: S,
    pending_error: Option<String>,
}

fn internal_error_response() -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        r#"{"error":"internal server error"}"#,
    )
        .into_response()
}

impl<S> Service<Request<Body>> for RecoveryService<S>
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
                tracing::error!(error = %e, "recovery inner service not ready");
                self.pending_error = Some(e.to_string());
                std::task::Poll::Ready(Ok(()))
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn call(&mut self, req: Request<Body>) -> Self::Future {
        if let Some(err) = self.pending_error.take() {
            tracing::error!(error = %err, "recovery inner service had pending error");
            return Box::pin(async move { Ok(internal_error_response()) });
        }
        let span = tracing::Span::current();
        let fut = self.inner.call(req);
        Box::pin(async move {
            match tokio::task::spawn(fut.instrument(span)).await {
                Ok(Ok(response)) => Ok(response),
                Ok(Err(e)) => {
                    tracing::error!(error = %e, "recovery inner service error");
                    Ok(internal_error_response())
                }
                Err(e) => {
                    tracing::error!(error = %e, "recovery task panicked");
                    Ok(internal_error_response())
                }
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
    fn layer_constructs() {
        let _layer = RecoveryLayer;
    }

    #[test]
    fn layer_wraps_service() {
        let layer = RecoveryLayer;
        let _svc = layer.layer(EchoService);
    }

    #[tokio::test]
    async fn calls_inner_service() {
        let layer = RecoveryLayer;
        let mut svc = layer.layer(EchoService);
        let resp = svc
            .call(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    /// 内层任务 panic 必须转换为 500 响应，不能向调用方传播 panic。
    #[tokio::test]
    async fn inner_panic_becomes_500_response() {
        struct PanicService;
        impl Service<Request<Body>> for PanicService {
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
                Box::pin(async { panic!("boom") })
            }
        }

        let layer = RecoveryLayer;
        let mut svc = layer.layer(PanicService);
        let resp = svc
            .call(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn inner_error_maps_to_500() {
        let svc = RecoveryLayer.layer(tower::service_fn(|_req: Request<Body>| async move {
            Err::<Response, std::io::Error>(std::io::Error::other("boom"))
        }));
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
        let svc = RecoveryLayer.layer(NotReady(Arc::clone(&calls)));
        let resp = svc
            .oneshot(Request::builder().body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn recovery_layer_mounts_on_axum_router() {
        let app = axum::Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .layer(RecoveryLayer);
        let resp = app
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        async fn boom() -> &'static str {
            panic!("handler boom")
        }
        let panic_app = axum::Router::new()
            .route("/panic", axum::routing::get(boom))
            .layer(RecoveryLayer);
        let resp = panic_app
            .oneshot(
                Request::builder()
                    .uri("/panic")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
}
