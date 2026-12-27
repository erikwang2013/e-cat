use super::*;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use std::sync::atomic::{AtomicU32, Ordering};
use tower::ServiceExt;

fn post(path: &str, key: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header("idempotency-key", key)
        .body(Body::from(body.to_string()))
        .unwrap()
}

/// Service whose handler increments `calls` and returns `attempt-{n}`, with
/// optional `started`/`release` gates on the first call.
#[derive(Clone)]
struct GatedService {
    calls: Arc<AtomicU32>,
    started: Option<Arc<tokio::sync::Notify>>,
    release: Option<Arc<tokio::sync::Notify>>,
}

fn gated_service(
    calls: Arc<AtomicU32>,
    started: Option<Arc<tokio::sync::Notify>>,
    release: Option<Arc<tokio::sync::Notify>>,
) -> GatedService {
    GatedService {
        calls,
        started,
        release,
    }
}

impl Service<Request<Body>> for GatedService {
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: Request<Body>) -> Self::Future {
        let calls = Arc::clone(&self.calls);
        let started = self.started.clone();
        let release = self.release.clone();
        Box::pin(async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                if let Some(started) = started {
                    started.notify_one();
                }
                if let Some(release) = release {
                    release.notified().await;
                }
            }
            Ok(axum::response::Response::new(Body::from(format!(
                "attempt-{n}"
            ))))
        })
    }
}

#[tokio::test]
async fn passes_through_without_key_header() {
    let calls = Arc::new(AtomicU32::new(0));
    let svc = IdempotencyLayer::new().layer(gated_service(Arc::clone(&calls), None, None));
    for _ in 0..2 {
        let req = Request::builder()
            .method(Method::POST)
            .uri("/x")
            .body(Body::empty())
            .unwrap();
        let resp = svc.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn unmonitored_method_passes_through() {
    let calls = Arc::new(AtomicU32::new(0));
    let svc = IdempotencyLayer::new().layer(gated_service(Arc::clone(&calls), None, None));
    for _ in 0..2 {
        let req = Request::builder()
            .method(Method::GET)
            .uri("/x")
            .header("idempotency-key", "k")
            .body(Body::empty())
            .unwrap();
        let resp = svc.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(resp.headers().get("idempotency-replayed").is_none());
    }
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn replays_completed_response_without_calling_handler() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let svc = IdempotencyLayer::new().layer(tower::service_fn(move |_req: Request<Body>| {
        let c = Arc::clone(&c);
        async move {
            let n = c.fetch_add(1, Ordering::SeqCst);
            let mut resp = axum::response::Response::new(Body::from(format!("created-{n}")));
            *resp.status_mut() = StatusCode::CREATED;
            resp.headers_mut()
                .insert("x-custom", HeaderValue::from_static("v1"));
            Ok::<_, std::convert::Infallible>(resp)
        }
    }));
    let first = svc
        .clone()
        .oneshot(post("/items", "k1", "data"))
        .await
        .unwrap();
    assert_eq!(first.status(), StatusCode::CREATED);
    assert!(first.headers().get("idempotency-replayed").is_none());
    let first_body = axum::body::to_bytes(first.into_body(), 1024).await.unwrap();
    assert_eq!(&first_body[..], b"created-0");

    let second = svc.oneshot(post("/items", "k1", "data")).await.unwrap();
    assert_eq!(second.status(), StatusCode::CREATED);
    assert_eq!(second.headers().get("x-custom").unwrap(), "v1");
    assert_eq!(
        second.headers().get("idempotency-replayed").unwrap(),
        "true"
    );
    let second_body = axum::body::to_bytes(second.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(&second_body[..], b"created-0");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idempotency_layer_mounts_on_axum_router() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let app = axum::Router::new()
        .route(
            "/pay",
            axum::routing::post(move |body: String| {
                let c = Arc::clone(&c);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    format!("paid:{body}")
                }
            }),
        )
        .layer(IdempotencyLayer::new());
    let req = || {
        Request::builder()
            .method(Method::POST)
            .uri("/pay")
            .header("idempotency-key", "order-1")
            .body(Body::from("10"))
            .unwrap()
    };
    let first = app.clone().oneshot(req()).await.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first_body = axum::body::to_bytes(first.into_body(), 1024).await.unwrap();
    assert_eq!(&first_body[..], b"paid:10");

    let second = app.oneshot(req()).await.unwrap();
    assert_eq!(
        second.headers().get("idempotency-replayed").unwrap(),
        "true"
    );
    let second_body = axum::body::to_bytes(second.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(&second_body[..], b"paid:10");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn concurrent_duplicate_returns_409_without_calling_handler() {
    let calls = Arc::new(AtomicU32::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let svc = IdempotencyLayer::new().layer(gated_service(
        Arc::clone(&calls),
        Some(Arc::clone(&started)),
        Some(Arc::clone(&release)),
    ));
    let first_task = tokio::spawn({
        let svc = svc.clone();
        async move { svc.oneshot(post("/items", "k", "x")).await.unwrap() }
    });
    started.notified().await;
    let dup = svc.clone().oneshot(post("/items", "k", "x")).await.unwrap();
    assert_eq!(dup.status(), StatusCode::CONFLICT);
    assert_eq!(dup.headers().get(http::header::RETRY_AFTER).unwrap(), "30");
    let body = axum::body::to_bytes(dup.into_body(), 1024).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("already in progress"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    release.notify_one();
    let first = first_task.await.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
}

#[tokio::test]
async fn cancelled_first_request_releases_claim() {
    let calls = Arc::new(AtomicU32::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let c = Arc::clone(&calls);
    let started_h = Arc::clone(&started);
    let svc = IdempotencyLayer::new().layer(tower::service_fn(move |_req: Request<Body>| {
        let c = Arc::clone(&c);
        let started_h = Arc::clone(&started_h);
        async move {
            if c.fetch_add(1, Ordering::SeqCst) == 0 {
                started_h.notify_one();
                std::future::pending::<()>().await;
            }
            Ok::<_, std::convert::Infallible>(axum::response::Response::new(Body::from("ok")))
        }
    }));
    let task = tokio::spawn({
        let svc = svc.clone();
        async move { svc.oneshot(post("/items", "k", "x")).await.unwrap() }
    });
    started.notified().await;
    task.abort();
    let _ = task.await;
    let retry = svc.oneshot(post("/items", "k", "x")).await.unwrap();
    assert_eq!(retry.status(), StatusCode::OK);
    let body = axum::body::to_bytes(retry.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"ok");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn inner_error_returns_500_and_releases_claim() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let svc = IdempotencyLayer::new().layer(tower::service_fn(move |_req: Request<Body>| {
        let c = Arc::clone(&c);
        async move {
            if c.fetch_add(1, Ordering::SeqCst) == 0 {
                return Err(std::io::Error::other("boom"));
            }
            Ok(axum::response::Response::new(Body::from("recovered")))
        }
    }));
    let first = svc.clone().oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(first.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let second = svc.oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let body = axum::body::to_bytes(second.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(&body[..], b"recovered");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn oversized_response_is_not_cached_and_releases_claim() {
    let calls = Arc::new(AtomicU32::new(0));
    let c = Arc::clone(&calls);
    let svc = IdempotencyLayer::new()
        .with_max_body_bytes(4)
        .layer(tower::service_fn(move |_req: Request<Body>| {
            let c = Arc::clone(&c);
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok::<_, std::convert::Infallible>(axum::response::Response::new(Body::from(
                    "0123456789",
                )))
            }
        }));
    let first = svc.clone().oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    assert!(first.headers().get("idempotency-replayed").is_none());
    let body = axum::body::to_bytes(first.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"0123456789");
    let second = svc.oneshot(post("/x", "k", "b")).await.unwrap();
    assert!(second.headers().get("idempotency-replayed").is_none());
    let body = axum::body::to_bytes(second.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(&body[..], b"0123456789");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn fingerprint_mismatch_returns_409_without_calling_handler() {
    let calls = Arc::new(AtomicU32::new(0));
    let svc = IdempotencyLayer::new().layer(gated_service(Arc::clone(&calls), None, None));
    let first = svc.clone().oneshot(post("/a?x=1", "k", "b")).await.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let query = svc.clone().oneshot(post("/a?x=2", "k", "b")).await.unwrap();
    assert_eq!(query.status(), StatusCode::CONFLICT);
    let path = svc.oneshot(post("/b?x=1", "k", "b")).await.unwrap();
    assert_eq!(path.status(), StatusCode::CONFLICT);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn stale_lease_takeover_and_owner_fencing_in_middleware() {
    let calls = Arc::new(AtomicU32::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let svc = IdempotencyLayer::new()
        .with_lease_ttl(Duration::from_millis(40))
        .layer(gated_service(
            Arc::clone(&calls),
            Some(Arc::clone(&started)),
            Some(Arc::clone(&release)),
        ));
    let first_task = tokio::spawn({
        let svc = svc.clone();
        async move { svc.oneshot(post("/x", "k", "b")).await.unwrap() }
    });
    started.notified().await;
    tokio::time::sleep(Duration::from_millis(80)).await;
    let second = svc.clone().oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(second.status(), StatusCode::OK);
    let body = axum::body::to_bytes(second.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(&body[..], b"attempt-1");

    // Stale owner finishes late: its complete must be fenced.
    release.notify_one();
    let first = first_task.await.unwrap();
    let body = axum::body::to_bytes(first.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"attempt-0");

    let third = svc.oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(third.headers().get("idempotency-replayed").unwrap(), "true");
    let body = axum::body::to_bytes(third.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"attempt-1");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn custom_header_name_and_methods() {
    let calls = Arc::new(AtomicU32::new(0));
    let svc = IdempotencyLayer::new()
        .with_header_name(HeaderName::from_static("x-request-id"))
        .with_methods([Method::GET])
        .layer(gated_service(Arc::clone(&calls), None, None));
    let get = || {
        Request::builder()
            .method(Method::GET)
            .uri("/x")
            .header("x-request-id", "k")
            .body(Body::empty())
            .unwrap()
    };
    let first = svc.clone().oneshot(get()).await.unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let second = svc.oneshot(get()).await.unwrap();
    assert_eq!(
        second.headers().get("idempotency-replayed").unwrap(),
        "true"
    );
    // POST is no longer monitored and the default header is ignored.
    let svc2 = IdempotencyLayer::new()
        .with_header_name(HeaderName::from_static("x-request-id"))
        .with_methods([Method::GET])
        .layer(gated_service(Arc::clone(&calls), None, None));
    for _ in 0..2 {
        let req = Request::builder()
            .method(Method::POST)
            .uri("/x")
            .header("x-request-id", "k")
            .body(Body::empty())
            .unwrap();
        svc2.clone().oneshot(req).await.unwrap();
    }
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

struct FailingStore;

#[async_trait::async_trait]
impl IdempotencyStore for FailingStore {
    async fn claim(
        &self,
        _key: &str,
        _owner: &str,
        _fingerprint: &str,
        _lease: Duration,
    ) -> Result<Claim, String> {
        Err("boom".into())
    }
    async fn complete(
        &self,
        _key: &str,
        _owner: &str,
        _response: &StoredResponse,
        _ttl: Duration,
    ) -> Result<bool, String> {
        Err("boom".into())
    }
    async fn release(&self, _key: &str, _owner: &str) -> Result<(), String> {
        Ok(())
    }
    fn release_detached(&self, _key: String, _owner: String) {}
}

#[tokio::test]
async fn store_claim_error_returns_500_without_calling_inner() {
    let calls = Arc::new(AtomicU32::new(0));
    let svc = IdempotencyLayer::new()
        .with_store(Arc::new(FailingStore))
        .layer(gated_service(Arc::clone(&calls), None, None));
    let resp = svc.oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
    assert!(String::from_utf8_lossy(&body).contains("idempotency store unavailable"));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn poll_ready_error_yields_500_without_calling_inner() {
    #[derive(Clone)]
    struct NotReady(Arc<AtomicU32>);

    impl Service<Request<Body>> for NotReady {
        type Response = axum::response::Response;
        type Error = std::io::Error;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Err(std::io::Error::other("not ready")))
        }

        fn call(&mut self, _req: Request<Body>) -> Self::Future {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(axum::response::Response::new(Body::from("ok"))) })
        }
    }

    let calls = Arc::new(AtomicU32::new(0));
    let svc = IdempotencyLayer::new().layer(NotReady(Arc::clone(&calls)));
    let resp = svc.oneshot(post("/x", "k", "b")).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
