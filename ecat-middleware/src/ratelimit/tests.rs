use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use std::sync::atomic::{AtomicU32, Ordering};
use tower::ServiceExt;

#[tokio::test]
async fn rate_limiter_allows_within_limit() {
    let rl = RateLimiter::new(5, Duration::from_secs(1));
    for _ in 0..5 {
        assert!(rl.allow("test").await);
    }
}

#[tokio::test]
async fn rate_limiter_blocks_over_limit() {
    let rl = RateLimiter::new(2, Duration::from_secs(60));
    assert!(rl.allow("test").await);
    assert!(rl.allow("test").await);
    assert!(!rl.allow("test").await);
}

#[tokio::test]
async fn rate_limiter_separate_keys() {
    let rl = RateLimiter::new(1, Duration::from_secs(60));
    assert!(rl.allow("a").await);
    assert!(rl.allow("b").await);
}

#[tokio::test]
async fn rate_limiter_zero_max_blocks_everything() {
    let rl = RateLimiter::new(0, Duration::from_secs(60));
    assert!(!rl.allow("test").await);
}

#[tokio::test]
async fn memory_store_window_expiry_resets_bucket() {
    let store = MemoryStore::new();
    let window = Duration::from_secs(1);
    assert!(store.check("k", 1, window).await.is_ok());
    assert!(store.check("k", 1, window).await.is_err(), "within window");
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert!(
        store.check("k", 1, window).await.is_ok(),
        "window elapsed, bucket resets"
    );
}

#[tokio::test]
async fn memory_store_sub_second_window_enforced() {
    let store = MemoryStore::new();
    let window = Duration::from_millis(500);
    assert!(store.check("k", 1, window).await.is_ok());
    assert!(
        store.check("k", 1, window).await.is_err(),
        "sub-second window must not collapse to 0s"
    );
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(
        store.check("k", 1, window).await.is_ok(),
        "half-second window resets after expiry"
    );
}

#[tokio::test]
async fn memory_store_max_zero_rejects_even_after_window() {
    let store = MemoryStore::new();
    let window = Duration::from_millis(50);
    assert!(store.check("k", 0, window).await.is_err());
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        store.check("k", 0, window).await.is_err(),
        "max=0 must always reject, including after window reset"
    );
}

#[tokio::test]
async fn memory_store_sweep_bounds_map_size() {
    let store = MemoryStore::new();
    for i in 0..100 {
        store
            .check(&format!("key-{i}"), 10, Duration::from_secs(60))
            .await
            .unwrap();
    }
    assert_eq!(store.inner.lock().await.buckets.len(), 100);
}

#[tokio::test]
async fn memory_store_caps_entry_count() {
    let store = MemoryStore::new();
    let window = Duration::from_secs(60);
    for i in 0..(MAX_ENTRIES + 5) {
        store.check(&format!("k-{i}"), 10, window).await.unwrap();
    }
    let inner = store.inner.lock().await;
    assert_eq!(inner.buckets.len(), MAX_ENTRIES, "entry cap enforced");
    assert!(
        inner
            .buckets
            .contains_key(&format!("k-{}", MAX_ENTRIES + 4))
    );
}

#[test]
fn rate_limit_error_maps_to_429() {
    use axum::response::IntoResponse;
    let resp = RateLimitError("rate limit exceeded".into()).into_response();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[test]
fn layer_constructs() {
    let _layer = RateLimitLayer::new(10, Duration::from_secs(1));
}

#[test]
fn layer_with_custom_key() {
    let _layer = RateLimitLayer::new(5, Duration::from_secs(1))
        .with_key_fn(|_req: &Request<()>| "custom-key".into());
}

#[test]
fn default_key_fn_ignores_forwarded_for_by_default() {
    // 默认不信任代理头：伪造的 X-Forwarded-For 不得改变限流键
    let req = Request::builder()
        .header("x-forwarded-for", "1.2.3.4, 5.6.7.8")
        .body(())
        .unwrap();
    assert_eq!(default_key_fn(&req, false), "global");
}

#[test]
fn default_key_fn_uses_rightmost_forwarded_for_when_trusted() {
    // 最右侧一跳由可信代理追加，最左侧可被客户端伪造。
    let req = Request::builder()
        .header("x-forwarded-for", "1.2.3.4, 5.6.7.8")
        .body(())
        .unwrap();
    assert_eq!(default_key_fn(&req, true), "5.6.7.8");
}

#[test]
fn default_key_fn_ignores_spoofed_leftmost_xff() {
    let req = Request::builder()
        .header("x-forwarded-for", "6.6.6.6, 10.0.0.5")
        .body(())
        .unwrap();
    assert_eq!(default_key_fn(&req, true), "10.0.0.5");
}

#[test]
fn default_key_fn_uses_real_ip_fallback_when_trusted() {
    let req = Request::builder()
        .header("x-real-ip", "9.9.9.9")
        .body(())
        .unwrap();
    assert_eq!(default_key_fn(&req, true), "9.9.9.9");
}

#[test]
fn default_key_fn_global_without_ip_headers() {
    let req = Request::builder().body(()).unwrap();
    assert_eq!(default_key_fn(&req, true), "global");
}

#[test]
fn default_key_fn_prefers_connect_info_over_spoofed_header() {
    let mut req = Request::builder()
        .header("x-forwarded-for", "6.6.6.6")
        .body(())
        .unwrap();
    req.extensions_mut()
        .insert(axum::extract::ConnectInfo(std::net::SocketAddr::from((
            [1, 2, 3, 4],
            5555,
        ))));
    assert_eq!(default_key_fn(&req, true), "1.2.3.4");
    assert_eq!(default_key_fn(&req, false), "1.2.3.4");
}

#[test]
fn trust_proxy_headers_flag_flows_into_layer_key_fn() {
    let layer = RateLimitLayer::new(5, Duration::from_secs(1));
    let req = Request::builder()
        .header("x-forwarded-for", "1.2.3.4")
        .body(Body::empty())
        .unwrap();
    assert_eq!(Arc::clone(&layer.key_fn)(&req), "global");
    let layer = layer.trust_proxy_headers(true);
    assert_eq!(Arc::clone(&layer.key_fn)(&req), "1.2.3.4");
}

#[tokio::test]
async fn rejected_request_never_calls_inner() {
    let calls = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&calls);
    let svc = RateLimitLayer::new(1, Duration::from_secs(60)).layer(tower::service_fn(
        move |_req: Request<Body>| {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                Ok::<_, std::convert::Infallible>(axum::response::Response::new(Body::from("ok")))
            }
        },
    ));

    let resp = svc
        .clone()
        .oneshot(Request::builder().body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let resp = svc
        .oneshot(Request::builder().body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "rejected request must not reach inner service"
    );
}

#[tokio::test]
async fn inner_error_maps_to_500() {
    let svc = RateLimitLayer::new(10, Duration::from_secs(60)).layer(tower::service_fn(
        |_req: Request<Body>| async move {
            Err::<axum::response::Response, std::io::Error>(std::io::Error::other("boom"))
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
    #[derive(Clone)]
    struct NotReady(Arc<AtomicU32>);

    impl Service<Request<Body>> for NotReady {
        type Response = axum::response::Response;
        type Error = std::io::Error;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Err(std::io::Error::other("not ready")))
        }

        fn call(&mut self, _req: Request<Body>) -> Self::Future {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(axum::response::Response::new(Body::from("ok"))) })
        }
    }

    let calls = Arc::new(AtomicU32::new(0));
    let svc = RateLimitLayer::new(10, Duration::from_secs(60)).layer(NotReady(Arc::clone(&calls)));
    let resp = svc
        .oneshot(Request::builder().body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn rate_limit_layer_mounts_on_axum_router() {
    let app = axum::Router::new()
        .route("/", axum::routing::get(|| async { "ok" }))
        .layer(RateLimitLayer::new(1, Duration::from_secs(60)));

    let ok = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    let limited = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(limited.status(), StatusCode::TOO_MANY_REQUESTS);
}
