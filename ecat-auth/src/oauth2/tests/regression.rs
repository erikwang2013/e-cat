use super::*;

/// 自定义 claim 只要在白名单内，miss 与 hit 都存在（不再"首次出现后消失"）。
#[tokio::test]
async fn custom_claim_present_on_both_miss_and_hit() {
    static COUNT: AtomicUsize = AtomicUsize::new(0);
    let url = spawn_introspection_server_with(
        &COUNT,
        serde_json::json!({"active": true, "sub": "user-1",
                "tenant": "acme", "secret": "hidden"}),
    )
    .await;
    let cfg = OAuth2Layer::new(url, "cid", "csecret")
        .unwrap()
        .cache_ttl(60)
        .cache_claims_whitelist(["tenant"]);

    let miss = introspect_token(&cfg, "tok-1").await.unwrap();
    let hit = introspect_token(&cfg, "tok-1").await.unwrap();
    assert_eq!(COUNT.load(Ordering::SeqCst), 1, "second call hits cache");
    assert_eq!(miss.extra.get("tenant"), Some(&serde_json::json!("acme")));
    assert_eq!(hit.extra.get("tenant"), Some(&serde_json::json!("acme")));
    assert!(!miss.extra.contains_key("secret"));
    assert!(!hit.extra.contains_key("secret"));
}

/// 过期 token 不得从缓存返回：命中路径检查 exp，过期后重新 introspection
/// 并拒绝已过期 claims。
#[tokio::test]
async fn expired_token_not_returned_from_cache() {
    static COUNT: AtomicUsize = AtomicUsize::new(0);
    let exp = now_unix_secs() + 2;
    let url = spawn_introspection_server_with(
        &COUNT,
        serde_json::json!({"active": true, "sub": "user-1", "exp": exp}),
    )
    .await;
    let cfg = OAuth2Layer::new(url, "cid", "csecret")
        .unwrap()
        .cache_ttl(60);

    let first = introspect_token(&cfg, "tok-1").await.unwrap();
    assert_eq!(first.sub, "user-1");
    assert_eq!(COUNT.load(Ordering::SeqCst), 1);
    assert!(
        cfg.cache
            .read()
            .await
            .entries
            .contains_key(&cache_key("tok-1")),
        "token should be cached while valid"
    );

    tokio::time::sleep(std::time::Duration::from_millis(2200)).await;
    let err = introspect_token(&cfg, "tok-1").await.unwrap_err();
    assert!(err.contains("expired"), "unexpected error: {err}");
    assert_eq!(
        COUNT.load(Ordering::SeqCst),
        2,
        "expired cache entry must re-introspect, not be served from cache"
    );
}

/// OAuth2 层可挂载到 axum Router（Error = Infallible）。
#[tokio::test]
async fn oauth2_layer_mounts_on_axum_router() {
    use tower::ServiceExt;
    static COUNT: AtomicUsize = AtomicUsize::new(0);
    let url = spawn_introspection_server(&COUNT).await;
    let layer = OAuth2Layer::new(url, "cid", "csecret").unwrap();
    let app = axum::Router::new()
        .route("/", axum::routing::get(|| async { "ok" }))
        .layer(layer);

    let ok = app
        .clone()
        .oneshot(
            http::Request::builder()
                .uri("/")
                .header("Authorization", "Bearer tok-1")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    let unauthorized = app
        .oneshot(
            http::Request::builder()
                .uri("/")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
}

/// poll_ready 返回 Err 时记下错误，下一次 call 直接 500，不调用内层。
#[tokio::test]
async fn poll_ready_error_yields_500_without_calling_inner() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[derive(Clone)]
    struct NotReady(Arc<AtomicU32>);

    impl Service<Request<axum::body::Body>> for NotReady {
        type Response = Response<axum::body::Body>;
        type Error = std::io::Error;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(
            &mut self,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Err(std::io::Error::other("not ready")))
        }

        fn call(&mut self, _req: Request<axum::body::Body>) -> Self::Future {
            self.0.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(Response::new(axum::body::Body::from("ok"))) })
        }
    }

    let calls = Arc::new(AtomicU32::new(0));
    let layer = OAuth2Layer::new("https://example.invalid/introspect", "cid", "csecret").unwrap();
    let svc = layer.layer(NotReady(Arc::clone(&calls)));
    let resp = tower::ServiceExt::oneshot(
        svc,
        Request::builder().body(axum::body::Body::empty()).unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
