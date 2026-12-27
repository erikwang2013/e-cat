use super::*;
use crate::breaker::BreakerState;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tower::ServiceExt;

fn req() -> Request<Body> {
    Request::builder().uri("/").body(Body::empty()).unwrap()
}

fn response(status: StatusCode) -> Response {
    Response::builder()
        .status(status)
        .body(Body::empty())
        .unwrap()
}

#[test]
fn layer_defaults() {
    let layer = CircuitBreakerLayer::new();
    assert!((layer.config.failure_ratio - 0.5).abs() < f64::EPSILON);
    assert_eq!(layer.config.window, Duration::from_secs(30));
    assert_eq!(layer.config.half_open_probes, 3);
    assert_eq!(layer.config.open_duration, Duration::from_secs(10));
}

#[test]
fn layer_builder_methods() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.8)
        .window(Duration::from_secs(10))
        .half_open_probes(5)
        .open_duration(Duration::from_secs(60));
    assert!((layer.config.failure_ratio - 0.8).abs() < f64::EPSILON);
    assert_eq!(layer.config.window, Duration::from_secs(10));
    assert_eq!(layer.config.half_open_probes, 5);
    assert_eq!(layer.config.open_duration, Duration::from_secs(60));
}

#[test]
fn layer_builder_sanitizes_edge_config() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(-2.0)
        .window(Duration::ZERO)
        .half_open_probes(0);
    assert_eq!(layer.config.failure_ratio, 0.0);
    assert_eq!(layer.config.window, Duration::from_millis(1));
    assert_eq!(layer.config.half_open_probes, 1);

    let layer = CircuitBreakerLayer::new().failure_ratio(9.0);
    assert_eq!(layer.config.failure_ratio, 9.0);
}

#[test]
fn default_layer_construction() {
    let _layer = CircuitBreakerLayer::default();
}

/// 配置 classify 回调后，业务失败响应（如 HTTP 5xx）计入失败窗口。
#[tokio::test]
async fn classify_callback_counts_5xx_as_failure() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .classify(|r: &Response| r.status().is_server_error());
    let svc = layer.layer(tower::service_fn(|_: Request<Body>| async {
        Ok::<Response, std::io::Error>(response(StatusCode::INTERNAL_SERVER_ERROR))
    }));

    for _ in 0..5 {
        let resp = svc.clone().oneshot(req()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
    assert_eq!(
        svc.breaker.state(),
        BreakerState::Open,
        "5xx responses must trip the breaker"
    );
}

/// 未配置 classify 时传输成功的响应一律计成功（兼容现状）。
#[tokio::test]
async fn default_classify_treats_ok_as_success() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100));
    let svc = layer.layer(tower::service_fn(|_: Request<Body>| async {
        Ok::<Response, std::io::Error>(response(StatusCode::OK))
    }));

    for _ in 0..5 {
        let resp = svc.clone().oneshot(req()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }
    assert_eq!(
        svc.breaker.state(),
        BreakerState::Closed,
        "Ok responses must count as success by default"
    );
}

/// open 冷却期内请求被直接拒绝（503），不触达下游。
#[tokio::test]
async fn open_state_rejects_requests_until_cooldown() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .open_duration(Duration::from_secs(60));
    let svc = layer.layer(tower::service_fn(|_: Request<Body>| async {
        Err::<Response, std::io::Error>(std::io::Error::other("fail"))
    }));

    for _ in 0..5 {
        let resp = svc.clone().oneshot(req()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
    assert_eq!(svc.breaker.state(), BreakerState::Open);

    let resp = svc.clone().oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("circuit breaker is open"), "got: {text}");
}

/// half-open 探针失败 → 立即回到 open，需再次等待冷却期。
#[tokio::test]
async fn half_open_probe_failure_reopens_circuit() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .open_duration(Duration::from_millis(10))
        .half_open_probes(3);
    let svc = layer.layer(tower::service_fn(|_: Request<Body>| async {
        Err::<Response, std::io::Error>(std::io::Error::other("fail"))
    }));

    for _ in 0..5 {
        let _ = svc.clone().oneshot(req()).await.unwrap();
    }
    assert_eq!(svc.breaker.state(), BreakerState::Open);

    // 冷却期后首个请求作为 half-open 探针放行，失败后重新 open
    tokio::time::sleep(Duration::from_millis(30)).await;
    let resp = svc.clone().oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let b = svc.breaker.lock();
    assert_eq!(
        b.state,
        BreakerState::Open,
        "failed probe must reopen the circuit"
    );
    assert!(b.opened_at.is_some());
    assert_eq!(b.opened_total, 2);
}

/// classify 把 5xx 判失败的半开探测不能关闭 HalfOpen（旧实现看 result.is_ok）。
#[tokio::test]
async fn classified_5xx_half_open_probe_does_not_close_half_open() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .open_duration(Duration::from_millis(10))
        .classify(|r: &Response| r.status().is_server_error());
    let svc = layer.layer(tower::service_fn(|_: Request<Body>| async {
        Ok::<Response, std::io::Error>(response(StatusCode::INTERNAL_SERVER_ERROR))
    }));

    for _ in 0..5 {
        let resp = svc.clone().oneshot(req()).await.unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
    assert_eq!(svc.breaker.state(), BreakerState::Open);

    tokio::time::sleep(Duration::from_millis(30)).await;
    let resp = svc.clone().oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let b = svc.breaker.lock();
    assert_eq!(
        b.state,
        BreakerState::Open,
        "5xx-classified probe must reopen, not close, HalfOpen"
    );
    assert_eq!(b.opened_total, 2);
}

/// half-open 探针名额耗尽后请求被拒绝（503），不触达下游。
#[tokio::test]
async fn half_open_probes_exhausted_rejects_requests() {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let layer = CircuitBreakerLayer::new().half_open_probes(2);
    let svc = layer.layer(tower::service_fn(move |_: Request<Body>| {
        let counter = Arc::clone(&counter);
        async move {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<Response, std::io::Error>(response(StatusCode::OK))
        }
    }));
    {
        let mut b = svc.breaker.lock();
        b.state = BreakerState::HalfOpen;
        b.half_open_count = 2;
    }

    let resp = svc.clone().oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("too many probes"), "got: {text}");
    assert_eq!(
        hits.load(Ordering::SeqCst),
        0,
        "rejected probe must not hit downstream"
    );
}

/// classify 类型不匹配时安全降级为成功（不 panic、不计失败）。
#[tokio::test]
async fn classify_type_mismatch_falls_back_to_success() {
    #[derive(Debug)]
    struct OtherResp {
        code: u16,
    }

    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .classify(|r: &OtherResp| r.code >= 500);
    let svc = layer.layer(tower::service_fn(|_: Request<Body>| async {
        Ok::<Response, std::io::Error>(response(StatusCode::OK))
    }));

    for _ in 0..5 {
        let _ = svc.clone().oneshot(req()).await.unwrap();
    }
    assert_eq!(
        svc.breaker.state(),
        BreakerState::Closed,
        "mismatched classify must not trip"
    );
}

#[tokio::test]
async fn half_open_success_resets_window_so_breaker_stays_closed() {
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .open_duration(Duration::from_millis(10))
        .half_open_probes(3);

    let healthy = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&healthy);
    let svc_fn = tower::service_fn(move |_: Request<Body>| {
        let flag = Arc::clone(&flag);
        async move {
            if flag.load(Ordering::SeqCst) {
                Ok::<Response, std::io::Error>(response(StatusCode::OK))
            } else {
                Err(std::io::Error::other("fail"))
            }
        }
    });
    let svc = layer.layer(svc_fn);

    for _ in 0..5 {
        let _ = svc.clone().oneshot(req()).await.unwrap();
    }
    assert_eq!(svc.breaker.state(), BreakerState::Open);

    // 等待 open 超时进入 half-open，然后成功探活。
    tokio::time::sleep(Duration::from_millis(30)).await;
    healthy.store(true, Ordering::SeqCst);
    let resp = svc.clone().oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let mut b = svc.breaker.lock();
    assert_eq!(b.state, BreakerState::Closed);
    assert_eq!(
        b.window.total(),
        0,
        "window must be cleared after half-open success"
    );
}

/// 同一 layer 多次 `layer()` 必须共享同一个熔断状态。
#[tokio::test]
async fn layer_calls_share_breaker_state() {
    let hits = Arc::new(AtomicUsize::new(0));
    let layer = CircuitBreakerLayer::new()
        .failure_ratio(0.5)
        .window(Duration::from_millis(100))
        .open_duration(Duration::from_secs(60));

    let mk_svc = |hits: Arc<AtomicUsize>| {
        layer.layer(tower::service_fn(move |_: Request<Body>| {
            let hits = Arc::clone(&hits);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
                Err::<Response, std::io::Error>(std::io::Error::other("fail"))
            }
        }))
    };
    let svc1 = mk_svc(Arc::clone(&hits));
    let svc2 = mk_svc(Arc::clone(&hits));
    assert!(Arc::ptr_eq(&svc1.breaker, &svc2.breaker));

    for _ in 0..5 {
        let _ = svc1.clone().oneshot(req()).await.unwrap();
    }
    assert_eq!(svc1.breaker.state(), BreakerState::Open);
    assert_eq!(hits.load(Ordering::SeqCst), 5);

    let resp = svc2.clone().oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        hits.load(Ordering::SeqCst),
        5,
        "shared breaker must reject through second service"
    );
}

/// 挂载到 axum Router：正常 200；连续 5 次 5xx 记录后熔断返回 503。
#[tokio::test]
async fn circuit_breaker_layer_mounts_on_axum_router() {
    let ok_app = axum::Router::new()
        .route("/", axum::routing::get(|| async { "ok" }))
        .layer(
            CircuitBreakerLayer::new()
                .classify(|r: &Response| r.status().is_server_error())
                .open_duration(Duration::from_secs(60)),
        );
    let ok = ok_app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    let fail_app = axum::Router::new()
        .route(
            "/",
            axum::routing::get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
        )
        .layer(
            CircuitBreakerLayer::new()
                .classify(|r: &Response| r.status().is_server_error())
                .open_duration(Duration::from_secs(60)),
        );
    for _ in 0..5 {
        let resp = fail_app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }
    let blocked = fail_app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// poll_ready 出错时必须记住错误并在下一次 call 直接返回 500，不调用内层。
#[tokio::test]
async fn poll_ready_error_yields_500_without_calling_inner() {
    #[derive(Clone)]
    struct NotReady {
        hits: Arc<AtomicUsize>,
    }

    impl Service<Request<Body>> for NotReady {
        type Response = Response;
        type Error = std::io::Error;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut TaskCtx<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Err(std::io::Error::other("not ready")))
        }

        fn call(&mut self, _req: Request<Body>) -> Self::Future {
            self.hits.fetch_add(1, Ordering::SeqCst);
            std::future::ready(Ok(response(StatusCode::OK)))
        }
    }

    let hits = Arc::new(AtomicUsize::new(0));
    let svc = CircuitBreakerLayer::new().layer(NotReady {
        hits: Arc::clone(&hits),
    });
    let resp = svc.oneshot(req()).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}
