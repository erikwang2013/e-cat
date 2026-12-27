// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::{Layer as _, ServiceExt};

type OkFuture = std::future::Ready<Result<axum::response::Response, std::convert::Infallible>>;

fn ok_handler(_: Request<Body>) -> OkFuture {
    std::future::ready(Ok(http::Response::new(Body::from("ok"))))
}

fn svc_ok() -> tower::util::ServiceFn<fn(Request<Body>) -> OkFuture> {
    tower::service_fn(ok_handler as fn(Request<Body>) -> OkFuture)
}

async fn post_status(layer: SecurityBodyLayer, uri: &str, body: impl Into<Body>) -> StatusCode {
    let svc = layer.layer(svc_ok());
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .body(body.into())
        .unwrap();
    svc.oneshot(req).await.unwrap().status()
}

#[tokio::test]
async fn harmless_ssrf_and_command_injection_json_not_blocked() {
    let layer = SecurityBodyLayer::new();
    // 内网 IP 字面量触发 ssrf 检测，但默认低误报拦截集合不包含 ssrf
    assert_eq!(
        post_status(layer.clone(), "/", r#"{"ip":"10.0.0.1"}"#).await,
        StatusCode::OK
    );
    // markdown 反引号/竖线触发 command_injection，默认不拦截
    assert_eq!(
        post_status(layer, "/", r#"{"text":"use `foo` | bar"}"#).await,
        StatusCode::OK
    );
}

#[test]
fn blocked_attack_types_builder_is_configurable() {
    let scanner = SecurityScanner::new().blocked_attack_types(["ssrf"]);
    let results = scanner.scan_body(br#"{"ip":"10.0.0.1"}"#);
    assert!(
        evaluate(&results, scanner.blocked_types()).is_some(),
        "ssrf can be opted into blocking via builder"
    );
    // 默认配置下同一请求不拦截
    let default = SecurityScanner::new();
    let results = default.scan_body(br#"{"ip":"10.0.0.1"}"#);
    assert!(evaluate(&results, default.blocked_types()).is_none());
}

#[tokio::test]
async fn layer_blocked_attack_types_override_blocks_ssrf() {
    let layer = SecurityBodyLayer::new().blocked_attack_types(["ssrf"]);
    let status = post_status(layer, "/", r#"{"ip":"10.0.0.1"}"#).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn body_layer_blocks_form_urlencoded_sqli() {
    // '+' -> 空格，%27/%3D 解码后为 1' OR '1'='1
    let status = post_status(
        SecurityBodyLayer::new(),
        "/login",
        "q=1%27+OR+%271%27%3D%271",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn body_layer_blocks_percent_encoded_form_xss() {
    let status = post_status(
        SecurityBodyLayer::new(),
        "/submit",
        "q=%3Cscript%3Ealert(1)%3C%2Fscript%3E",
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn body_layer_blocks_json_unicode_escaped_xss() {
    let bs = char::from(92u8); // 反斜杠，拼 JSON \uXXXX 转义载荷
    let body = format!(r#"{{"q":"{bs}u003cscript{bs}u003ealert(1){bs}u003c/script{bs}u003e"}}"#);
    assert!(!body.contains("<script>"), "literal escapes in fixture");
    let status = post_status(SecurityBodyLayer::new(), "/submit", body).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn body_layer_blocks_json_unicode_escaped_sqli() {
    let bs = char::from(92u8);
    let body = format!(r#"{{"q":"1{bs}u0027 OR {bs}u00271{bs}u0027{bs}u003d{bs}u00271"}}"#);
    assert!(!body.contains('\''), "literal escapes in fixture");
    let status = post_status(SecurityBodyLayer::new(), "/login", body).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn security_layer_blocks_percent_encoded_header_sqli() {
    let svc = SecurityLayer::new().layer(svc_ok());
    let req = Request::builder()
        .uri("/clean")
        .header("X-Filter", "1%27%20OR%20%271%27%3D%271")
        .body(Body::empty())
        .unwrap();
    let resp = svc.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn body_layer_scans_invalid_utf8_body_lossily() {
    let mut body = vec![0xff, 0xfe, b' '];
    body.extend_from_slice(b"<script>alert(1)</script>");
    let status = post_status(SecurityBodyLayer::new(), "/submit", body).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn uri_layer_blocks_double_percent_encoded_sqli() {
    // %2527 第一轮解码为 %27，第二轮为 '，覆盖最多两轮解码
    let svc = SecurityLayer::new().layer(svc_ok());
    let req = Request::builder()
        .uri("/search?q=%2527%2520OR%2520%25271%2527%253D%25271")
        .body(Body::empty())
        .unwrap();
    let resp = svc.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn body_layer_rejects_header_attack_before_reading_body() {
    // body 远超 body_limit：若先读体会得到 413；先判 header 必须是 403
    let layer = SecurityBodyLayer::new().body_limit(4);
    let svc = layer.layer(svc_ok());
    let req = Request::builder()
        .method("POST")
        .uri("/clean")
        .header("X-Trace", "<script>alert(1)</script>")
        .body(Body::from("x".repeat(1024)))
        .unwrap();
    let resp = svc.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
}

#[test]
fn body_layer_default_limit_is_one_mib() {
    let layer = SecurityBodyLayer::new();
    assert_eq!(layer.body_limit, 1024 * 1024);
}

#[tokio::test]
async fn body_layer_rejects_body_over_default_one_mib() {
    let layer = SecurityBodyLayer::new();
    let status = post_status(layer, "/upload", vec![b'a'; 1024 * 1024 + 1]).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn security_layer_mounts_on_axum_router() {
    let app = axum::Router::new()
        .route("/", axum::routing::get(|| async { "ok" }))
        .layer(SecurityLayer::new());

    let ok = app
        .clone()
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    let blocked = app
        .oneshot(
            Request::builder()
                .uri("/search?q=SELECT%20*%20FROM%20users")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn security_body_layer_mounts_on_axum_router_and_replays_body() {
    let app = axum::Router::new()
        .route(
            "/echo",
            axum::routing::post(|body: String| async move { body }),
        )
        .layer(SecurityBodyLayer::new());

    let ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/echo")
                .body(Body::from("hello"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(ok.into_body(), 1024).await.unwrap();
    assert_eq!(&bytes[..], b"hello", "body replayed to handler");

    let blocked = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/echo")
                .body(Body::from("<script>alert(1)</script>"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(blocked.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn security_body_layer_returns_413_on_router() {
    let app = axum::Router::new()
        .route(
            "/echo",
            axum::routing::post(|body: String| async move { body }),
        )
        .layer(SecurityBodyLayer::new().body_limit(8));
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/echo")
                .body(Body::from("x".repeat(64)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

/// poll_ready 返回 Err 时记下错误，下一次 call 直接 500，不调用内层。
#[tokio::test]
async fn poll_ready_error_yields_500_without_calling_inner() {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};

    #[derive(Clone)]
    struct NotReady(Arc<AtomicU32>);

    impl tower::Service<Request<Body>> for NotReady {
        type Response = http::Response<Body>;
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
            Box::pin(async { Ok(http::Response::new(Body::from("ok"))) })
        }
    }

    for is_body in [false, true] {
        let calls = Arc::new(AtomicU32::new(0));
        let req = Request::builder()
            .uri("/clean")
            .body(Body::empty())
            .unwrap();
        let resp = if is_body {
            SecurityBodyLayer::new()
                .layer(NotReady(Arc::clone(&calls)))
                .oneshot(req)
                .await
                .unwrap()
        } else {
            SecurityLayer::new()
                .layer(NotReady(Arc::clone(&calls)))
                .oneshot(req)
                .await
                .unwrap()
        };
        assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
