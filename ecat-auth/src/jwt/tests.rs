use super::*;
use tower::ServiceExt;

const SECRET: &str = "0123456789abcdef0123456789abcdef";
const ISSUER: &str = "https://issuer.example";
const AUDIENCE: &str = "api.example";

fn make_token(sub: &str, iss: Option<&str>, aud: Option<&str>) -> String {
    let mut claims = serde_json::json!({ "sub": sub, "exp": 4_102_444_800u64 });
    if let Some(iss) = iss {
        claims["iss"] = serde_json::Value::String(iss.into());
    }
    if let Some(aud) = aud {
        claims["aud"] = serde_json::Value::String(aud.into());
    }
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .unwrap()
}

async fn call_layer(layer: JwtAuthLayer, token: &str) -> axum::http::StatusCode {
    // JwtAuthService 的错误类型是 Infallible，可用 Layer::layer 包一个 MethodRouter。
    let svc = layer.layer(axum::routing::get(|| async { "ok" }));
    svc.oneshot(
        axum::http::Request::builder()
            .header("Authorization", format!("Bearer {token}"))
            .body(axum::body::Body::empty())
            .unwrap(),
    )
    .await
    .unwrap()
    .status()
}

/// S4 向后兼容：未配置 required_issuer/audience 时，
/// 不带 iss/aud 的 token 必须照常通过。
#[tokio::test]
async fn default_layer_accepts_token_without_iss_aud() {
    let layer = JwtAuthLayer::new(SECRET).unwrap();
    let token = make_token("user-1", None, None);
    assert_eq!(call_layer(layer, &token).await, StatusCode::OK);
}

/// S4：配置 required_issuer 后，iss 缺失或不匹配即拒绝。
#[tokio::test]
async fn required_issuer_rejects_missing_and_wrong() {
    let layer = JwtAuthLayer::new(SECRET).unwrap().required_issuer(ISSUER);

    let ok = make_token("user-1", Some(ISSUER), None);
    assert_eq!(call_layer(layer.clone(), &ok).await, StatusCode::OK);

    let wrong = make_token("user-1", Some("https://other.example"), None);
    assert_eq!(
        call_layer(layer.clone(), &wrong).await,
        StatusCode::UNAUTHORIZED
    );

    let missing = make_token("user-1", None, None);
    assert_eq!(call_layer(layer, &missing).await, StatusCode::UNAUTHORIZED);
}

/// S4：配置 required_audience 后，aud 缺失或不匹配即拒绝。
#[tokio::test]
async fn required_audience_rejects_missing_and_wrong() {
    let layer = JwtAuthLayer::new(SECRET)
        .unwrap()
        .required_audience(AUDIENCE);

    let ok = make_token("user-1", None, Some(AUDIENCE));
    assert_eq!(call_layer(layer.clone(), &ok).await, StatusCode::OK);

    let wrong = make_token("user-1", None, Some("other.example"));
    assert_eq!(
        call_layer(layer.clone(), &wrong).await,
        StatusCode::UNAUTHORIZED
    );

    let missing = make_token("user-1", None, None);
    assert_eq!(call_layer(layer, &missing).await, StatusCode::UNAUTHORIZED);
}

fn make_token_with_exp(exp: u64) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &serde_json::json!({ "sub": "user-1", "exp": exp }),
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .unwrap()
}

#[tokio::test]
async fn expired_token_is_rejected() {
    let layer = JwtAuthLayer::new(SECRET).unwrap();
    let token = make_token_with_exp(1_000_000_000u64); // 2001 年已过期
    assert_eq!(call_layer(layer, &token).await, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn token_with_wrong_signature_is_rejected() {
    let layer = JwtAuthLayer::new(SECRET).unwrap();
    let token = jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &serde_json::json!({ "sub": "user-1", "exp": 4_102_444_800u64 }),
        &jsonwebtoken::EncodingKey::from_secret(b"another-secret-0123456789abcdef"),
    )
    .unwrap();
    assert_eq!(call_layer(layer, &token).await, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn missing_required_role_claim_is_forbidden() {
    let layer = JwtAuthLayer::new(SECRET)
        .unwrap()
        .require_claims(&["sub", "role"]);
    let token = make_token("user-1", None, None); // 无 role 声明
    assert_eq!(call_layer(layer, &token).await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn custom_header_name_is_used() {
    let layer = JwtAuthLayer::new(SECRET)
        .unwrap()
        .header_name("X-Auth-Token");
    let token = make_token("user-1", None, None);
    let svc = layer.layer(axum::routing::get(|| async { "ok" }));
    let resp = svc
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .header("X-Auth-Token", format!("Bearer {token}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // 默认 Authorization 头不带 token → 401
    let resp = svc
        .oneshot(
            axum::http::Request::builder()
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn missing_bearer_token_is_unauthorized() {
    let layer = JwtAuthLayer::new(SECRET).unwrap();
    let svc = layer.layer(axum::routing::get(|| async { "ok" }));
    let resp = svc
        .oneshot(
            axum::http::Request::builder()
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
}

fn make_token_value(claims: serde_json::Value) -> String {
    jsonwebtoken::encode(
        &jsonwebtoken::Header::new(jsonwebtoken::Algorithm::HS256),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(SECRET.as_bytes()),
    )
    .unwrap()
}

#[tokio::test]
async fn required_issuer_rejects_null_iss() {
    let layer = JwtAuthLayer::new(SECRET).unwrap().required_issuer(ISSUER);
    let token = make_token_value(serde_json::json!({
        "sub": "user-1", "exp": 4_102_444_800u64, "iss": null
    }));
    assert_eq!(call_layer(layer, &token).await, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn required_audience_rejects_null_and_numeric_aud() {
    let layer = JwtAuthLayer::new(SECRET)
        .unwrap()
        .required_audience(AUDIENCE);
    for aud in [serde_json::Value::Null, serde_json::json!(123)] {
        let token = make_token_value(serde_json::json!({
            "sub": "user-1", "exp": 4_102_444_800u64, "aud": aud
        }));
        assert_eq!(
            call_layer(layer.clone(), &token).await,
            StatusCode::UNAUTHORIZED,
            "aud={aud} must be rejected"
        );
    }
}

#[tokio::test]
async fn token_with_aud_accepted_when_no_audience_configured() {
    let layer = JwtAuthLayer::new(SECRET).unwrap();
    let token = make_token("user-1", None, Some("some-other-api"));
    assert_eq!(call_layer(layer, &token).await, StatusCode::OK);
}

#[tokio::test]
async fn required_audience_accepts_string_or_array_containing_expected() {
    let layer = JwtAuthLayer::new(SECRET)
        .unwrap()
        .required_audience(AUDIENCE);
    let single = make_token("user-1", None, Some(AUDIENCE));
    assert_eq!(call_layer(layer.clone(), &single).await, StatusCode::OK);
    let array = make_token_value(serde_json::json!({
        "sub": "user-1", "exp": 4_102_444_800u64, "aud": ["other", AUDIENCE]
    }));
    assert_eq!(call_layer(layer.clone(), &array).await, StatusCode::OK);
    let wrong_array = make_token_value(serde_json::json!({
        "sub": "user-1", "exp": 4_102_444_800u64, "aud": ["other", 42]
    }));
    assert_eq!(
        call_layer(layer, &wrong_array).await,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn require_claims_exp_and_iat_are_recognized() {
    let layer = JwtAuthLayer::new(SECRET)
        .unwrap()
        .require_claims(&["exp", "iat"]);
    let missing_iat = make_token("user-1", None, None);
    assert_eq!(
        call_layer(layer.clone(), &missing_iat).await,
        StatusCode::FORBIDDEN
    );
    let ok = make_token_value(serde_json::json!({
        "sub": "user-1", "exp": 4_102_444_800u64, "iat": 1_700_000_000u64
    }));
    assert_eq!(call_layer(layer, &ok).await, StatusCode::OK);
}

#[tokio::test]
async fn layer_mounts_on_axum_router() {
    let layer = JwtAuthLayer::new(SECRET).unwrap();
    let app = axum::Router::new()
        .route("/", axum::routing::get(|| async { "ok" }))
        .layer(layer);
    let token = make_token("user-1", None, None);

    let ok = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .header("Authorization", format!("Bearer {token}"))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);

    let unauthorized = app
        .oneshot(
            axum::http::Request::builder()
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
    let svc = JwtAuthLayer::new(SECRET)
        .unwrap()
        .layer(NotReady(Arc::clone(&calls)));
    let resp = svc
        .oneshot(Request::builder().body(axum::body::Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}
