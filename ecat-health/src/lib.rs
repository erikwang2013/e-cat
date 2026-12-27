// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use axum::Router;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use serde::Serialize;
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// 单个健康检查的超时：依赖挂死时 /ready 必须返回 503 而非永久挂起。
const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

#[async_trait]
pub trait HealthCheck: Send + Sync {
    fn name(&self) -> &str;
    async fn check(&self) -> Result<(), String>;
}

#[derive(Clone, Default)]
pub struct HealthRegistry {
    checks: Arc<RwLock<HashMap<String, Arc<dyn HealthCheck>>>>,
}

impl HealthRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_check(self, check: impl HealthCheck + 'static) -> Self {
        let name = check.name().to_string();
        // std::sync::RwLock：同步写锁可在任意上下文调用，不像 tokio 的
        // blocking_write() 会在 runtime 内 panic。
        self.checks
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name, Arc::new(check));
        self
    }

    pub fn into_router(self) -> Router {
        let shared = self.checks;

        async fn liveness() -> impl IntoResponse {
            StatusCode::OK
        }

        async fn readiness(
            state: Arc<RwLock<HashMap<String, Arc<dyn HealthCheck>>>>,
        ) -> impl IntoResponse {
            // 快照检查列表后立即释放锁，await 期间不持有锁。
            let checks: Vec<Arc<dyn HealthCheck>> = {
                let guard = state.read().unwrap_or_else(|e| e.into_inner());
                if guard.is_empty() {
                    return (StatusCode::OK, "no checks registered").into_response();
                }
                guard.values().cloned().collect()
            };

            let mut results = Vec::with_capacity(checks.len());
            for check in checks {
                let name = check.name().to_string();
                match tokio::time::timeout(CHECK_TIMEOUT, check.check()).await {
                    Ok(Ok(())) => results.push(CheckResult {
                        name,
                        status: "ok",
                        error: None,
                    }),
                    Ok(Err(e)) => results.push(CheckResult {
                        name,
                        status: "fail",
                        error: Some(e),
                    }),
                    Err(_) => results.push(CheckResult {
                        name,
                        status: "fail",
                        error: Some(format!("timed out after {}s", CHECK_TIMEOUT.as_secs())),
                    }),
                }
            }

            let healthy = results.iter().all(|r| r.status == "ok");
            let status = if healthy {
                StatusCode::OK
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            };
            (status, axum::Json(ReadinessResponse { results })).into_response()
        }

        Router::new()
            .route("/health", get(liveness))
            .route("/ready", get(move || readiness(Arc::clone(&shared))))
    }
}

#[derive(Debug, Serialize)]
struct ReadinessResponse {
    results: Vec<CheckResult>,
}

#[derive(Debug, Serialize)]
struct CheckResult {
    name: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

// ── Built-in checks ──

pub struct FnCheck<F> {
    name: String,
    f: F,
}

impl<F, Fut> FnCheck<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), String>> + Send,
{
    pub fn new(name: impl Into<String>, f: F) -> Self {
        Self {
            name: name.into(),
            f,
        }
    }
}

#[async_trait]
impl<F, Fut> HealthCheck for FnCheck<F>
where
    F: Fn() -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), String>> + Send,
{
    fn name(&self) -> &str {
        &self.name
    }

    async fn check(&self) -> Result<(), String> {
        (self.f)().await
    }
}

// ── Tests ──

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn empty_registry_router() {
        let reg = HealthRegistry::new();
        let _router = reg.into_router();
    }

    #[tokio::test]
    async fn fn_check_passes() {
        let check = FnCheck::new("test", || async { Ok(()) });
        assert!(check.check().await.is_ok());
        assert_eq!(check.name(), "test");
    }

    #[tokio::test]
    async fn fn_check_fails() {
        let check = FnCheck::new("fail", || async { Err("boom".into()) });
        assert!(check.check().await.is_err());
    }

    #[test]
    fn registry_builds_with_checks() {
        let _reg = HealthRegistry::new()
            .with_check(FnCheck::new("a", || async { Ok(()) }))
            .with_check(FnCheck::new("b", || async { Err("err".into()) }));
    }

    use tower::ServiceExt;

    async fn get(router: Router, uri: &str) -> (StatusCode, String) {
        let resp = router
            .oneshot(
                axum::http::Request::builder()
                    .uri(uri)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), 4096).await.unwrap();
        (status, String::from_utf8_lossy(&body).to_string())
    }

    // 通过 std::sync::RwLock 加写锁，可在任意上下文安全调用；此处保留
    // 同步构造 + 路由调用的回归路径，并启用 time 驱动供 readiness 超时使用。
    fn run(reg: HealthRegistry, uri: &str) -> (StatusCode, String) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(get(reg.into_router(), uri))
    }

    #[test]
    fn liveness_returns_200() {
        let reg = HealthRegistry::new().with_check(FnCheck::new("db", || async { Ok(()) }));
        let (status, _) = run(reg, "/health");
        assert_eq!(status, StatusCode::OK);
    }

    #[test]
    fn readiness_all_ok_is_200_with_results() {
        let reg = HealthRegistry::new()
            .with_check(FnCheck::new("db", || async { Ok(()) }))
            .with_check(FnCheck::new("cache", || async { Ok(()) }));
        let (status, body) = run(reg, "/ready");
        assert_eq!(status, StatusCode::OK);
        let json: serde_json::Value = serde_json::from_str(&body).unwrap();
        let results = json["results"].as_array().unwrap();
        assert_eq!(results.len(), 2);
        assert!(
            results
                .iter()
                .all(|r| r["status"] == "ok" && r.get("error").is_none())
        );
    }

    #[test]
    fn readiness_any_fail_is_503_with_error() {
        let reg = HealthRegistry::new()
            .with_check(FnCheck::new("db", || async { Ok(()) }))
            .with_check(FnCheck::new("cache", || async { Err("down".into()) }));
        let (status, body) = run(reg, "/ready");
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        let json: serde_json::Value = serde_json::from_str(&body).unwrap();
        let results = json["results"].as_array().unwrap();
        let failed = results.iter().find(|r| r["name"] == "cache").unwrap();
        assert_eq!(failed["status"], "fail");
        assert_eq!(failed["error"], "down");
    }

    #[tokio::test]
    async fn readiness_empty_registry_is_200_plain() {
        let reg = HealthRegistry::new();
        let (status, body) = get(reg.into_router(), "/ready").await;
        assert_eq!(status, StatusCode::OK);
        assert!(body.contains("no checks registered"));
    }

    #[tokio::test]
    async fn with_check_in_async_context_does_not_panic() {
        let reg = HealthRegistry::new()
            .with_check(FnCheck::new("db", || async { Ok(()) }))
            .with_check(FnCheck::new("cache", || async { Ok(()) }));
        let (status, _) = get(reg.into_router(), "/ready").await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test(start_paused = true)]
    async fn hanging_check_times_out_with_503() {
        let reg = HealthRegistry::new().with_check(FnCheck::new("hang", || async {
            std::future::pending::<Result<(), String>>().await
        }));
        let (status, body) = get(reg.into_router(), "/ready").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(body.contains("timed out"), "got: {body}");
    }
}
