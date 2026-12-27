// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use tower::{Layer, Service};
use tracing::Instrument;

/// Initialize structured logging with env filter.
///
/// No-op if a global subscriber is already installed (for example by
/// `ecat-logging` or another tracing init), so repeated calls never panic.
pub fn init(service_name: &str) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let installed = tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with(tracing_subscriber::fmt::layer())
        .try_init()
        .is_ok();

    if installed {
        tracing::info!(service = service_name, "tracing initialized");
    }
}

/// Tower Layer that creates a request span with trace_id injection.
#[derive(Clone)]
pub struct TracingLayer {
    service_name: String,
}

impl TracingLayer {
    pub fn new(service_name: impl Into<String>) -> Self {
        Self {
            service_name: service_name.into(),
        }
    }
}

impl<S> Layer<S> for TracingLayer {
    type Service = TracingService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TracingService {
            inner,
            service_name: self.service_name.clone(),
        }
    }
}

#[derive(Clone)]
pub struct TracingService<S> {
    inner: S,
    service_name: String,
}

impl<S, B> Service<http::Request<B>> for TracingService<S>
where
    S: Service<http::Request<B>> + Send + 'static,
    S::Future: Send + 'static,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        // 从请求头提取 trace_id（canonical x-ecat-trace-id 优先，traceparent
        // 兜底），记录到 span 字段；请求无 trace id 时留空字段。
        let trace_id = extract_trace_id(req.headers());
        let span = tracing::info_span!(
            "request",
            service = %self.service_name,
            trace_id = tracing::field::Empty,
        );
        if let Some(id) = trace_id {
            span.record("trace_id", id);
        }
        let fut = self.inner.call(req);
        // 用 Instrument 把 span 绑定到 future 的每次 poll，不能跨 await 持有
        // span.enter() 的 guard（多线程运行时会把 task 的日志记到别的 span）。
        Box::pin(fut.instrument(span))
    }
}

/// Extract trace_id from request headers for propagation.
///
/// Reads the canonical [`ecat_metadata::TRACE_ID`] header first, then
/// falls back to the W3C `traceparent` header.
pub fn extract_trace_id(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get(ecat_metadata::TRACE_ID)
        .or_else(|| headers.get("traceparent"))
        .and_then(|v| v.to_str().ok())
        .filter(|s| {
            !s.is_empty()
                && s.len() <= MAX_TRACE_ID_LEN
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
        })
        .map(str::to_string)
}

/// 客户端可任意填写 trace id 头；限制长度与字符集，避免无界值进入 span/日志。
const MAX_TRACE_ID_LEN: usize = 128;

/// Inject trace_id into a header map for downstream calls.
///
/// Carries forward an existing upstream trace id (canonical header first,
/// then W3C `traceparent`) so the trace chain is preserved across services;
/// only when no upstream trace id is present does it generate a random
/// 32-hex-char trace id (UUID v4) under the canonical
/// [`ecat_metadata::TRACE_ID`] header.
pub fn inject_trace_id(headers: &mut http::HeaderMap) {
    if extract_trace_id(headers).is_some() {
        return;
    }
    let trace_id = uuid::Uuid::new_v4().simple().to_string();
    if let Ok(v) = http::HeaderValue::from_str(&trace_id) {
        headers.insert(ecat_metadata::TRACE_ID, v);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracing_layer_constructs() {
        let _layer = TracingLayer::new("test-service");
    }

    #[test]
    fn extract_empty_headers() {
        let headers = http::HeaderMap::new();
        assert_eq!(extract_trace_id(&headers), None);
    }

    #[test]
    fn extract_prefers_canonical_header_over_traceparent() {
        let mut headers = http::HeaderMap::new();
        headers.insert(ecat_metadata::TRACE_ID, "abc123".parse().unwrap());
        headers.insert("traceparent", "tp-000".parse().unwrap());
        assert_eq!(extract_trace_id(&headers).as_deref(), Some("abc123"));
    }

    #[test]
    fn extract_falls_back_to_traceparent() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            "traceparent",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
                .parse()
                .unwrap(),
        );
        assert_eq!(
            extract_trace_id(&headers).unwrap(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        );
    }

    #[test]
    fn inject_trace_id_adds_header() {
        let mut headers = http::HeaderMap::new();
        inject_trace_id(&mut headers);
        let value = headers
            .get(ecat_metadata::TRACE_ID)
            .expect("canonical header set");
        assert_eq!(value.len(), 32, "32-hex-char trace id");
        assert!(
            value
                .to_str()
                .unwrap()
                .chars()
                .all(|c| c.is_ascii_hexdigit()),
            "trace id is hex"
        );
    }

    /// N4：上游 canonical trace_id 已存在时沿用，不覆盖生成新 UUID。
    #[test]
    fn inject_preserves_existing_trace_id() {
        let mut headers = http::HeaderMap::new();
        headers.insert(ecat_metadata::TRACE_ID, "abc123".parse().unwrap());
        inject_trace_id(&mut headers);
        assert_eq!(
            headers
                .get(ecat_metadata::TRACE_ID)
                .expect("canonical header set")
                .to_str()
                .unwrap(),
            "abc123"
        );
    }

    /// N4：上游只有 traceparent 时沿用链路（extract 的兜底语义），
    /// 不覆盖 canonical header，也不打断链路。
    #[test]
    fn inject_preserves_upstream_traceparent() {
        let mut headers = http::HeaderMap::new();
        headers.insert("traceparent", "tp-000".parse().unwrap());
        inject_trace_id(&mut headers);
        assert!(
            headers.get(ecat_metadata::TRACE_ID).is_none(),
            "must not generate a fresh trace id when upstream traceparent exists"
        );
        assert_eq!(
            headers.get("traceparent").unwrap().to_str().unwrap(),
            "tp-000"
        );
    }

    #[test]
    fn extract_skips_non_utf8_header() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            ecat_metadata::TRACE_ID,
            http::HeaderValue::from_bytes(b"\xff\xfe").unwrap(),
        );
        assert_eq!(extract_trace_id(&headers), None);
    }

    #[test]
    fn extract_canonical_header_alone() {
        let mut headers = http::HeaderMap::new();
        headers.insert(ecat_metadata::TRACE_ID, "t1".parse().unwrap());
        assert_eq!(extract_trace_id(&headers).as_deref(), Some("t1"));
    }

    #[test]
    fn extract_rejects_oversized_and_unsafe_trace_ids() {
        let mut headers = http::HeaderMap::new();
        let max = "a".repeat(128);
        headers.insert(ecat_metadata::TRACE_ID, max.parse().unwrap());
        assert_eq!(extract_trace_id(&headers).as_deref(), Some(max.as_str()));

        headers.insert(ecat_metadata::TRACE_ID, "a".repeat(129).parse().unwrap());
        assert_eq!(extract_trace_id(&headers), None);

        headers.insert(ecat_metadata::TRACE_ID, "bad value!".parse().unwrap());
        assert_eq!(extract_trace_id(&headers), None);

        headers.insert(ecat_metadata::TRACE_ID, "".parse().unwrap());
        assert_eq!(extract_trace_id(&headers), None);
    }

    #[test]
    fn init_is_idempotent_and_skips_when_subscriber_set() {
        let _ = crate::attribution_tests::capture_buffer();
        init("svc-a");
        init("svc-a");
    }

    #[tokio::test]
    async fn service_preserves_response() {
        use tower::ServiceExt;

        let svc = TracingLayer::new("svc").layer(tower::service_fn(
            |_req: http::Request<()>| async move {
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(http::StatusCode::CREATED)
                        .body("ok".to_string())
                        .unwrap(),
                )
            },
        ));
        let resp = svc
            .oneshot(http::Request::builder().body(()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), http::StatusCode::CREATED);
        assert_eq!(resp.into_body(), "ok");
    }

    #[derive(Clone)]
    struct CaptureWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for CaptureWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// N4：request span 必须记录 trace_id 字段（与 CHANGELOG 2.3.3 声明一致，
    /// 头名 x-ecat-trace-id 与 ecat-metadata 一致）。
    #[tokio::test]
    async fn span_records_trace_id() {
        use tower::ServiceExt;

        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let writer = CaptureWriter(std::sync::Arc::clone(&buf));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .with_span_events(tracing_subscriber::fmt::format::FmtSpan::FULL)
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let svc = TracingLayer::new("svc").layer(tower::service_fn(
            |_req: http::Request<()>| async move {
                Ok::<_, std::convert::Infallible>(http::Response::new(()))
            },
        ));
        svc.oneshot(
            http::Request::builder()
                .header(ecat_metadata::TRACE_ID, "abc123")
                .body(())
                .unwrap(),
        )
        .await
        .unwrap();

        let out = String::from_utf8(buf.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap();
        assert!(
            out.contains("trace_id=\"abc123\""),
            "span must record trace_id, got: {out}"
        );
    }

    /// N4：无 trace id 请求头时 span 正常创建（trace_id 为空字段）。
    #[tokio::test]
    async fn span_works_without_trace_id() {
        use tower::ServiceExt;

        let svc = TracingLayer::new("svc").layer(tower::service_fn(
            |_req: http::Request<()>| async move {
                Ok::<_, std::convert::Infallible>(http::Response::new(()))
            },
        ));
        let resp = svc
            .oneshot(http::Request::builder().body(()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), http::StatusCode::OK);
    }
}

#[cfg(test)]
mod attribution_tests {
    use super::*;
    use std::sync::{Arc, Mutex, OnceLock};

    #[derive(Clone)]
    struct SvcName(String);

    struct SpanServiceVisitor(Option<String>);
    impl tracing::field::Visit for SpanServiceVisitor {
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "service" && self.0.is_none() {
                self.0 = Some(format!("{value:?}").trim_matches('"').to_string());
            }
        }
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "service" {
                self.0 = Some(value.to_string());
            }
        }
    }

    struct TagVisitor(Option<String>);
    impl tracing::field::Visit for TagVisitor {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            if field.name() == "tag" {
                self.0 = Some(value.to_string());
            }
        }
        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            if field.name() == "tag" {
                self.0 = Some(format!("{value:?}").trim_matches('"').to_string());
            }
        }
    }

    #[derive(Clone, Default)]
    struct EventCapture(Arc<Mutex<Vec<(Option<String>, Option<String>)>>>);

    impl<S> tracing_subscriber::Layer<S> for EventCapture
    where
        S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a> + 'static,
    {
        fn on_new_span(
            &self,
            attrs: &tracing::span::Attributes<'_>,
            id: &tracing::span::Id,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut v = SpanServiceVisitor(None);
            attrs.record(&mut v);
            if let (Some(span), Some(svc)) = (ctx.span(id), v.0) {
                span.extensions_mut().insert(SvcName(svc));
            }
        }

        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut tag = TagVisitor(None);
            event.record(&mut tag);
            // event.parent() 只返回显式 parent；普通事件是 context 派生的，
            // 需用 event_span 解析当前 span。
            let svc = ctx
                .event_span(event)
                .and_then(|span| span.extensions().get::<SvcName>().map(|s| s.0.clone()));
            self.0.lock().unwrap().push((svc, tag.0));
        }
    }

    pub(super) fn capture_buffer() -> Arc<Mutex<Vec<(Option<String>, Option<String>)>>> {
        static BUF: OnceLock<Arc<Mutex<Vec<(Option<String>, Option<String>)>>>> = OnceLock::new();
        BUF.get_or_init(|| {
            use tracing_subscriber::layer::SubscriberExt;
            let buf = Arc::new(Mutex::new(Vec::new()));
            let subscriber = tracing_subscriber::registry().with(EventCapture(buf.clone()));
            // 已有全局 subscriber 时忽略安装失败
            let _ = tracing::subscriber::set_global_default(subscriber);
            buf
        })
        .clone()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn spans_follow_their_own_future_across_await() {
        use tower::ServiceExt;

        let buf = capture_buffer();
        buf.lock().unwrap().clear();

        let svc_a = TracingLayer::new("mt-svc-a").layer(tower::service_fn(
            |_req: http::Request<()>| async move {
                tracing::info!(tag = "mt-a-start");
                tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                tracing::info!(tag = "mt-a-end");
                Ok::<_, std::convert::Infallible>(http::Response::new(()))
            },
        ));
        let svc_b = TracingLayer::new("mt-svc-b").layer(tower::service_fn(
            |_req: http::Request<()>| async move {
                tracing::info!(tag = "mt-b-start");
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                tracing::info!(tag = "mt-b-end");
                Ok::<_, std::convert::Infallible>(http::Response::new(()))
            },
        ));
        let req = || http::Request::builder().body(()).unwrap();
        let (_a, _b) = tokio::join!(svc_a.oneshot(req()), svc_b.oneshot(req()));

        let events = buf.lock().unwrap().clone();
        let find = |tag: &str| {
            events
                .iter()
                .find(|(_, t)| t.as_deref() == Some(tag))
                .and_then(|(s, _)| s.clone())
        };
        assert_eq!(find("mt-a-start").as_deref(), Some("mt-svc-a"));
        assert_eq!(find("mt-b-start").as_deref(), Some("mt-svc-b"));
        assert_eq!(
            find("mt-a-end").as_deref(),
            Some("mt-svc-a"),
            "span must stay with its future across await"
        );
        assert_eq!(find("mt-b-end").as_deref(), Some("mt-svc-b"));
    }
}
