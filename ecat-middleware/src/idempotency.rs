// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use crate::idempotency_store::{Claim, IdempotencyStore, MemoryIdempotencyStore, StoredResponse};
use bytes::{Bytes, BytesMut};
use futures_core::Stream;
use http::header::{HeaderName, HeaderValue};
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tower::{Layer, Service};

const DEFAULT_COMPLETED_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);
const DEFAULT_MAX_BODY_BYTES: usize = 1024 * 1024;
const REPLAYED_HEADER: &str = "idempotency-replayed";

/// Headers not stored/replayed: hop-by-hop or recomputed on replay.
const SKIP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-length",
];

#[derive(Clone)]
struct Config {
    header: HeaderName,
    methods: Vec<http::Method>,
    completed_ttl: Duration,
    lease_ttl: Duration,
    max_body_bytes: usize,
    store: Arc<dyn IdempotencyStore>,
}

/// HTTP request idempotency layer (mountable on axum `Router`).
///
/// Requests carrying the configured key header (default `Idempotency-Key`) on
/// a monitored method (default POST/PUT/PATCH/DELETE) are deduplicated:
/// the first request claims the key and executes; duplicates replay the stored
/// response, or get `409 Conflict` while the original is still in progress or
/// if the key is reused with a different method/path/query.
#[derive(Clone)]
pub struct IdempotencyLayer {
    cfg: Arc<Config>,
}

impl Default for IdempotencyLayer {
    fn default() -> Self {
        Self::new()
    }
}

impl IdempotencyLayer {
    pub fn new() -> Self {
        Self {
            cfg: Arc::new(Config {
                header: HeaderName::from_static("idempotency-key"),
                methods: vec![
                    http::Method::POST,
                    http::Method::PUT,
                    http::Method::PATCH,
                    http::Method::DELETE,
                ],
                completed_ttl: DEFAULT_COMPLETED_TTL,
                lease_ttl: DEFAULT_LEASE_TTL,
                max_body_bytes: DEFAULT_MAX_BODY_BYTES,
                store: Arc::new(MemoryIdempotencyStore::new()),
            }),
        }
    }

    pub fn with_header_name(mut self, name: HeaderName) -> Self {
        Arc::make_mut(&mut self.cfg).header = name;
        self
    }

    pub fn with_methods(mut self, methods: impl IntoIterator<Item = http::Method>) -> Self {
        Arc::make_mut(&mut self.cfg).methods = methods.into_iter().collect();
        self
    }

    pub fn with_completed_ttl(mut self, ttl: Duration) -> Self {
        Arc::make_mut(&mut self.cfg).completed_ttl = ttl;
        self
    }

    pub fn with_lease_ttl(mut self, lease_ttl: Duration) -> Self {
        Arc::make_mut(&mut self.cfg).lease_ttl = lease_ttl;
        self
    }

    pub fn with_max_body_bytes(mut self, max_bytes: usize) -> Self {
        Arc::make_mut(&mut self.cfg).max_body_bytes = max_bytes;
        self
    }

    pub fn with_store(mut self, store: Arc<dyn IdempotencyStore>) -> Self {
        Arc::make_mut(&mut self.cfg).store = store;
        self
    }
}

impl<S> Layer<S> for IdempotencyLayer {
    type Service = IdempotencyService<S>;
    fn layer(&self, inner: S) -> Self::Service {
        IdempotencyService {
            inner,
            cfg: Arc::clone(&self.cfg),
            pending_error: None,
        }
    }
}

pub struct IdempotencyService<S> {
    inner: S,
    cfg: Arc<Config>,
    pending_error: Option<String>,
}

impl<S: Clone> Clone for IdempotencyService<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cfg: Arc::clone(&self.cfg),
            pending_error: self.pending_error.clone(),
        }
    }
}

fn json_error(status: http::StatusCode, message: &str) -> axum::response::Response {
    use axum::response::IntoResponse;
    (status, axum::Json(serde_json::json!({ "error": message }))).into_response()
}

fn in_progress_response(lease: Duration) -> axum::response::Response {
    let mut resp = json_error(
        http::StatusCode::CONFLICT,
        "request with this idempotency key is already in progress",
    );
    let secs = lease.as_millis().div_ceil(1000).max(1);
    if let Ok(value) = HeaderValue::from_str(&secs.to_string()) {
        resp.headers_mut().insert(http::header::RETRY_AFTER, value);
    }
    resp
}

fn request_key<B>(req: &http::Request<B>, cfg: &Config) -> Option<String> {
    if !cfg.methods.contains(req.method()) {
        return None;
    }
    let value = req.headers().get(&cfg.header)?.to_str().ok()?.trim();
    if value.is_empty() {
        return None;
    }
    Some(value.to_string())
}

fn fingerprint<B>(req: &http::Request<B>) -> String {
    // shortcut: request body is not hashed so streaming bodies pass through
    // untouched; upgrade to a body hash if clients reuse keys across bodies.
    format!(
        "{} {}?{}",
        req.method(),
        req.uri().path(),
        req.uri().query().unwrap_or("")
    )
}

static OWNER_SEQ: AtomicU64 = AtomicU64::new(0);

fn next_owner() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let seq = OWNER_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("{}-{nanos}-{seq}", std::process::id())
}

fn safe_headers(headers: &http::HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .filter(|(name, _)| !SKIP_HEADERS.contains(&name.as_str()))
        .filter_map(|(name, value)| {
            value
                .to_str()
                .ok()
                .map(|v| (name.as_str().to_string(), v.to_string()))
        })
        .collect()
}

fn replay_response(stored: StoredResponse) -> axum::response::Response {
    let status = http::StatusCode::from_u16(stored.status)
        .unwrap_or(http::StatusCode::INTERNAL_SERVER_ERROR);
    let mut resp = axum::response::Response::new(axum::body::Body::from(stored.body));
    *resp.status_mut() = status;
    for (name, value) in stored.headers {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            resp.headers_mut().append(name, value);
        }
    }
    resp.headers_mut().insert(
        HeaderName::from_static(REPLAYED_HEADER),
        HeaderValue::from_static("true"),
    );
    resp
}

/// Releases an in-progress claim on drop (cancellation or panic) unless
/// disarmed or explicitly released after a successful commit.
struct ClaimGuard {
    store: Arc<dyn IdempotencyStore>,
    key: String,
    owner: String,
    armed: bool,
}

impl ClaimGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }

    async fn release(&mut self) {
        self.armed = false;
        if let Err(e) = self.store.release(&self.key, &self.owner).await {
            tracing::warn!(error = %e, key = %self.key, "failed to release idempotency claim");
        }
    }
}

impl Drop for ClaimGuard {
    fn drop(&mut self) {
        if self.armed {
            self.store
                .release_detached(self.key.clone(), self.owner.clone());
        }
    }
}

struct PrefixStream {
    prefix: VecDeque<Bytes>,
    rest: Pin<Box<axum::body::BodyDataStream>>,
}

impl Stream for PrefixStream {
    type Item = Result<Bytes, axum::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(chunk) = self.prefix.pop_front() {
            return Poll::Ready(Some(Ok(chunk)));
        }
        self.rest.as_mut().poll_next(cx)
    }
}

enum BodyOutcome {
    Buffered(Bytes),
    TooLarge(axum::body::Body),
}

/// Buffer the response body up to `max` bytes. If it exceeds the limit, stop
/// buffering and return a streaming body that yields the already-read chunks
/// followed by the untouched remainder.
async fn read_body(body: axum::body::Body, max: usize) -> Result<BodyOutcome, axum::Error> {
    let mut stream: Pin<Box<axum::body::BodyDataStream>> = Box::pin(body.into_data_stream());
    let mut buf = BytesMut::new();
    while let Some(chunk) = std::future::poll_fn(|cx| stream.as_mut().poll_next(cx)).await {
        let chunk = chunk?;
        if buf.len() + chunk.len() > max {
            let mut prefix = VecDeque::new();
            if !buf.is_empty() {
                prefix.push_back(buf.freeze());
            }
            if !chunk.is_empty() {
                prefix.push_back(chunk);
            }
            return Ok(BodyOutcome::TooLarge(axum::body::Body::from_stream(
                PrefixStream {
                    prefix,
                    rest: stream,
                },
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(BodyOutcome::Buffered(buf.freeze()))
}

impl<S, B> Service<http::Request<B>> for IdempotencyService<S>
where
    S: Service<http::Request<B>, Response = axum::response::Response> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: std::fmt::Display + Send + 'static,
    B: Send + 'static,
{
    type Response = axum::response::Response;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self.inner.poll_ready(cx) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(())),
            Poll::Ready(Err(e)) => {
                tracing::error!(error = %e, "idempotency inner service not ready");
                self.pending_error = Some(e.to_string());
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }

    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let cfg = Arc::clone(&self.cfg);
        let mut inner = self.inner.clone();
        let pending_error = self.pending_error.take();
        Box::pin(async move {
            if pending_error.is_some() {
                return Ok(json_error(
                    http::StatusCode::INTERNAL_SERVER_ERROR,
                    "internal server error",
                ));
            }
            let Some(key) = request_key(&req, &cfg) else {
                return Ok(match inner.call(req).await {
                    Ok(resp) => resp,
                    Err(e) => {
                        tracing::error!(error = %e, "idempotency inner service error");
                        json_error(
                            http::StatusCode::INTERNAL_SERVER_ERROR,
                            "internal server error",
                        )
                    }
                });
            };
            let fingerprint = fingerprint(&req);
            let owner = next_owner();
            let claim = match cfg
                .store
                .claim(&key, &owner, &fingerprint, cfg.lease_ttl)
                .await
            {
                Ok(claim) => claim,
                Err(e) => {
                    // Fail closed: without the store we cannot guarantee the
                    // write executes at most once.
                    tracing::error!(error = %e, "idempotency store claim failed");
                    return Ok(json_error(
                        http::StatusCode::INTERNAL_SERVER_ERROR,
                        "idempotency store unavailable",
                    ));
                }
            };
            match claim {
                Claim::InProgress => Ok(in_progress_response(cfg.lease_ttl)),
                Claim::FingerprintMismatch => Ok(json_error(
                    http::StatusCode::CONFLICT,
                    "idempotency key reused with a different request",
                )),
                Claim::Completed(stored) => Ok(replay_response(stored)),
                Claim::Acquired => {
                    let mut guard = ClaimGuard {
                        store: Arc::clone(&cfg.store),
                        key: key.clone(),
                        owner: owner.clone(),
                        armed: true,
                    };
                    let resp = match inner.call(req).await {
                        Ok(resp) => resp,
                        Err(e) => {
                            tracing::error!(error = %e, "idempotency inner service error");
                            guard.release().await;
                            return Ok(json_error(
                                http::StatusCode::INTERNAL_SERVER_ERROR,
                                "internal server error",
                            ));
                        }
                    };
                    let (parts, body) = resp.into_parts();
                    match read_body(body, cfg.max_body_bytes).await {
                        Ok(BodyOutcome::Buffered(bytes)) => {
                            let stored = StoredResponse {
                                status: parts.status.as_u16(),
                                headers: safe_headers(&parts.headers),
                                body: bytes.to_vec(),
                            };
                            match cfg
                                .store
                                .complete(&key, &owner, &stored, cfg.completed_ttl)
                                .await
                            {
                                Ok(true) => guard.disarm(),
                                Ok(false) => {
                                    tracing::warn!(
                                        key = %key,
                                        "idempotency claim lost before completion"
                                    );
                                    guard.disarm();
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        error = %e,
                                        key = %key,
                                        "failed to persist idempotent response"
                                    );
                                    guard.release().await;
                                }
                            }
                            Ok(axum::response::Response::from_parts(
                                parts,
                                axum::body::Body::from(bytes),
                            ))
                        }
                        Ok(BodyOutcome::TooLarge(body)) => {
                            tracing::warn!(
                                key = %key,
                                limit = cfg.max_body_bytes,
                                "response body exceeds idempotency cache limit; not caching"
                            );
                            guard.release().await;
                            Ok(axum::response::Response::from_parts(parts, body))
                        }
                        Err(e) => {
                            tracing::error!(
                                error = %e,
                                "failed to read response body for idempotency caching"
                            );
                            guard.release().await;
                            Ok(json_error(
                                http::StatusCode::INTERNAL_SERVER_ERROR,
                                "internal server error",
                            ))
                        }
                    }
                }
            }
        })
    }
}

#[cfg(test)]
mod tests;
