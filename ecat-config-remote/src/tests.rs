// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use axum::extract::State;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;

/// mock Consul 的 watch 状态：(index, KV entries)
type MockConsulState = (u64, Vec<(String, String)>);

#[test]
fn consul_source_constructs() {
    let _src = ConsulConfigSource::new("http://consul:8500", "app/config").token("secret");
}

#[test]
fn base64_decode_simple() {
    let result = base64::engine::general_purpose::STANDARD
        .decode("aGVsbG8=")
        .unwrap();
    assert_eq!(String::from_utf8(result).unwrap(), "hello");
}

#[test]
fn kv_entry_decoded_value_cases() {
    let enc = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
    let entry = ConsulKvEntry {
        key: "k".into(),
        value: Some(enc("hello")),
    };
    assert_eq!(entry.decoded_value().as_deref(), Some("hello"));

    let entry = ConsulKvEntry {
        key: "k".into(),
        value: None,
    };
    assert_eq!(entry.decoded_value(), None);

    let entry = ConsulKvEntry {
        key: "k".into(),
        value: Some("!!not-base64!!".into()),
    };
    assert_eq!(entry.decoded_value(), None);

    // base64 合法但解码后不是 UTF-8
    let entry = ConsulKvEntry {
        key: "k".into(),
        value: Some(base64::engine::general_purpose::STANDARD.encode(b"\xff\xfe")),
    };
    assert_eq!(entry.decoded_value(), None);
}

#[tokio::test]
async fn fetch_with_index_requires_x_consul_index_header() {
    let base_url = spawn_mock_consul_no_index().await;
    let source = ConsulConfigSource::new(base_url, "app");
    let err = source.fetch(Some("1")).await.unwrap_err();
    assert!(
        err.to_string().contains("missing X-Consul-Index"),
        "got: {err}"
    );
}

#[tokio::test]
async fn load_nested_keys_become_dotted() {
    let (base_url, tx) = spawn_mock_consul().await;
    tx.send((
        1u64,
        vec![
            ("app/nested/key".to_string(), "{\"a\":1}".to_string()),
            ("app/simple".to_string(), "\"str\"".to_string()),
            ("app/badjson".to_string(), "not-json".to_string()),
            // prefix `app` 不得把 `app2/...` 的键算进来
            ("app2/other".to_string(), "\"nope\"".to_string()),
        ],
    ))
    .unwrap();
    let source = ConsulConfigSource::new(base_url, "app");
    let map = source.load().await.unwrap();
    assert_eq!(map.get("nested.key"), Some(&serde_json::json!({"a": 1})));
    assert_eq!(map.get("simple"), Some(&serde_json::json!("str")));
    assert_eq!(
        map.get("badjson"),
        Some(&serde_json::Value::String("not-json".into()))
    );
    assert!(!map.contains_key("2.other"), "prefix boundary: {map:?}");
    assert!(!map.contains_key("other"), "prefix boundary: {map:?}");
}

async fn spawn_mock_consul() -> (String, watch::Sender<MockConsulState>) {
    let (tx, rx) = watch::channel((1u64, vec![("app/key".to_string(), "{\"a\":1}".to_string())]));
    let app = axum::Router::new()
        .route("/v1/kv/{prefix}", axum::routing::get(kv_handler))
        .with_state(rx);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), tx)
}

async fn kv_handler(
    State(mut rx): State<watch::Receiver<MockConsulState>>,
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
) -> axum::response::Response {
    let requested: u64 = params
        .get("index")
        .and_then(|i| i.parse().ok())
        .unwrap_or(0);
    if params.contains_key("index") {
        // 模拟 Consul 阻塞查询：等待状态变化或 1s 超时后返回
        let deadline = tokio::time::sleep(Duration::from_secs(1));
        tokio::pin!(deadline);
        loop {
            if rx.borrow().0 > requested {
                break;
            }
            tokio::select! {
                _ = &mut deadline => break,
                _ = rx.changed() => {
                    if rx.borrow().0 > requested {
                        break;
                    }
                }
            }
        }
    }
    let (cur_idx, entries) = rx.borrow().clone();
    kv_response(cur_idx, &entries)
}

fn kv_response(cur_idx: u64, entries: &[(String, String)]) -> axum::response::Response {
    let body: Vec<serde_json::Value> = entries
        .iter()
        .map(|(k, v)| {
            serde_json::json!({
                "Key": k,
                "Value": base64::engine::general_purpose::STANDARD.encode(v),
            })
        })
        .collect();
    let mut resp = axum::response::Response::new(axum::body::Body::from(
        serde_json::to_string(&body).unwrap(),
    ));
    resp.headers_mut()
        .insert("X-Consul-Index", cur_idx.to_string().parse().unwrap());
    if entries.is_empty() {
        // Consul 在前缀下无 key 时返回 404
        *resp.status_mut() = axum::http::StatusCode::NOT_FOUND;
    }
    resp
}

/// 可切换故障的 mock：fail=true 时返回 500，否则返回正常 KV 数据。
async fn spawn_mock_consul_fail() -> (String, Arc<AtomicBool>) {
    let fail = Arc::new(AtomicBool::new(true));
    let app = axum::Router::new()
        .route("/v1/kv/{prefix}", axum::routing::get(fail_kv_handler))
        .with_state(fail.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{addr}"), fail)
}

async fn fail_kv_handler(State(fail): State<Arc<AtomicBool>>) -> axum::response::Response {
    if fail.load(Ordering::SeqCst) {
        return axum::http::Response::builder()
            .status(500)
            .body(axum::body::Body::from("mock failure"))
            .unwrap();
    }
    kv_response(1u64, &[("app/key".to_string(), "{\"a\":1}".to_string())])
}

#[tokio::test]
async fn watch_first_frame_and_change() {
    let (base_url, tx) = spawn_mock_consul().await;
    let source = ConsulConfigSource::new(base_url, "app");
    let mut rx = source.watch();
    let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("first frame timed out")
        .unwrap()
        .unwrap();
    assert_eq!(first.get("key"), Some(&serde_json::json!({"a": 1})));

    tx.send((
        2u64,
        vec![("app/key2".to_string(), "{\"b\":2}".to_string())],
    ))
    .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("change timed out")
        .unwrap()
        .unwrap();
    assert_eq!(second.get("key2"), Some(&serde_json::json!({"b": 2})));
    assert!(!second.contains_key("key"));
}

#[tokio::test]
async fn watch_same_index_dedupes() {
    let (base_url, _tx) = spawn_mock_consul().await;
    let source = ConsulConfigSource::new(base_url, "app");
    let mut rx = source.watch();
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("first frame timed out")
        .unwrap()
        .unwrap();
    // 状态不变：服务器 1s 后返回同 index，不应推送
    let result = tokio::time::timeout(Duration::from_millis(2000), rx.recv()).await;
    assert!(result.is_err(), "no message expected on same index");
}

/// 不发送 X-Consul-Index 的 mock：模拟不支持索引的服务器。
async fn spawn_mock_consul_no_index() -> String {
    let app = axum::Router::new().route("/v1/kv/{prefix}", axum::routing::get(no_index_kv_handler));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

async fn no_index_kv_handler() -> axum::response::Response {
    // 只有 body，没有任何 X-Consul-Index 响应头
    kv_response_without_index(1u64, &[("app/key".to_string(), "{\"a\":1}".to_string())])
}

fn kv_response_without_index(
    _cur_idx: u64,
    entries: &[(String, String)],
) -> axum::response::Response {
    let body: Vec<serde_json::Value> = entries
        .iter()
        .map(|(k, v)| {
            serde_json::json!({
                "Key": k,
                "Value": base64::engine::general_purpose::STANDARD.encode(v),
            })
        })
        .collect();
    axum::response::Response::new(axum::body::Body::from(
        serde_json::to_string(&body).unwrap(),
    ))
}

#[tokio::test]
async fn watch_without_index_first_frame_then_backoff() {
    let base_url = spawn_mock_consul_no_index().await;
    let source = ConsulConfigSource::new(base_url, "app");
    let mut rx = source.watch();

    // 首帧必须推送（否则数据永远拿不到）
    let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("first frame timed out")
        .unwrap()
        .unwrap();
    assert_eq!(first.get("key"), Some(&serde_json::json!({"a": 1})));

    // 缺 X-Consul-Index 时应有 1s 退避：500ms 内不应有第二帧（紧循环保护）
    let result = tokio::time::timeout(Duration::from_millis(500), rx.recv()).await;
    assert!(result.is_err(), "no message expected during backoff");

    // 退避后应收到第二帧（轮询语义：服务器数据仍在推送）
    let second = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("second frame timed out")
        .unwrap()
        .unwrap();
    assert_eq!(second.get("key"), Some(&serde_json::json!({"a": 1})));
}

#[test]
fn strip_key_prefix_enforces_slash_boundary() {
    assert_eq!(strip_key_prefix("app/config/k", "app/config"), Some("k"));
    assert_eq!(strip_key_prefix("app/config", "app/config"), Some(""));
    assert_eq!(strip_key_prefix("app/config/k", "app/config/"), Some("k"));
    assert_eq!(strip_key_prefix("app/config2/k", "app/config"), None);
    assert_eq!(strip_key_prefix("app/config2", "app/config"), None);
    assert_eq!(strip_key_prefix("any/key", ""), Some("any/key"));
}

#[tokio::test]
async fn load_404_is_empty_map() {
    let app = axum::Router::new().route(
        "/v1/kv/{prefix}",
        axum::routing::get(|| async { (axum::http::StatusCode::NOT_FOUND, "no keys") }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let source = ConsulConfigSource::new(format!("http://{addr}"), "app");
    assert!(source.load().await.unwrap().is_empty());
}

#[tokio::test]
async fn watch_emits_empty_after_all_keys_deleted() {
    let (base_url, tx) = spawn_mock_consul().await;
    let source = ConsulConfigSource::new(base_url, "app");
    let mut rx = source.watch();
    let first = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("first frame timed out")
        .unwrap()
        .unwrap();
    assert!(!first.is_empty());

    tx.send((2u64, vec![])).unwrap();
    let empty = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("empty frame timed out")
        .unwrap()
        .unwrap();
    assert!(
        empty.is_empty(),
        "404 after deleting all keys must emit empty map"
    );
}

#[tokio::test]
async fn watch_resets_index_after_error() {
    let queries = Arc::new(std::sync::Mutex::new(Vec::<Option<String>>::new()));
    let q = queries.clone();
    let app = axum::Router::new().route(
        "/v1/kv/{prefix}",
        axum::routing::get(
            move |axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>| {
                let q = q.clone();
                async move {
                    let len = {
                        let mut v = q.lock().unwrap();
                        v.push(params.get("index").cloned());
                        v.len()
                    };
                    match len {
                        1 => kv_response(5, &[("app/key".into(), "{\"a\":1}".into())]),
                        2 => axum::http::Response::builder()
                            .status(500)
                            .body(axum::body::Body::from("boom"))
                            .unwrap(),
                        _ => kv_response(6, &[("app/key".into(), "{\"a\":2}".into())]),
                    }
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let source = ConsulConfigSource::new(format!("http://{addr}"), "app");
    let mut rx = source.watch();
    tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("first frame timed out")
        .unwrap()
        .unwrap();
    let err = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("error frame timed out")
        .unwrap();
    assert!(err.is_err());
    let ok = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("recovery frame timed out")
        .unwrap()
        .unwrap();
    assert_eq!(ok.get("key"), Some(&serde_json::json!({"a": 2})));
    let qs = queries.lock().unwrap().clone();
    assert_eq!(qs[0], None);
    assert_eq!(qs[1], Some("5".into()));
    assert_eq!(qs[2], None, "error must reset blocking index");
}

#[tokio::test]
async fn token_rejects_plain_http_remote() {
    let source = ConsulConfigSource::new("http://consul.internal:8500", "app").token("secret");
    let err = source.load().await.unwrap_err();
    assert!(err.to_string().contains("https"), "got: {err}");

    // 回环 http 仍是开发允许的
    let (base_url, _tx) = spawn_mock_consul().await;
    let source = ConsulConfigSource::new(base_url, "app").token("secret");
    assert!(source.load().await.is_ok());
}

#[tokio::test]
async fn watch_error_then_recovers() {
    let (base_url, fail) = spawn_mock_consul_fail().await;
    let source = ConsulConfigSource::new(base_url, "app");
    let mut rx = source.watch();

    // 服务器 500：应收到 Err，且 channel 未关闭（后台任务仍在运行）
    let err = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("error frame timed out")
        .expect("channel closed, task must keep running");
    assert!(err.is_err(), "expected Err, got {err:?}");

    // 恢复后：1s 退避重试，应收到正常配置帧
    fail.store(false, Ordering::SeqCst);
    let ok = tokio::time::timeout(Duration::from_secs(3), rx.recv())
        .await
        .expect("recovery frame timed out")
        .expect("channel closed, task must keep running")
        .expect("expected Ok after recovery");
    assert_eq!(ok.get("key"), Some(&serde_json::json!({"a": 1})));
}
