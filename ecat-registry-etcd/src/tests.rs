// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

async fn spawn_app(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// mock etcd 的 lease/kv 端点：记录 keepalive 调用次数与 deleterange 请求体。
async fn spawn_mock_etcd() -> (String, Arc<AtomicUsize>, Arc<Mutex<Vec<serde_json::Value>>>) {
    let keepalives = Arc::new(AtomicUsize::new(0));
    let ka = keepalives.clone();
    let deletes = Arc::new(Mutex::new(Vec::new()));
    let del = deletes.clone();
    let app = axum::Router::new()
        .route(
            "/v3/lease/grant",
            axum::routing::post(|| async { axum::Json(serde_json::json!({"ID": "123"})) }),
        )
        .route(
            "/v3/kv/put",
            axum::routing::post(|| async { axum::Json(serde_json::json!({"header": {}})) }),
        )
        .route(
            "/v3/kv/deleterange",
            axum::routing::post(move |body: axum::Json<serde_json::Value>| async move {
                del.lock().unwrap_or_else(|e| e.into_inner()).push(body.0);
                axum::Json(serde_json::json!({"header": {}}))
            }),
        )
        .route(
            "/v3/lease/keepalive",
            axum::routing::post(move || async move {
                ka.fetch_add(1, Ordering::SeqCst);
                axum::Json(serde_json::json!({"result": {"ID": "123"}}))
            }),
        );
    (spawn_app(app).await, keepalives, deletes)
}

#[test]
fn etcd_registry_constructs() {
    let _reg = EtcdRegistry::new(vec!["http://localhost:2379".into()], "ecat").lease_ttl(60);
}

#[test]
fn b64_roundtrip() {
    let input = "hello-world";
    let encoded = b64(input);
    let decoded = decode_b64_str(&encoded).unwrap();
    assert_eq!(decoded, input);
}

#[tokio::test]
async fn register_keeps_lease_alive_until_deregister() {
    let (base_url, keepalives, _) = spawn_mock_etcd().await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat").lease_ttl(3);
    let registration = reg.register(ServiceInfo::new("svc", "1.0")).await.unwrap();

    // lease_ttl=3 → 每 1 秒续约一次；等待首个 keepalive 到达
    tokio::time::timeout(Duration::from_secs(5), async {
        while keepalives.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("keepalive never arrived");
    assert!(!reg.keepalives.lock().unwrap().is_empty());

    reg.deregister(&registration.id).await.unwrap();
    assert!(reg.keepalives.lock().unwrap().is_empty());
}

#[test]
fn prefix_end_bounds_empty_and_regular() {
    assert_eq!(prefix_end(""), "");
    assert_eq!(prefix_end("/a/b"), "/a/c");
    assert_eq!(
        prefix_end("/ecat/services/ecat/svc/"),
        "/ecat/services/ecat/svc0"
    );
    assert_eq!(prefix_end("ÿ"), "\u{fffd}\u{fffd}");
}

#[tokio::test]
async fn deregister_deletes_only_own_instance_key() {
    let (base_url, _, deletes) = spawn_mock_etcd().await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    let registration = reg.register(ServiceInfo::new("svc", "1.0")).await.unwrap();
    assert!(registration.id.starts_with("svc/"), "per-instance id");

    reg.deregister(&registration.id).await.unwrap();
    let reqs = deletes.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0]["key"],
        b64(&format!("/ecat/services/ecat/{}", registration.id)),
        "delete must target exactly this instance key"
    );
    assert!(reqs[0].get("range_end").is_none(), "no range delete");
    assert!(reg.keepalives.lock().unwrap().is_empty());
}

#[tokio::test]
async fn deregister_unknown_id_still_sends_exact_delete() {
    let (base_url, _, deletes) = spawn_mock_etcd().await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    reg.deregister("missing").await.unwrap();
    let reqs = deletes.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(reqs[0]["key"], b64("/ecat/services/ecat/missing"));
    assert!(reqs[0].get("range_end").is_none());
}

/// 按 (路径, 响应体) 列表起一个 mock etcd 服务，返回 base_url。
async fn spawn_mock(routes: &[(&str, serde_json::Value)]) -> String {
    let mut app = axum::Router::new();
    for (path, body) in routes {
        let body = body.clone();
        app = app.route(
            path,
            axum::routing::post(move || {
                let body = body.clone();
                async move { axum::Json(body) }
            }),
        );
    }
    spawn_app(app).await
}

#[tokio::test]
async fn discover_decodes_and_parses_kvs_skipping_bad_values() {
    let svc = ServiceInfo::new("web", "2.0").with_endpoint("http://10.0.0.5:8080");
    let value = serde_json::to_string(&svc).unwrap();
    let body = serde_json::json!({"kvs": [
        {"key": b64("k1"), "value": b64(&value)},
        {"key": b64("k2"), "value": "%%%not-base64%%%"},
        {"key": b64("k3"), "value": b64("not json")},
    ]});
    let base_url = spawn_mock(&[("/v3/kv/range", body)]).await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    let services = reg.discover("web").await.unwrap();
    assert_eq!(services.len(), 1, "invalid values must be skipped");
    assert_eq!(services[0].name, "web");
    assert_eq!(services[0].version, "2.0");
    assert_eq!(services[0].endpoints, vec!["http://10.0.0.5:8080"]);
}

#[tokio::test]
async fn list_services_ranges_service_prefix_and_dedups() {
    let seen = Arc::new(Mutex::new(None::<serde_json::Value>));
    let s = seen.clone();
    let a = serde_json::to_string(&ServiceInfo::new("b-svc", "1.0")).unwrap();
    let b = serde_json::to_string(&ServiceInfo::new("a-svc", "1.0")).unwrap();
    let app = axum::Router::new().route(
        "/v3/kv/range",
        axum::routing::post(move |axum::Json(body): axum::Json<serde_json::Value>| {
            let s = s.clone();
            async move {
                *s.lock().unwrap() = Some(body);
                axum::Json(serde_json::json!({"kvs": [
                    {"key": "x", "value": b64(&a)},
                    {"key": "y", "value": b64(&b)},
                    {"key": "z", "value": b64(&a)},
                ]}))
            }
        }),
    );
    let base_url = spawn_app(app).await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    assert_eq!(reg.list_services().await.unwrap(), vec!["a-svc", "b-svc"]);
    let req = seen.lock().unwrap().take().unwrap();
    assert_eq!(
        decode_b64_str(req["key"].as_str().unwrap()).unwrap(),
        "/ecat/services/ecat/"
    );
}

/// 有状态 mock：维护 KV 存储并支持精确/范围删除。
async fn spawn_stateful_mock() -> (String, Arc<Mutex<HashMap<String, Vec<u8>>>>) {
    let store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    let leases = Arc::new(AtomicUsize::new(0));
    let l = leases.clone();
    let st = store.clone();
    let app = axum::Router::new()
        .route(
            "/v3/lease/grant",
            axum::routing::post(move || {
                let id = l.fetch_add(1, Ordering::SeqCst) + 1;
                async move { axum::Json(serde_json::json!({"ID": id.to_string()})) }
            }),
        )
        .route(
            "/v3/kv/put",
            axum::routing::post({
                let st = st.clone();
                move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let st = st.clone();
                    async move {
                        let key = decode_b64_str(body["key"].as_str().unwrap()).unwrap();
                        let value = base64::engine::general_purpose::STANDARD
                            .decode(body["value"].as_str().unwrap())
                            .unwrap();
                        st.lock().unwrap().insert(key, value);
                        axum::Json(serde_json::json!({"header": {}}))
                    }
                }
            }),
        )
        .route(
            "/v3/kv/deleterange",
            axum::routing::post({
                let st = st.clone();
                move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let st = st.clone();
                    async move {
                        let key = decode_b64_str(body["key"].as_str().unwrap()).unwrap();
                        let mut map = st.lock().unwrap();
                        match body.get("range_end").and_then(|v| v.as_str()) {
                            Some(end) => {
                                let end = decode_b64_str(end).unwrap();
                                map.retain(|k, _| {
                                    !(k.as_str() >= key.as_str() && k.as_str() < end.as_str())
                                });
                            }
                            None => {
                                map.remove(&key);
                            }
                        }
                        axum::Json(serde_json::json!({"header": {}}))
                    }
                }
            }),
        )
        .route(
            "/v3/kv/range",
            axum::routing::post({
                let st = st.clone();
                move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let st = st.clone();
                    async move {
                        let key = decode_b64_str(body["key"].as_str().unwrap()).unwrap();
                        let end = decode_b64_str(body["range_end"].as_str().unwrap()).unwrap();
                        let map = st.lock().unwrap();
                        let kvs: Vec<serde_json::Value> = map
                            .iter()
                            .filter(|(k, _)| {
                                k.as_str() >= key.as_str() && k.as_str() < end.as_str()
                            })
                            .map(|(k, v)| {
                                serde_json::json!({
                                    "key": b64(k),
                                    "value": base64::engine::general_purpose::STANDARD.encode(v),
                                })
                            })
                            .collect();
                        axum::Json(serde_json::json!({"kvs": kvs}))
                    }
                }
            }),
        )
        .route(
            "/v3/lease/keepalive",
            axum::routing::post(|| async {
                axum::Json(serde_json::json!({"result": {"ID": "1"}}))
            }),
        );
    (spawn_app(app).await, store)
}

#[tokio::test]
async fn deregister_one_replica_keeps_other() {
    let (base_url, store) = spawn_stateful_mock().await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat").lease_ttl(30);
    let a = reg.register(ServiceInfo::new("svc", "1.0")).await.unwrap();
    let b = reg.register(ServiceInfo::new("svc", "1.0")).await.unwrap();
    assert_ne!(a.id, b.id);
    assert_eq!(
        reg.keepalives.lock().unwrap().len(),
        2,
        "keepalive handles must be per-instance"
    );
    assert_eq!(reg.discover("svc").await.unwrap().len(), 2);

    reg.deregister(&a.id).await.unwrap();
    assert_eq!(reg.keepalives.lock().unwrap().len(), 1);
    assert_eq!(reg.discover("svc").await.unwrap().len(), 1);
    assert_eq!(store.lock().unwrap().len(), 1);
    assert_eq!(reg.list_services().await.unwrap(), vec!["svc"]);
}

#[tokio::test]
async fn lease_grant_status_error_surfaces_body() {
    let app = axum::Router::new().route(
        "/v3/lease/grant",
        axum::routing::post(|| async {
            (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "grant boom")
        }),
    );
    let base_url = spawn_app(app).await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    let err = reg
        .register(ServiceInfo::new("svc", "1.0"))
        .await
        .err()
        .expect("grant must fail");
    assert!(err.to_string().contains("grant boom"), "got: {err}");
}

#[tokio::test]
async fn put_delete_range_status_errors_are_errors() {
    let app = axum::Router::new()
        .route(
            "/v3/lease/grant",
            axum::routing::post(|| async { axum::Json(serde_json::json!({"ID": "7"})) }),
        )
        .route(
            "/v3/kv/put",
            axum::routing::post(|| async { (axum::http::StatusCode::BAD_REQUEST, "put boom") }),
        )
        .route(
            "/v3/kv/deleterange",
            axum::routing::post(|| async {
                (axum::http::StatusCode::INTERNAL_SERVER_ERROR, "del boom")
            }),
        )
        .route(
            "/v3/kv/range",
            axum::routing::post(|| async { (axum::http::StatusCode::BAD_REQUEST, "range boom") }),
        );
    let base_url = spawn_app(app).await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    let err = reg
        .register(ServiceInfo::new("svc", "1.0"))
        .await
        .err()
        .expect("put must fail");
    assert!(err.to_string().contains("put boom"), "got: {err}");
    assert!(
        reg.keepalives.lock().unwrap().is_empty(),
        "no keepalive on failed put"
    );
    let err = reg.deregister("svc/x").await.unwrap_err();
    assert!(err.to_string().contains("del boom"), "got: {err}");
    for err in [
        reg.discover("svc").await.unwrap_err(),
        reg.list_services().await.unwrap_err(),
    ] {
        assert!(err.to_string().contains("range boom"), "got: {err}");
    }
}

#[tokio::test]
async fn register_tries_next_endpoint_on_transport_failure() {
    let dead = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", l.local_addr().unwrap())
    };
    let live = spawn_mock(&[
        ("/v3/lease/grant", serde_json::json!({"ID": "42"})),
        ("/v3/kv/put", serde_json::json!({"header": {}})),
        ("/v3/kv/deleterange", serde_json::json!({"header": {}})),
    ])
    .await;
    let reg = EtcdRegistry::new(vec![dead, live], "ecat");
    let registration = reg.register(ServiceInfo::new("svc", "1.0")).await.unwrap();
    reg.deregister(&registration.id).await.unwrap();
}

#[tokio::test]
async fn register_puts_base64_encoded_key_value_with_lease() {
    let puts = Arc::new(Mutex::new(Vec::new()));
    let p = puts.clone();
    let app = axum::Router::new()
        .route(
            "/v3/lease/grant",
            axum::routing::post(|| async { axum::Json(serde_json::json!({"ID": "42"})) }),
        )
        .route(
            "/v3/kv/put",
            axum::routing::post(move |body: axum::Json<serde_json::Value>| async move {
                p.lock().unwrap().push(body.0);
                axum::Json(serde_json::json!({"header": {}}))
            }),
        )
        .route(
            "/v3/kv/deleterange",
            axum::routing::post(|| async { axum::Json(serde_json::json!({"header": {}})) }),
        );
    let base_url = spawn_app(app).await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    let registration = reg
        .register(ServiceInfo::new("svc", "1.0").with_endpoint("http://h:1"))
        .await
        .unwrap();

    let put = puts.lock().unwrap().first().expect("put body").clone();
    assert_eq!(put["lease"], "42");
    let key = decode_b64_str(put["key"].as_str().unwrap()).unwrap();
    assert!(
        key.starts_with("/ecat/services/ecat/svc/"),
        "key must be under service prefix, got: {key}"
    );
    let val: ServiceInfo =
        serde_json::from_str(&decode_b64_str(put["value"].as_str().unwrap()).unwrap()).unwrap();
    assert_eq!(val.endpoints, vec!["http://h:1"]);

    reg.deregister(&registration.id).await.unwrap();
}

#[tokio::test]
async fn register_fails_when_lease_grant_malformed() {
    let base_url = spawn_mock(&[("/v3/lease/grant", serde_json::json!({"TTL": "30"}))]).await;
    let reg = EtcdRegistry::new(vec![base_url], "ecat");
    let err = match reg.register(ServiceInfo::new("svc", "1.0")).await {
        Ok(_) => panic!("register must fail when lease grant lacks ID"),
        Err(e) => e,
    };
    assert!(err.to_string().contains("no lease ID"), "got: {err}");
}
