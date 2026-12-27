// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[tokio::test]
async fn static_resolver_resolves() {
    let resolver = StaticResolver::single("auth", "http://localhost:8080");
    let eps = resolver.resolve("auth").await.unwrap();
    assert_eq!(eps, vec!["http://localhost:8080"]);
}

#[tokio::test]
async fn static_resolver_not_found() {
    let resolver = StaticResolver::new();
    assert!(resolver.resolve("unknown").await.is_err());
}

#[test]
fn round_robin_picks() {
    let balancer = RoundRobin::new();
    let eps = vec!["a".into(), "b".into(), "c".into()];
    let picks: Vec<_> = (0..6).map(|_| balancer.pick(&eps).unwrap()).collect();
    assert_eq!(picks, ["a", "b", "c", "a", "b", "c"]);
}

#[test]
fn round_robin_empty() {
    assert_eq!(RoundRobin::new().pick(&[]), None);
}

#[test]
fn random_empty() {
    assert_eq!(RandomBalancer.pick(&[]), None);
}

#[tokio::test]
async fn client_builder_requires_resolver() {
    let result = HttpClient::builder().build();
    assert!(result.is_err());
}

#[tokio::test]
async fn client_builder_with_resolver() {
    let resolver = StaticResolver::single("svc", "http://localhost:9000");
    let client = HttpClient::builder()
        .resolver(resolver)
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    assert_eq!(client.timeout, Duration::from_secs(3));
}

#[tokio::test]
async fn client_does_not_follow_redirects() {
    // 本地 mini server：/first 302 → /target；Policy::none 时客户端
    // 直接拿到 302 而不是跟随到 /target。
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        use std::io::{Read, Write};
        for _ in 0..2 {
            let Ok((mut sock, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 4096];
            let n = sock.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]);
            let target = req.contains("GET /target");
            let body: &[u8] = if target {
                b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
            } else {
                b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:9999/target\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            };
            let _ = sock.write_all(body);
        }
    });
    let resolver = StaticResolver::single("svc", format!("http://{addr}"));
    let client = HttpClient::builder()
        .resolver(resolver)
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();
    let resp = client.get("svc", "/first").await.unwrap();
    assert_eq!(resp.status(), 302, "must not follow redirects");
}

#[test]
fn join_url_normalizes_paths() {
    assert_eq!(
        join_url("http://h:8080", "/health").unwrap(),
        "http://h:8080/health"
    );
    // RFC 3986：无前导斜杠的相对引用替换末段路径
    assert_eq!(
        join_url("http://h:8080/base/", "sub").unwrap(),
        "http://h:8080/base/sub"
    );
    assert_eq!(
        join_url("http://h:8080/base", "sub").unwrap(),
        "http://h:8080/sub"
    );
    assert_eq!(
        join_url("http://h:8080/base", "/health").unwrap(),
        "http://h:8080/health"
    );
    assert!(join_url("not a url", "/x").is_err());
}

/// 端点缺少 scheme 或格式非法时在 from_shared 阶段报错，不发起网络连接。
#[tokio::test]
async fn grpc_connect_rejects_invalid_endpoint_without_network() {
    let client = GrpcClient::builder()
        .resolver(StaticResolver::single("svc", "not a uri"))
        .build()
        .unwrap();
    let err = client.connect("svc").await.unwrap_err();
    assert!(err.contains("invalid endpoint"), "got: {err}");

    // 无 scheme：tonic 不提供默认 scheme，同样在解析阶段拒绝
    let client = GrpcClient::builder()
        .resolver(StaticResolver::single("svc", "localhost:8080"))
        .build()
        .unwrap();
    let err = client.connect("svc").await.unwrap_err();
    assert!(
        err.contains("invalid endpoint") || err.contains("grpc connect failed"),
        "got: {err}"
    );
}

fn resolver_for(name: &str, endpoints: Vec<String>) -> StaticResolver {
    let mut map = HashMap::new();
    map.insert(name.to_string(), endpoints);
    StaticResolver {
        endpoints: Arc::new(RwLock::new(map)),
    }
}

fn dead_endpoint() -> String {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    format!("http://{}", l.local_addr().unwrap())
}

fn spawn_http(status: &'static str, hits: Arc<AtomicUsize>) -> String {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut sock) = stream else { break };
            hits.fetch_add(1, Ordering::SeqCst);
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf);
            let resp = if status == "500" {
                "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            } else {
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
            };
            let _ = sock.write_all(resp.as_bytes());
        }
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn get_fails_over_and_cools_down_dead_endpoint() {
    let dead = dead_endpoint();
    let hits = Arc::new(AtomicUsize::new(0));
    let live = spawn_http("200", hits.clone());
    let resolver = resolver_for("svc", vec![dead.clone(), live]);
    let client = HttpClient::builder()
        .resolver(resolver)
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let resp = client.get("svc", "/x").await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
    assert!(
        client.failed_until.lock().unwrap().contains_key(&dead),
        "dead endpoint must be cooled down"
    );
    // 冷却期内第二次请求直接选中存活端点
    let resp = client.get("svc", "/x").await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(hits.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn post_fails_over_on_connect_error() {
    let dead = dead_endpoint();
    let hits = Arc::new(AtomicUsize::new(0));
    let live = spawn_http("200", hits.clone());
    let client = HttpClient::builder()
        .resolver(resolver_for("svc", vec![dead, live]))
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let resp = client.post("svc", "/x", b"body").await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn get_retries_5xx_but_post_does_not() {
    let hits_500 = Arc::new(AtomicUsize::new(0));
    let hits_200 = Arc::new(AtomicUsize::new(0));
    let e500 = spawn_http("500", hits_500.clone());
    let e200 = spawn_http("200", hits_200.clone());

    // GET：首个端点 5xx → 重试下一个端点
    let get_client = HttpClient::builder()
        .resolver(resolver_for("svc", vec![e500.clone(), e200.clone()]))
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let resp = get_client.get("svc", "/x").await.unwrap();
    assert_eq!(resp.status(), 200);
    assert_eq!(hits_500.load(Ordering::SeqCst), 1);
    assert_eq!(hits_200.load(Ordering::SeqCst), 1);

    // POST：可能已送达服务端，5xx 不重试
    let post_client = HttpClient::builder()
        .resolver(resolver_for("svc", vec![e500, e200]))
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    let resp = post_client.post("svc", "/x", b"body").await.unwrap();
    assert_eq!(resp.status(), 500);
    assert_eq!(hits_500.load(Ordering::SeqCst), 2);
    assert_eq!(
        hits_200.load(Ordering::SeqCst),
        1,
        "POST must not retry 5xx"
    );
}

#[tokio::test]
async fn get_rejects_protocol_relative_path_before_network() {
    let client = HttpClient::builder()
        .resolver(StaticResolver::single("svc", "http://127.0.0.1:1"))
        .build()
        .unwrap();
    let err = client.get("svc", "//evil.example/x").await.unwrap_err();
    assert!(err.contains("protocol-relative"), "got: {err}");
    let err = client
        .get("svc", "https://evil.example/x")
        .await
        .unwrap_err();
    assert!(err.contains("relative"), "got: {err}");
}

#[test]
fn join_url_rejects_protocol_relative_and_absolute_urls() {
    assert!(join_url("http://h:8080", "//evil.example/x").is_err());
    assert!(join_url("http://h:8080", "https://evil.example/x").is_err());
    assert!(join_url("http://h:8080", "http://evil.example").is_err());
    assert!(join_url("http://h:8080", "/\\evil.example/x").is_err());
    assert!(join_url("http://h:8080", "javascript:alert(1)").is_err());
}

#[test]
fn grpc_builder_requires_resolver() {
    assert!(GrpcClient::builder().build().is_err());
}

#[test]
fn grpc_builder_rejects_mismatched_and_missing_tls_files() {
    let mut cert_only = TlsConfig::new();
    cert_only.client_cert = Some("/tmp/cert.pem".into());
    let err = GrpcClient::builder()
        .resolver(StaticResolver::single("svc", "http://localhost:9000"))
        .tls(cert_only)
        .build()
        .err()
        .unwrap();
    assert!(err.contains("together"), "got: {err}");

    let err = GrpcClient::builder()
        .resolver(StaticResolver::single("svc", "http://localhost:9000"))
        .tls(TlsConfig::new().with_ca_cert("/nonexistent/ecat-ca.pem"))
        .build()
        .err()
        .unwrap();
    assert!(err.contains("read ca cert"), "got: {err}");
}

#[test]
fn grpc_builder_accepts_timeout_and_tls_files() {
    let dir = std::env::temp_dir().join(format!("ecat-client-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let ca = dir.join("ca.pem");
    std::fs::write(
        &ca,
        b"-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n",
    )
    .unwrap();
    let client = GrpcClient::builder()
        .resolver(StaticResolver::single("svc", "https://localhost:9000"))
        .timeout(Duration::from_secs(2))
        .tls(TlsConfig::new().with_ca_cert(ca))
        .build()
        .unwrap();
    assert_eq!(client.timeout, Some(Duration::from_secs(2)));
    assert!(client.tls.is_some());
    let _ = std::fs::remove_dir_all(&dir);
}
