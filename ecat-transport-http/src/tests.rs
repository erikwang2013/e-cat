// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use axum::{response::IntoResponse, routing::get};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tls_listener::ensure_crypto_provider;
use tokio::net::TcpStream;

async fn health() -> impl IntoResponse {
    "ok"
}

#[test]
fn new_sets_addr() {
    let srv = HttpServer::new("0.0.0.0:9000");
    assert_eq!(srv.addr, "0.0.0.0:9000");
}

#[test]
fn new_normalizes_bare_port_to_ipv4_wildcard() {
    let srv = HttpServer::new(":9000");
    assert_eq!(srv.addr, "0.0.0.0:9000");
}

#[test]
fn router_sets_router() {
    let router = Router::new().route("/health", get(health));
    let srv = HttpServer::new("0.0.0.0:9000").router(router);
    assert!(srv.router.is_some());
}

#[test]
fn new_without_router_has_none() {
    let srv = HttpServer::new("0.0.0.0:9000");
    assert!(srv.router.is_none());
}

#[cfg(feature = "metrics")]
#[tokio::test]
async fn auto_mounts_metrics_endpoint() {
    use tower::ServiceExt;
    let srv = HttpServer::new("127.0.0.1:0");
    let resp = srv
        .merged_router()
        .oneshot(
            axum::http::Request::builder()
                .uri("/metrics")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
}

#[cfg(not(feature = "metrics"))]
#[tokio::test]
async fn metrics_not_mounted_without_feature() {
    use tower::ServiceExt;
    let srv = HttpServer::new("127.0.0.1:0");
    let resp = srv
        .merged_router()
        .oneshot(
            axum::http::Request::builder()
                .uri("/metrics")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::NOT_FOUND);
}

fn write_pem_files(
    dir: &std::path::Path,
    suffix: &str,
    pair: &ecat_tls::CertPair,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let cert_path = dir.join(format!("{suffix}-cert.pem"));
    let key_path = dir.join(format!("{suffix}-key.pem"));
    std::fs::write(&cert_path, &pair.cert_pem).unwrap();
    std::fs::write(&key_path, &pair.key_pem).unwrap();
    (cert_path, key_path)
}

async fn free_port() -> u16 {
    let probe = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = probe.local_addr().unwrap().port();
    drop(probe);
    port
}

/// 在 TLS 连接上发起 /health 请求并读取响应（超时按空处理）。
async fn request_over_tls(mut tls: tokio_rustls::client::TlsStream<TcpStream>) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let _ = tls
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await;
    let mut buf = Vec::new();
    let _ =
        tokio::time::timeout(std::time::Duration::from_secs(5), tls.read_to_end(&mut buf)).await;
    String::from_utf8_lossy(&buf).into_owned()
}

fn client_config(
    root_pem: &str,
    client_pair: Option<&ecat_tls::CertPair>,
) -> Result<rustls::ClientConfig, String> {
    ensure_crypto_provider();
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(root_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())?
    {
        roots.add(cert).map_err(|e| e.to_string())?;
    }
    let builder = rustls::ClientConfig::builder().with_root_certificates(roots);
    match client_pair {
        Some(pair) => {
            let certs = CertificateDer::pem_slice_iter(pair.cert_pem.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| format!("parse client cert: {e}"))?;
            let key = PrivateKeyDer::from_pem_slice(pair.key_pem.as_bytes())
                .map_err(|e| format!("parse client key: {e}"))?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| e.to_string())
        }
        None => Ok(builder.with_no_client_auth()),
    }
}

async fn tls_client(
    root_pem: &str,
    client_pair: Option<&ecat_tls::CertPair>,
    port: u16,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, String> {
    let cfg = client_config(root_pem, client_pair)?;
    let connector = tokio_rustls::TlsConnector::from(Arc::new(cfg));
    let server_name =
        rustls::pki_types::ServerName::try_from("localhost").map_err(|e| e.to_string())?;
    // 服务端绑定存在竞争窗口：连接被拒时重试，直到超时。
    let mut last_err = String::new();
    for _ in 0..50 {
        let stream = match TcpStream::connect(("127.0.0.1", port)).await {
            Ok(stream) => stream,
            Err(e) => {
                last_err = format!("connect: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        return match connector.connect(server_name.clone(), stream).await {
            Ok(tls) => Ok(tls),
            Err(e) => Err(format!("tls handshake: {e}")),
        };
    }
    Err(last_err)
}

/// 经 UnixStream 对驱动双方握手：server 在阻塞线程上运行，本线程驱动 client。
/// 返回 (server 侧结果, client 侧结果)。注意 TLS 1.3 中服务端在其首条 flight
/// 就发送 Finished，客户端在服务端拒绝（如 mTLS 校验失败）前已完成自身握手，
/// 因此"拒绝"以 server 侧结果为准。
fn in_memory_handshake(
    server_cfg: rustls::ServerConfig,
    client_cfg: rustls::ClientConfig,
) -> (Result<(), String>, Result<(), String>) {
    use std::os::unix::net::UnixStream;
    let (server_side, mut client_side) = UnixStream::pair().expect("unix stream pair");
    let server_task = std::thread::spawn(move || {
        let mut server =
            rustls::ServerConnection::new(Arc::new(server_cfg)).map_err(|e| e.to_string())?;
        loop {
            match server.complete_io(&mut &server_side) {
                Ok(_) if server.is_handshaking() => {}
                Ok(_) => return Ok::<(), String>(()),
                Err(e) => return Err(format!("server: {e}")),
            }
        }
    });
    let server_name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let mut client = match rustls::ClientConnection::new(Arc::new(client_cfg), server_name) {
        Ok(c) => c,
        Err(e) => {
            let _ = server_task.join();
            return (Err(format!("{e}")), Err(format!("{e}")));
        }
    };
    let client_result = loop {
        match client.complete_io(&mut client_side) {
            Ok(_) if client.is_handshaking() => {}
            Ok(_) => break Ok(()),
            Err(e) => break Err(format!("client: {e}")),
        }
    };
    let server_result = server_task
        .join()
        .unwrap_or_else(|_| Err("server thread panicked".into()));
    (server_result, client_result)
}

fn client_cfg_without_cert(root_pem: &str) -> rustls::ClientConfig {
    client_config(root_pem, None).unwrap()
}

#[test]
fn mtls_config_rejects_anonymous_client_in_memory() {
    let dir = std::env::temp_dir().join(format!("ecat-http-mtls-cfg-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let srv = ecat_tls::generate_server_cert("localhost").unwrap();
    let client = ecat_tls::generate_client_cert("test-client").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &srv);
    let ca_path = dir.join("client-ca.pem");
    std::fs::write(&ca_path, &client.cert_pem).unwrap();

    let server_cfg =
        build_server_config(&TlsConfig::new(cert_path, key_path).with_client_auth(ca_path))
            .unwrap();
    // 匿名客户端：服务端必须拒绝（TLS 1.3 下以服务端结果为准）。
    let (server_r, _client_r) =
        in_memory_handshake(server_cfg.clone(), client_cfg_without_cert(&srv.cert_pem));
    assert!(
        server_r.is_err(),
        "anonymous client must be rejected, got {server_r:?}"
    );

    // 不受信任的客户端证书：服务端必须拒绝。
    let wrong = ecat_tls::generate_client_cert("wrong-client").unwrap();
    let (server_r, _client_r) = in_memory_handshake(
        server_cfg.clone(),
        client_config(&srv.cert_pem, Some(&wrong)).unwrap(),
    );
    assert!(
        server_r.is_err(),
        "untrusted client cert must be rejected, got {server_r:?}"
    );

    // 受信任的客户端证书：双方握手成功。
    let (server_r, client_r) = in_memory_handshake(
        server_cfg,
        client_config(&srv.cert_pem, Some(&client)).unwrap(),
    );
    assert!(
        server_r.is_ok(),
        "trusted client must be accepted, got {server_r:?}"
    );
    assert!(
        client_r.is_ok(),
        "trusted client handshake failed: {client_r:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tls_server_completes_handshake_and_serves_http() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let dir = std::env::temp_dir().join(format!("ecat-http-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let srv = ecat_tls::generate_server_cert("localhost").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &srv);

    let port = free_port().await;
    let server = Arc::new(
        HttpServer::new(format!("127.0.0.1:{port}"))
            .router(Router::new().route("/health", get(health)))
            .tls(TlsConfig::new(cert_path, key_path)),
    );
    let task = tokio::spawn({
        let server = Arc::clone(&server);
        async move { server.start().await }
    });

    // 等待服务就绪后完成 TLS 握手并发一个 HTTP 请求。
    let mut tls = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tls_client(&srv.cert_pem, None, port),
    )
    .await
    .expect("connect timed out")
    .expect("tls handshake failed");
    tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut buf = Vec::new();
    tls.read_to_end(&mut buf).await.unwrap();
    assert!(
        String::from_utf8_lossy(&buf).contains("200 OK"),
        "unexpected response: {}",
        String::from_utf8_lossy(&buf)
    );

    drop(tls);
    server.stop().await.unwrap();
    let _ = task.await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// S1 DoS 回归：慢速/僵尸 TLS 连接（只建 TCP、不发 ClientHello）不得阻塞
/// accept 循环——有效客户端必须在僵尸连接存活期间快速完成握手并得到 200。
/// 修复前握手在 accept() 内同步完成，axum::serve 串行调用 accept()，
/// 一个僵尸连接就会卡住整个 accept 循环。
#[tokio::test]
async fn zombie_handshake_does_not_block_accept_loop() {
    let dir = std::env::temp_dir().join(format!("ecat-http-zombie-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let srv = ecat_tls::generate_server_cert("localhost").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &srv);

    let port = free_port().await;
    let server = Arc::new(
        HttpServer::new(format!("127.0.0.1:{port}"))
            .router(Router::new().route("/health", get(health)))
            .tls(TlsConfig::new(cert_path, key_path)),
    );
    let task = tokio::spawn({
        let server = Arc::clone(&server);
        async move { server.start().await }
    });

    // 僵尸连接：等服务绑定后建立 TCP 连接，不发任何数据并保持打开。
    let zombie = loop {
        match TcpStream::connect(("127.0.0.1", port)).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    };
    // 让 accept 循环先接到僵尸连接（修复前会卡在它的握手上）。
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;

    // 有效客户端必须不被僵尸阻塞：握手 + 请求在 3s 内完成并返回 200。
    let body = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let tls = tls_client(&srv.cert_pem, None, port)
            .await
            .expect("valid client tls handshake failed");
        request_over_tls(tls).await
    })
    .await
    .expect("valid client blocked by zombie handshake");
    assert!(body.contains("200 OK"), "unexpected response: {body:?}");

    drop(zombie);
    server.stop().await.unwrap();
    let _ = task.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn mtls_server_accepts_client_cert_and_rejects_missing() {
    let dir = std::env::temp_dir().join(format!("ecat-http-mtls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let srv = ecat_tls::generate_server_cert("localhost").unwrap();
    let client = ecat_tls::generate_client_cert("test-client").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &srv);
    // 信任锚：把客户端自签证书本身作为 CA（rustls 支持自签证书作根）。
    let ca_path = dir.join("client-ca.pem");
    std::fs::write(&ca_path, &client.cert_pem).unwrap();

    let port = free_port().await;
    let server = Arc::new(
        HttpServer::new(format!("127.0.0.1:{port}"))
            .router(Router::new().route("/health", get(health)))
            .tls(TlsConfig::new(cert_path, key_path).with_client_auth(ca_path)),
    );
    let task = tokio::spawn({
        let server = Arc::clone(&server);
        async move { server.start().await }
    });

    // 带客户端证书：握手成功并发起 HTTP 请求得到 200。
    let ok = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tls_client(&srv.cert_pem, Some(&client), port),
    )
    .await
    .expect("connect timed out");
    assert!(ok.is_ok(), "client-cert handshake should succeed: {ok:?}");
    drop(ok);

    // 不带客户端证书：TLS 1.3 下客户端握手先完成，拒绝在后续 I/O 显现，
    // 因此断言请求无法得到 200。
    let missing = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tls_client(&srv.cert_pem, None, port),
    )
    .await
    .expect("connect timed out")
    .expect("tls handshake failed");
    let body = request_over_tls(missing).await;
    assert!(
        !body.contains("200 OK"),
        "handshake without client cert must fail: {body:?}"
    );

    // 用错误客户端证书：同样无法得到 200。
    let wrong = ecat_tls::generate_client_cert("wrong-client").unwrap();
    let bad = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tls_client(&srv.cert_pem, Some(&wrong), port),
    )
    .await
    .expect("connect timed out")
    .expect("tls handshake failed");
    let body = request_over_tls(bad).await;
    assert!(
        !body.contains("200 OK"),
        "handshake with untrusted client cert must fail: {body:?}"
    );

    server.stop().await.unwrap();
    let _ = task.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "metrics")]
#[tokio::test]
async fn user_metrics_route_wins_without_panic() {
    use tower::ServiceExt;
    async fn user_metrics() -> impl IntoResponse {
        "user-metrics"
    }
    let router = Router::new().route("/metrics", get(user_metrics));
    let srv = HttpServer::new("127.0.0.1:0").router(router);
    let resp = srv
        .merged_router()
        .oneshot(
            axum::http::Request::builder()
                .uri("/metrics")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), axum::http::StatusCode::OK);
    let body = axum::body::to_bytes(resp.into_body(), 1024).await.unwrap();
    assert_eq!(String::from_utf8(body.to_vec()).unwrap(), "user-metrics");
}

/// 回归：serve 必须带 ConnectInfo，否则 RateLimitLayer 取不到对端地址，
/// 所有请求会退化为同一个共享限流桶。
#[tokio::test]
async fn serve_attaches_connect_info() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    async fn peer(
        axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<std::net::SocketAddr>,
    ) -> String {
        addr.ip().to_string()
    }
    let port = free_port().await;
    let server = Arc::new(
        HttpServer::new(format!("127.0.0.1:{port}"))
            .router(Router::new().route("/peer", get(peer))),
    );
    let task = tokio::spawn({
        let server = Arc::clone(&server);
        async move { server.start().await }
    });
    let mut stream = loop {
        match TcpStream::connect(("127.0.0.1", port)).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
        }
    };
    stream
        .write_all(b"GET /peer HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut resp = String::new();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        stream.read_to_string(&mut resp),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        resp.contains("200 OK") && resp.contains("127.0.0.1"),
        "ConnectInfo missing from request extensions: {resp}"
    );
    server.stop().await.unwrap();
    let _ = task.await;
}
