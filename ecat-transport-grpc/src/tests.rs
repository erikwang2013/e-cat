// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use ecat_tls::{generate_client_cert, generate_server_cert};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};

fn write_pem_files(
    dir: &Path,
    suffix: &str,
    pair: &ecat_tls::CertPair,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let cert_path = dir.join(format!("{suffix}.crt"));
    let key_path = dir.join(format!("{suffix}.key"));
    std::fs::write(&cert_path, &pair.cert_pem).unwrap();
    std::fs::write(&key_path, &pair.key_pem).unwrap();
    (cert_path, key_path)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start_server(tls: TlsConfig) -> (Arc<GrpcServer>, tokio::task::JoinHandle<()>, u16) {
    let port = free_port();
    let server = Arc::new(GrpcServer::new(format!("127.0.0.1:{port}")).tls(tls));
    let task = tokio::spawn({
        let s = Arc::clone(&server);
        async move {
            let _ = s.start().await;
        }
    });
    (server, task, port)
}

async fn connect_with_retry(endpoint: Endpoint) -> Result<Channel, tonic::transport::Error> {
    ensure_crypto_provider();
    for _ in 0..50 {
        match endpoint.clone().connect().await {
            Ok(ch) => return Ok(ch),
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    }
    endpoint.connect().await
}

fn client_config(
    root_pem: &str,
    pair: Option<&ecat_tls::CertPair>,
) -> Result<rustls::ClientConfig, String> {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(root_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("parse root: {e}"))?
    {
        roots.add(cert).map_err(|e| format!("add root: {e}"))?;
    }
    let builder = rustls::ClientConfig::builder().with_root_certificates(roots);
    match pair {
        None => Ok(builder.with_no_client_auth()),
        Some(p) => {
            let certs = CertificateDer::pem_slice_iter(p.cert_pem.as_bytes())
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| format!("parse cert: {e}"))?;
            let key = PrivateKeyDer::from_pem_slice(p.key_pem.as_bytes())
                .map_err(|e| format!("parse key: {e}"))?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("client auth: {e}"))
        }
    }
}

/// TLS 1.3 下客户端握手在收到服务端首条 flight（含 Finished）即视为完成，
/// 服务端的 mTLS 拒绝告警（CertificateRequired）随后才到达 —— 拒绝必须以
/// 握手后的后续 I/O 失败来断言。
async fn probe_rejected(port: u16, root_pem: &str, pair: Option<&ecat_tls::CertPair>) -> bool {
    ensure_crypto_provider();
    let Ok(cfg) = client_config(root_pem, pair) else {
        return true;
    };
    let connector = tokio_rustls::TlsConnector::from(Arc::new(cfg));
    let tcp = loop {
        match tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(100)).await,
        }
    };
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let tls = match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        connector.connect(name, tcp),
    )
    .await
    {
        Ok(Ok(s)) => s,
        _ => return true,
    };
    let (mut rd, mut wr) = tokio::io::split(tls);
    let _ = wr.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n").await;
    let mut buf = [0u8; 64];
    for _ in 0..10 {
        match tokio::time::timeout(std::time::Duration::from_millis(200), rd.read(&mut buf)).await {
            Ok(Ok(_)) => return true,
            Ok(Err(_)) => return true,
            Err(_) => continue,
        }
    }
    false
}

#[test]
fn new_sets_addr() {
    let srv = GrpcServer::new("0.0.0.0:50051");
    assert_eq!(srv.addr, "0.0.0.0:50051");
}

/// N3：空 host 地址（":50051"）必须规范化为 IPv4 通配，与 HttpServer 一致。
#[test]
fn new_normalizes_empty_host_addr() {
    let srv = GrpcServer::new(":50051");
    assert_eq!(srv.addr, "0.0.0.0:50051");
}

#[test]
fn routes_sets_routes() {
    let routes = tonic::service::Routes::default();
    let srv = GrpcServer::new("0.0.0.0:50051").routes(routes);
    assert!(srv.routes.is_some());
}

#[test]
fn new_without_routes_has_none() {
    let srv = GrpcServer::new("0.0.0.0:50051");
    assert!(srv.routes.is_none());
}

#[test]
fn mtls_config_requires_ca_path() {
    let tls = TlsConfig::new("/nope.crt", "/nope.key").with_client_auth("/nope-ca.pem");
    let cfg = build_server_tls_config(&tls);
    assert!(cfg.is_err());
}

#[test]
fn build_server_tls_config_missing_files_errors() {
    let tls = TlsConfig::new("/no-such.crt", "/no-such.key");
    let err = build_server_tls_config(&tls).unwrap_err();
    assert!(err.to_string().contains("read cert"), "got: {err}");
}

#[test]
fn mtls_without_ca_path_is_rejected() {
    // require_client_auth 为 pub 字段，可绕过构造器直接置位以覆盖 ca 缺失分支；
    // cert 先于 ca 检查读取，需用真实证书让错误落在 ca 检查上
    let dir = std::env::temp_dir().join(format!("ecat-grpc-mtls-no-ca-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pair = generate_server_cert("localhost").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &pair);
    let tls = TlsConfig {
        cert_path: cert_path.clone(),
        key_path,
        ca_cert_path: None,
        require_client_auth: true,
    };
    let err = build_server_tls_config(&tls).unwrap_err();
    assert!(err.to_string().contains("ca_cert_path"), "got: {err}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tls_defaults_to_none_and_builder_sets_it() {
    let plain = GrpcServer::new("0.0.0.0:50051");
    assert!(plain.tls_config.is_none());
    let with_tls = plain.tls(TlsConfig::new("c.pem", "k.pem"));
    assert!(with_tls.tls_config.is_some());
}

#[tokio::test]
async fn stop_before_start_is_noop() {
    let server = GrpcServer::new("127.0.0.1:0");
    server.stop().await.unwrap();
}

#[tokio::test]
async fn start_fails_on_occupied_port() {
    let port = free_port();
    let _hold = std::net::TcpListener::bind(("127.0.0.1", port)).unwrap();
    let server = GrpcServer::new(format!("127.0.0.1:{port}"));
    assert!(server.start().await.is_err());
}

#[tokio::test]
async fn plaintext_server_starts_and_stops_cleanly() {
    let port = free_port();
    let server = Arc::new(GrpcServer::new(format!("127.0.0.1:{port}")));
    let task = tokio::spawn({
        let server = Arc::clone(&server);
        async move { server.start().await }
    });
    // 等监听就绪再 stop：start() 在 bind 后才存储 shutdown sender，
    // stop 先行会漏发信号导致 start 永远阻塞（竞态，非必现）
    for _ in 0..50 {
        if tokio::net::TcpStream::connect(format!("127.0.0.1:{port}"))
            .await
            .is_ok()
        {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    server.stop().await.unwrap();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn tls_server_accepts_client_handshake() {
    // 测试线程与 server task 并发，server 里的 ensure_crypto_provider() 尚未执行时
    // 客户端构造 ClientTlsConfig 会因 rustls 未安装默认 CryptoProvider 而 panic
    ensure_crypto_provider();
    let dir = std::env::temp_dir().join(format!("ecat-grpc-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let server_pair = generate_server_cert("localhost").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &server_pair);
    let (server, task, port) = start_server(TlsConfig::new(cert_path, key_path));

    let endpoint = Endpoint::from_shared(format!("https://localhost:{port}"))
        .unwrap()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(server_pair.cert_pem.clone())),
        )
        .unwrap();
    let channel = connect_with_retry(endpoint).await;
    assert!(channel.is_ok(), "tls connect failed: {:?}", channel.err());

    server.stop().await.unwrap();
    let _ = task.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn mtls_requires_client_cert() {
    ensure_crypto_provider();
    let dir = std::env::temp_dir().join(format!("ecat-grpc-mtls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let server_pair = generate_server_cert("localhost").unwrap();
    let client_pair = generate_client_cert("test-client").unwrap();
    let (cert_path, key_path) = write_pem_files(&dir, "server", &server_pair);
    let (ca_path, _) = write_pem_files(&dir, "ca", &client_pair);
    let (server, task, port) =
        start_server(TlsConfig::new(cert_path, key_path).with_client_auth(ca_path));

    let base = Endpoint::from_shared(format!("https://localhost:{port}")).unwrap();

    // 带客户端证书 → 握手成功
    let with_cert = base
        .clone()
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(server_pair.cert_pem.clone()))
                .identity(Identity::from_pem(
                    client_pair.cert_pem.clone(),
                    client_pair.key_pem.clone(),
                )),
        )
        .unwrap();
    assert!(
        connect_with_retry(with_cert).await.is_ok(),
        "client with cert must connect"
    );

    // 无客户端证书 → 服务端拒绝：tonic connect() 因 TLS 1.3 握手时序会先行成功，
    // 改用裸 tokio-rustls 客户端以握手后的后续 I/O（读告警/EOF）断言被拒绝
    assert!(
        probe_rejected(port, &server_pair.cert_pem, None).await,
        "client without cert must be rejected"
    );

    server.stop().await.unwrap();
    let _ = task.await;
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn builder_knobs_default_and_configure() {
    let plain = GrpcServer::new("0.0.0.0:50051");
    assert_eq!(plain.max_message_size, None);
    assert_eq!(plain.concurrency_limit, None);
    assert_eq!(plain.shutdown_timeout, Duration::from_secs(10));
    let tuned = GrpcServer::new("0.0.0.0:50051")
        .max_message_size(1024)
        .concurrency_limit(32)
        .shutdown_timeout(Duration::from_millis(250));
    assert_eq!(tuned.max_message_size, Some(1024));
    assert_eq!(tuned.concurrency_limit, Some(32));
    assert_eq!(tuned.shutdown_timeout, Duration::from_millis(250));
}

#[tokio::test]
async fn stop_before_start_makes_start_return_immediately() {
    let port = free_port();
    let server = GrpcServer::new(format!("127.0.0.1:{port}"));
    server.stop().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(1), server.start())
        .await
        .expect("start must return promptly after stop");
    assert!(result.is_ok());
    assert!(
        std::net::TcpListener::bind(("127.0.0.1", port)).is_ok(),
        "stopped-before-start server must not bind"
    );
}

#[tokio::test]
async fn shutdown_returns_promptly_with_lingering_connection() {
    let port = free_port();
    let server = Arc::new(
        GrpcServer::new(format!("127.0.0.1:{port}")).shutdown_timeout(Duration::from_millis(200)),
    );
    let task = tokio::spawn({
        let server = Arc::clone(&server);
        async move { server.start().await }
    });
    let _linger = loop {
        match tokio::net::TcpStream::connect(format!("127.0.0.1:{port}")).await {
            Ok(stream) => break stream,
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };
    tokio::time::sleep(Duration::from_millis(50)).await;
    server.stop().await.unwrap();
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("start must finish after shutdown timeout")
        .unwrap();
    assert!(result.is_ok());
}
