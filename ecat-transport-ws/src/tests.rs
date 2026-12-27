// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// 手写 WebSocket 升级握手（避免引入 dev-dependency），返回已升级的流。
async fn ws_upgrade(port: u16) -> tokio::net::TcpStream {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    stream
        .write_all(
            b"GET /ws HTTP/1.1\r\n\
              Host: localhost\r\n\
              Upgrade: websocket\r\n\
              Connection: Upgrade\r\n\
              Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
              Sec-WebSocket-Version: 13\r\n\r\n",
        )
        .await
        .unwrap();
    let mut buf = [0u8; 4096];
    let n = tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut buf))
        .await
        .expect("upgrade response timed out")
        .unwrap();
    let resp = String::from_utf8_lossy(&buf[..n]);
    assert!(
        resp.starts_with("HTTP/1.1 101"),
        "expected 101 Switching Protocols, got: {resp}"
    );
    stream
}

/// N7 回归：stop() 广播关闭信号后等待已升级连接任务结束——
/// 连接被关闭（对端读 EOF）、stop() 在超时内及时返回。
#[tokio::test]
async fn stop_closes_upgraded_connections_promptly() {
    let port = free_port();
    let srv = WsServer::new(format!("127.0.0.1:{port}")).handler(echo_handler());
    srv.start().await.unwrap();

    let mut stream = ws_upgrade(port).await;
    // 升级完成后连接保持存活：读挂起而非 EOF（handler 仍在运行）。
    let mut buf = [0u8; 1];
    let r =
        tokio::time::timeout(std::time::Duration::from_millis(200), stream.read(&mut buf)).await;
    assert!(
        r.is_err(),
        "connection must stay open before stop, got {r:?}"
    );

    // stop() 必须及时返回（远小于 5s 的 drain 超时上限）。
    tokio::time::timeout(std::time::Duration::from_secs(3), srv.stop())
        .await
        .expect("stop() must not hang")
        .unwrap();

    // 关闭信号到达后 handler 被放弃，连接随之关闭：对端读 EOF。
    let r = tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut buf)).await;
    assert!(
        matches!(r, Ok(Ok(0)) | Ok(Err(_))),
        "connection must be closed after stop, got {r:?}"
    );
}

#[test]
fn ws_server_constructs() {
    let srv = WsServer::new("0.0.0.0:3000")
        .path("/chat")
        .handler(echo_handler());
    assert_eq!(srv.path, "/chat");
}

#[test]
fn builder_defaults_are_safe_and_overridable() {
    let srv = WsServer::new("0.0.0.0:3000");
    assert_eq!(srv.max_message_size, 1024 * 1024);
    assert!(srv.authorize.is_none());
    assert!(srv.tls_config.is_none());
    let srv = WsServer::new("0.0.0.0:3000")
        .max_message_size(1024)
        .authorize(|headers| headers.contains_key("x-token"));
    assert_eq!(srv.max_message_size, 1024);
    assert!(srv.authorize.is_some());
}

/// N3：空 host 地址（":3000"）必须规范化为 IPv4 通配，与 HttpServer 一致。
#[test]
fn new_normalizes_empty_host_addr() {
    let srv = WsServer::new(":3000");
    assert_eq!(srv.addr, "0.0.0.0:3000");
}

#[tokio::test]
async fn start_without_handler_fails() {
    let port = free_port();
    let srv = WsServer::new(format!("127.0.0.1:{port}"));
    assert!(srv.start().await.is_err());
}

#[tokio::test]
async fn start_fails_on_occupied_port() {
    let hold = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = hold.local_addr().unwrap().port();
    let srv = WsServer::new(format!("127.0.0.1:{port}")).handler(echo_handler());
    assert!(srv.start().await.is_err());
}

#[tokio::test]
async fn stop_before_start_is_noop() {
    let srv = WsServer::new("127.0.0.1:0");
    srv.stop().await.unwrap();
}

/// 端到端 echo：手写掩码文本帧（客户端→服务端必须带掩码），
/// 服务端回帧不带掩码（RFC 6455 服务端不发掩码）。
#[tokio::test]
async fn echo_roundtrip_text_message() {
    let port = free_port();
    let srv = WsServer::new(format!("127.0.0.1:{port}")).handler(echo_handler());
    srv.start().await.unwrap();
    let mut stream = ws_upgrade(port).await;

    let payload = b"hey";
    let mask = [0x11u8, 0x22, 0x33, 0x44];
    let mut frame = Vec::new();
    frame.push(0x81); // FIN + text
    frame.push(0x80 | payload.len() as u8); // masked, len=3
    frame.extend_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i % 4]);
    }
    stream.write_all(&frame).await.unwrap();

    let mut buf = [0u8; 5];
    let n = tokio::time::timeout(std::time::Duration::from_secs(2), stream.read(&mut buf))
        .await
        .expect("echo frame timed out")
        .unwrap();
    assert_eq!(
        &buf[..n],
        &[0x81, 0x03, b'h', b'e', b'y'],
        "echo frame mismatch: {buf:?}"
    );
    drop(stream);
    srv.stop().await.unwrap();
}

/// 发送升级请求（可附加头），返回 HTTP 响应头文本。
async fn ws_handshake_response(port: u16, extra_headers: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let req = format!(
        "GET /ws HTTP/1.1\r\n\
         Host: localhost\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
         Sec-WebSocket-Version: 13\r\n\
         {extra_headers}\r\n"
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let mut chunk = [0u8; 512];
        let n = tokio::time::timeout_at(deadline, stream.read(&mut chunk))
            .await
            .expect("handshake response timed out")
            .unwrap();
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

#[tokio::test]
async fn authorize_rejects_with_401_and_allows_matching_request() {
    let port = free_port();
    let srv = WsServer::new(format!("127.0.0.1:{port}"))
        .handler(echo_handler())
        .authorize(|headers| headers.get("x-token").and_then(|v| v.to_str().ok()) == Some("ok"));
    srv.start().await.unwrap();

    let denied = ws_handshake_response(port, "").await;
    assert!(
        denied.starts_with("HTTP/1.1 401"),
        "expected 401 without token, got: {denied}"
    );

    let allowed = ws_handshake_response(port, "X-Token: ok\r\n").await;
    assert!(
        allowed.starts_with("HTTP/1.1 101"),
        "expected 101 with valid token, got: {allowed}"
    );
    srv.stop().await.unwrap();
}

/// 鉴权拒绝必须发生在升级之前：未授权客户端收不到 101，也不会有连接任务。
#[tokio::test]
async fn tls_websocket_upgrade_and_echo_roundtrip() {
    use rustls::pki_types::ServerName;
    use rustls::pki_types::pem::PemObject;
    let dir = std::env::temp_dir().join(format!("ecat-ws-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let pair = ecat_tls::generate_server_cert("localhost").unwrap();
    let cert_path = dir.join("server-cert.pem");
    let key_path = dir.join("server-key.pem");
    std::fs::write(&cert_path, &pair.cert_pem).unwrap();
    std::fs::write(&key_path, &pair.key_pem).unwrap();

    let port = free_port();
    let srv = WsServer::new(format!("127.0.0.1:{port}"))
        .handler(echo_handler())
        .tls(TlsConfig::new(cert_path, key_path));
    srv.start().await.unwrap();

    crate::tls_listener::ensure_crypto_provider();
    let mut roots = rustls::RootCertStore::empty();
    for cert in rustls::pki_types::CertificateDer::pem_slice_iter(pair.cert_pem.as_bytes()) {
        roots.add(cert.unwrap()).unwrap();
    }
    let cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(cfg));
    let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
        .await
        .unwrap();
    let mut tls = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .expect("tls handshake failed");

    tls.write_all(
        b"GET /ws HTTP/1.1\r\n\
          Host: localhost\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Version: 13\r\n\r\n",
    )
    .await
    .unwrap();
    let mut buf = [0u8; 4096];
    let n = tokio::time::timeout(std::time::Duration::from_secs(2), tls.read(&mut buf))
        .await
        .expect("upgrade response timed out")
        .unwrap();
    let resp = String::from_utf8_lossy(&buf[..n]);
    assert!(
        resp.starts_with("HTTP/1.1 101"),
        "expected 101 over TLS, got: {resp}"
    );

    let payload = b"tls";
    let mask = [0x01u8, 0x02, 0x03, 0x04];
    let mut frame = vec![0x81, 0x80 | payload.len() as u8];
    frame.extend_from_slice(&mask);
    for (i, b) in payload.iter().enumerate() {
        frame.push(b ^ mask[i % 4]);
    }
    tls.write_all(&frame).await.unwrap();
    let mut echo = [0u8; 7];
    let n = tokio::time::timeout(std::time::Duration::from_secs(2), tls.read(&mut echo))
        .await
        .expect("echo timed out")
        .unwrap();
    assert_eq!(&echo[..n], &[0x81, 0x03, b't', b'l', b's']);

    drop(tls);
    srv.stop().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tls_missing_cert_file_fails_start() {
    let srv = WsServer::new("127.0.0.1:0")
        .handler(echo_handler())
        .tls(TlsConfig::new(
            "/nonexistent/cert.pem",
            "/nonexistent/key.pem",
        ));
    assert!(srv.start().await.is_err());
}

/// 迟到的升级请求不能在 stop() 持有连接表锁期间被阻塞：stop() 先取出
/// JoinSet 再等待连接结束，后续升级要么被拒、要么立即随关闭信号退出。
#[tokio::test]
async fn stop_is_prompt_while_upgraded_connection_exists() {
    let port = free_port();
    let srv = WsServer::new(format!("127.0.0.1:{port}")).handler(echo_handler());
    srv.start().await.unwrap();
    let _stream = ws_upgrade(port).await;
    tokio::time::timeout(std::time::Duration::from_secs(3), srv.stop())
        .await
        .expect("stop() blocked")
        .unwrap();
    // 再次 stop 幂等。
    srv.stop().await.unwrap();
}
