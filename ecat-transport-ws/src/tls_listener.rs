// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// 安装默认 rustls CryptoProvider（ring），避免与 aws-lc-rs 并存时无法自动选择。
pub(crate) fn ensure_crypto_provider() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        let _ = rustls::crypto::CryptoProvider::install_default(
            rustls::crypto::ring::default_provider(),
        );
    });
}

/// 从 TlsConfig 构建 rustls 服务端配置（与 ecat-transport-http 同款）。
pub(crate) fn build_server_config(
    tls: &ecat_transport::TlsConfig,
) -> Result<rustls::ServerConfig, Box<dyn std::error::Error + Send + Sync>> {
    ensure_crypto_provider();
    let certs = CertificateDer::pem_slice_iter(&std::fs::read(&tls.cert_path)?)
        .collect::<Result<Vec<_>, _>>()?;
    if certs.is_empty() {
        return Err(format!("no certificates found in {}", tls.cert_path.display()).into());
    }
    let key = PrivateKeyDer::from_pem_slice(&std::fs::read(&tls.key_path)?)?;

    let builder = rustls::ServerConfig::builder();
    let config = if tls.require_client_auth {
        let ca_path = tls
            .ca_cert_path
            .as_ref()
            .ok_or("require_client_auth requires ca_cert_path")?;
        let ca_certs = CertificateDer::pem_slice_iter(&std::fs::read(ca_path)?)
            .collect::<Result<Vec<_>, _>>()?;
        if ca_certs.is_empty() {
            return Err(format!("no CA certificates found in {}", ca_path.display()).into());
        }
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(ca_certs);
        let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
        builder.with_client_cert_verifier(verifier)
    } else {
        builder.with_no_client_auth()
    };
    let mut server_config = config.with_single_cert(certs, key)?;
    server_config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(server_config)
}

type TlsStream = tokio_rustls::server::TlsStream<TcpStream>;

/// axum::serve::Listener：后台 accept 循环在独立任务里完成 TLS 握手
/// （带 10s 超时），accept() 只从通道取已握手连接。
pub(crate) struct TlsListener {
    rx: mpsc::Receiver<(std::io::Result<TlsStream>, SocketAddr)>,
    local_addr: SocketAddr,
    shutdown_tx: watch::Sender<()>,
}

impl TlsListener {
    pub(crate) fn new(listener: TcpListener, acceptor: tokio_rustls::TlsAcceptor) -> Self {
        let local_addr = listener.local_addr().expect("listener has local addr");
        let (tx, rx) = mpsc::channel::<(std::io::Result<TlsStream>, SocketAddr)>(64);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(());
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => break,
                    res = listener.accept() => {
                        let (stream, addr) = match res {
                            Ok(pair) => pair,
                            Err(e) => {
                                tracing::warn!(error = %e, "tcp accept failed");
                                continue;
                            }
                        };
                        let acceptor = acceptor.clone();
                        let tx = tx.clone();
                        tokio::spawn(async move {
                            let result = tokio::time::timeout(
                                HANDSHAKE_TIMEOUT,
                                acceptor.accept(stream),
                            )
                            .await
                            .unwrap_or_else(|_| {
                                Err(std::io::Error::new(
                                    std::io::ErrorKind::TimedOut,
                                    "tls handshake timed out",
                                ))
                            });
                            let _ = tx.send((result, addr)).await;
                        });
                    }
                }
            }
        });
        Self {
            rx,
            local_addr,
            shutdown_tx,
        }
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        let _ = self.shutdown_tx.send(());
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (result, addr) = match self.rx.recv().await {
                Some(pair) => pair,
                None => {
                    tracing::error!("tls accept loop exited unexpectedly; listener is dead");
                    std::future::pending::<(std::io::Result<Self::Io>, Self::Addr)>().await
                }
            };
            match result {
                Ok(tls) => return (tls, addr),
                Err(e) => tracing::warn!(error = %e, "tls handshake failed"),
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        Ok(self.local_addr)
    }
}
