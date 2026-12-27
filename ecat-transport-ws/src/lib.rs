// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::response::IntoResponse;
use axum::routing::get;
use ecat_transport::{Server as TransportServer, TlsConfig, normalize_addr};
use std::sync::Arc;
use tokio::net::TcpListener;

#[cfg(test)]
mod tests;
mod tls_listener;

use tls_listener::{TlsListener, build_server_config};

pub type WsHandler = Arc<
    dyn Fn(WebSocket) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

type WsAuthorizer = Arc<dyn Fn(&axum::http::HeaderMap) -> bool + Send + Sync>;
type ConnSet = Arc<tokio::sync::Mutex<Option<tokio::task::JoinSet<()>>>>;

/// 默认单条 WebSocket 消息上限（tungstenite 底层默认 64 MiB 过大）。
const DEFAULT_MAX_MESSAGE_SIZE: usize = 1024 * 1024;

/// 优雅停机：已升级的 WebSocket 连接由 JoinSet 跟踪；stop() 发关闭
/// 信号后等待连接任务结束，超时强制 abort（N7 升级为正式功能）。
const CONNECTION_DRAIN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

pub struct WsServer {
    addr: String,
    path: String,
    handler: Option<WsHandler>,
    authorize: Option<WsAuthorizer>,
    max_message_size: usize,
    tls_config: Option<TlsConfig>,
    shutdown_tx: std::sync::Mutex<Option<tokio::sync::watch::Sender<()>>>,
    serve_task: std::sync::Mutex<Option<tokio::task::JoinHandle<std::io::Result<()>>>>,
    close_tx: std::sync::Mutex<Option<tokio::sync::watch::Sender<()>>>,
    conns: std::sync::Mutex<Option<ConnSet>>,
}

impl WsServer {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            // 空 host（如 ":3000"）会解析到 IPv6 通配 [::]，在无 IPv6 环境
            // 绑定失败；规范化为 IPv4 通配 "0.0.0.0"
            addr: normalize_addr(addr.into()),
            path: "/ws".into(),
            handler: None,
            authorize: None,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            tls_config: None,
            shutdown_tx: std::sync::Mutex::new(None),
            serve_task: std::sync::Mutex::new(None),
            close_tx: std::sync::Mutex::new(None),
            conns: std::sync::Mutex::new(None),
        }
    }

    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    pub fn handler(mut self, handler: WsHandler) -> Self {
        self.handler = Some(handler);
        self
    }

    /// 升级前鉴权：检查握手请求头，返回 false 时以 401 拒绝（默认放行）。
    pub fn authorize(
        mut self,
        authorize: impl Fn(&axum::http::HeaderMap) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.authorize = Some(Arc::new(authorize));
        self
    }

    pub fn tls(mut self, config: TlsConfig) -> Self {
        self.tls_config = Some(config);
        self
    }

    /// 单条消息大小上限（字节），默认 1 MiB。超限消息被拒绝并断开连接。
    pub fn max_message_size(mut self, max: usize) -> Self {
        self.max_message_size = max;
        self
    }
}

#[async_trait]
impl TransportServer for WsServer {
    async fn start(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let handler = self.handler.clone().ok_or("ws handler not set")?;
        let path = self.path.clone();
        let authorize = self.authorize.clone();
        let max_message_size = self.max_message_size;
        let tls_config = match &self.tls_config {
            Some(tls) => Some(build_server_config(tls)?),
            None => None,
        };

        // 已升级连接统一进 JoinSet：stop() 能等待全部连接结束。
        // 关闭信号经 watch 广播给每个连接任务。
        let conns: ConnSet = Arc::new(tokio::sync::Mutex::new(Some(tokio::task::JoinSet::new())));
        let (close_tx, close_rx) = tokio::sync::watch::channel(());
        *self.close_tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(close_tx);
        *self.conns.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&conns));

        let app = axum::Router::new().route(
            &path,
            get(
                move |headers: axum::http::HeaderMap, ws: WebSocketUpgrade| {
                    let conns = Arc::clone(&conns);
                    let close_rx = close_rx.clone();
                    let handler = Arc::clone(&handler);
                    let authorize = authorize.clone();
                    async move {
                        if let Some(authorize) = authorize {
                            if !authorize(&headers) {
                                return (axum::http::StatusCode::UNAUTHORIZED, "unauthorized")
                                    .into_response();
                            }
                        }
                        ws.max_message_size(max_message_size)
                            .on_upgrade(move |socket| async move {
                                let mut guard = conns.lock().await;
                                if let Some(set) = guard.as_mut() {
                                    set.spawn(ws_loop(socket, handler, close_rx));
                                }
                            })
                            .into_response()
                    }
                },
            ),
        );

        let listener = TcpListener::bind(&self.addr).await?;
        let (tx, mut rx) = tokio::sync::watch::channel(());
        *self.shutdown_tx.lock().unwrap_or_else(|e| e.into_inner()) = Some(tx);
        let shutdown_signal = async move {
            let _ = rx.changed().await;
        };
        let handle = tokio::spawn(async move {
            if let Some(server_config) = tls_config {
                let tls_listener = TlsListener::new(
                    listener,
                    tokio_rustls::TlsAcceptor::from(Arc::new(server_config)),
                );
                axum::serve(tls_listener, app)
                    .with_graceful_shutdown(shutdown_signal)
                    .await
            } else {
                axum::serve(listener, app)
                    .with_graceful_shutdown(shutdown_signal)
                    .await
            }
        });
        *self.serve_task.lock().unwrap_or_else(|e| e.into_inner()) = Some(handle);
        Ok(())
    }

    async fn stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // 1) 广播关闭信号：每个连接任务收到后结束（handler 被 select 放弃，
        //    连接随之关闭）。
        if let Some(tx) = self
            .close_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tx.send(());
        }
        // 2) 停止 serve 循环。
        if let Some(tx) = self
            .shutdown_tx
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            let _ = tx.send(());
        }
        let handle = self
            .serve_task
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        if let Some(handle) = handle {
            handle
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)??;
        }
        // 3) 等待已升级连接全部结束；超时强制 abort（防挂死）。
        //    先短暂加锁把 JoinSet 取出并释放锁，避免持锁 await 阻塞迟到的升级。
        let conns = self.conns.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(conns) = conns {
            let set = conns.lock().await.take();
            if let Some(mut set) = set {
                let deadline = tokio::time::Instant::now() + CONNECTION_DRAIN_TIMEOUT;
                loop {
                    match tokio::time::timeout_at(deadline, set.join_next()).await {
                        Ok(Some(_)) => continue,
                        Ok(None) => break,
                        Err(_) => {
                            tracing::warn!(
                                timeout_secs = CONNECTION_DRAIN_TIMEOUT.as_secs(),
                                "ws graceful shutdown timed out; aborting connections"
                            );
                            set.abort_all();
                            break;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// 连接任务：运行用户 handler（独占 socket 的既有 API），同时监听
/// 优雅停机信号。信号到达时记录日志并放弃 handler 结束任务；socket 归
/// handler 独占，框架无法代发 Close 帧，连接随 socket drop 关闭。
async fn ws_loop(
    socket: WebSocket,
    handler: WsHandler,
    mut close_rx: tokio::sync::watch::Receiver<()>,
) {
    let fut = handler(socket);
    tokio::pin!(fut);
    tokio::select! {
        _ = &mut fut => {}
        _ = close_rx.changed() => {
            tracing::info!("websocket connection closed on server shutdown");
        }
    }
}

pub fn echo_handler() -> WsHandler {
    Arc::new(|mut ws: WebSocket| {
        Box::pin(async move {
            while let Some(Ok(msg)) = ws.recv().await {
                if let Message::Text(text) = msg {
                    let _ = ws.send(Message::Text(text)).await;
                }
            }
        })
    })
}
