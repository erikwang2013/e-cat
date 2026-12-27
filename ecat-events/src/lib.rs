// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use bytes::Bytes;
use ecat_mq::{MessageQueue, MessageStream};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, RwLock};
use tokio::task::JoinHandle;

type Handler = Arc<
    dyn Fn(Bytes) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync,
>;

const RECONNECT_INITIAL: Duration = Duration::from_millis(50);
const RECONNECT_MAX: Duration = Duration::from_secs(10);

pub struct EventBus {
    mq: Option<Arc<dyn MessageQueue>>,
    local_handlers: Arc<RwLock<HashMap<String, Vec<Handler>>>>,
    /// 每个事件类型最多一个 consumer supervisor 任务，负责消费与断线重连。
    /// 初始化、失败回滚与重启都在同一把锁下协调，避免并发订阅产生
    /// "占位已回滚但其他订阅者以为已订阅" 的静默丢事件窗口。
    consumers: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl EventBus {
    pub fn local() -> Self {
        Self {
            mq: None,
            local_handlers: Arc::new(RwLock::new(HashMap::new())),
            consumers: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn remote(mq: Arc<dyn MessageQueue>) -> Self {
        Self {
            mq: Some(mq),
            local_handlers: Arc::new(RwLock::new(HashMap::new())),
            consumers: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// 注册 handler；远程模式下确保该事件类型的 consumer 已启动。
    /// 首次启动失败时返回错误，且不保留该 handler（不会留下无消费者的僵尸订阅）。
    pub async fn subscribe<E, F, Fut>(&self, handler: F) -> Result<(), EventBusError>
    where
        E: DeserializeOwned + Send + 'static,
        F: Fn(E) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let event_name = std::any::type_name::<E>().to_string();
        let handler: Handler = Arc::new(move |data: Bytes| {
            let event: E = match serde_json::from_slice(&data) {
                Ok(e) => e,
                Err(err) => {
                    tracing::error!(%err, "failed to deserialize event");
                    return Box::pin(async {});
                }
            };
            let fut = handler(event);
            Box::pin(fut)
        });

        let Some(mq) = &self.mq else {
            self.local_handlers
                .write()
                .await
                .entry(event_name)
                .or_default()
                .push(handler);
            return Ok(());
        };

        // 锁内完成「检查/启动 consumer → 注册 handler」：并发的同类型 subscribe
        // 被串行化，启动失败时后来者可以重试，且失败者的 handler 从未注册。
        let mut consumers = self.consumers.lock().await;
        let finished = consumers.get(&event_name).is_some_and(|h| h.is_finished());
        let needs_start = if finished {
            tracing::warn!(event = %event_name, "event consumer exited; restarting on subscribe");
            consumers.remove(&event_name);
            true
        } else {
            !consumers.contains_key(&event_name)
        };
        let stream = if needs_start {
            match mq.subscribe(&event_name).await {
                Ok(stream) => Some(stream),
                Err(e) => {
                    tracing::error!(%e, event = %event_name, "mq subscribe failed");
                    return Err(EventBusError(format!("mq subscribe failed: {e}")));
                }
            }
        } else {
            None
        };
        self.local_handlers
            .write()
            .await
            .entry(event_name.clone())
            .or_default()
            .push(handler);
        if let Some(stream) = stream {
            let handle = tokio::spawn(supervise_consumer(
                Arc::clone(mq),
                event_name.clone(),
                stream,
                Arc::clone(&self.local_handlers),
            ));
            consumers.insert(event_name, handle);
        }
        Ok(())
    }

    pub async fn publish<E: Serialize + Send + Sync>(
        &self,
        event: &E,
    ) -> Result<(), EventBusError> {
        let event_name = std::any::type_name::<E>().to_string();
        let payload = Bytes::from(
            serde_json::to_vec(event).map_err(|e| EventBusError(format!("serialize: {e}")))?,
        );

        if let Some(ref mq) = self.mq {
            // 远程模式：只发布到 mq，本地 handler 由消费任务回环分发，
            // 避免本地直接分发 + 回环消费导致的重复投递。
            mq.publish(&event_name, &payload)
                .await
                .map_err(|e| EventBusError(format!("mq publish: {e}")))?;
            return Ok(());
        }

        dispatch(&self.local_handlers, &event_name, payload).await;
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
#[error("event bus error: {0}")]
pub struct EventBusError(String);

/// 消费一个流，按到达顺序串行分发（单事件类型内保序），直到流结束或 panic。
async fn consume_stream(
    mut stream: Box<dyn MessageStream>,
    handlers: Arc<RwLock<HashMap<String, Vec<Handler>>>>,
    topic: String,
) {
    loop {
        match std::future::poll_fn(|cx| stream.poll_recv(cx)).await {
            Some(Ok(payload)) => dispatch(&handlers, &topic, payload).await,
            Some(Err(e)) => tracing::warn!(%e, topic = %topic, "mq receive failed"),
            None => break,
        }
    }
}

/// 逐条 await handler（不持有锁），保证同一 topic 内顺序且内存有界。
async fn dispatch(
    handlers: &Arc<RwLock<HashMap<String, Vec<Handler>>>>,
    topic: &str,
    payload: Bytes,
) {
    let list = handlers.read().await.get(topic).cloned();
    let Some(list) = list else {
        return;
    };
    match list.as_slice() {
        [handler] => handler(payload).await,
        _ => {
            for handler in &list {
                handler(payload.clone()).await;
            }
        }
    }
}

/// 监督一个事件类型的 consumer：流结束、接收错误或 panic 后按退避独立重连，
/// 不依赖新的 subscribe 调用。重连期间 handler 仍保留，事件不会永久丢失。
async fn supervise_consumer(
    mq: Arc<dyn MessageQueue>,
    topic: String,
    stream: Box<dyn MessageStream>,
    handlers: Arc<RwLock<HashMap<String, Vec<Handler>>>>,
) {
    let mut backoff = RECONNECT_INITIAL;
    let mut stream = Some(stream);
    loop {
        let current = stream.take().expect("consumer stream present");
        let consume = tokio::spawn(consume_stream(
            current,
            Arc::clone(&handlers),
            topic.clone(),
        ));
        match consume.await {
            Ok(()) => tracing::warn!(topic = %topic, "mq consumer stream ended; reconnecting"),
            Err(e) => tracing::warn!(topic = %topic, %e, "mq consumer task panicked; reconnecting"),
        }
        loop {
            tokio::time::sleep(backoff).await;
            let mq = Arc::clone(&mq);
            let subscribe_topic = topic.clone();
            let attempt = tokio::spawn(async move { mq.subscribe(&subscribe_topic).await }).await;
            match attempt {
                Ok(Ok(next)) => {
                    backoff = RECONNECT_INITIAL;
                    stream = Some(next);
                    break;
                }
                Ok(Err(e)) => {
                    tracing::warn!(topic = %topic, %e, "mq resubscribe failed; retrying");
                    backoff = (backoff * 2).min(RECONNECT_MAX);
                }
                Err(e) => {
                    tracing::warn!(topic = %topic, %e, "mq subscribe task panicked; retrying");
                    backoff = (backoff * 2).min(RECONNECT_MAX);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
