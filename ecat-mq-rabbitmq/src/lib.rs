// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use bytes::Bytes;
use ecat_mq::{MessageQueue, MessageStream, MqError};
use futures_core::Stream;
use lapin::options::{
    BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions, BasicQosOptions,
    ConfirmSelectOptions, QueueDeclareOptions,
};
use lapin::types::FieldTable;
use lapin::{
    Acker, BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, Consumer,
};
use serde::Deserialize;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};

/// 未确认消息窗口上限；避免 slow consumer 把 broker 侧无限堆积拉进内存。
const DEFAULT_PREFETCH: u16 = 32;

#[derive(Clone, Deserialize)]
pub struct RabbitmqConfig {
    /// `amqp://` 或 `amqps://`。amqps 由 lapin 的 native-tls（OpenSSL）支持，
    /// 使用系统信任根；自定义 CA 暂不支持（如需请改用服务端签发系统信任的证书）。
    pub url: String,
    #[serde(default)]
    pub exchange: Option<String>,
    /// 每订阅 QoS prefetch（未 ack 消息上限）。未配置或 `0` = 32。
    #[serde(default)]
    pub prefetch: Option<u16>,
}

/// Hide credentials embedded in a URL's userinfo for Debug output.
fn redact_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    match rest.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://***@{host}"),
        None => url.to_string(),
    }
}

impl std::fmt::Debug for RabbitmqConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitmqConfig")
            .field("url", &redact_url(&self.url))
            .field("exchange", &self.exchange)
            .field("prefetch", &self.prefetch)
            .finish()
    }
}

fn prefetch(cfg: &RabbitmqConfig) -> u16 {
    match cfg.prefetch {
        Some(0) | None => DEFAULT_PREFETCH,
        Some(n) => n,
    }
}

fn queue_declare_options() -> QueueDeclareOptions {
    QueueDeclareOptions {
        durable: true,
        ..Default::default()
    }
}

fn consume_options() -> BasicConsumeOptions {
    BasicConsumeOptions {
        // 手动 ack：delivery 在 handler 处理完成后才确认。
        no_ack: false,
        ..Default::default()
    }
}

fn publish_options() -> BasicPublishOptions {
    BasicPublishOptions {
        // 不可路由消息必须显式报错，而不是静默丢弃。
        mandatory: true,
        ..Default::default()
    }
}

pub struct RabbitmqMq {
    channel: Channel,
    exchange: Option<String>,
    /// 订阅序号，用于生成唯一 consumer tag（同一 channel 上重复 tag 会被拒）。
    consumer_seq: AtomicU64,
}

impl RabbitmqMq {
    pub async fn connect(url: &str) -> Result<Self, MqError> {
        Self::from_config(RabbitmqConfig {
            url: url.to_string(),
            exchange: None,
            prefetch: None,
        })
        .await
    }

    pub async fn from_config(cfg: RabbitmqConfig) -> Result<Self, MqError> {
        let conn = Connection::connect(&cfg.url, ConnectionProperties::default())
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq connect: {e}")))?;
        let channel = conn
            .create_channel()
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq channel: {e}")))?;
        channel
            .basic_qos(prefetch(&cfg), BasicQosOptions { global: false })
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq basic_qos: {e}")))?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq confirm_select: {e}")))?;
        Ok(Self {
            channel,
            exchange: cfg.exchange,
            consumer_seq: AtomicU64::new(0),
        })
    }

    fn next_consumer_tag(&self) -> String {
        let seq = self.consumer_seq.fetch_add(1, Ordering::Relaxed);
        format!("ecat-{}-{seq}", std::process::id())
    }
}

/// Translate a publisher confirm into a result: only a routed ack is success.
fn ensure_confirmed(confirmation: Confirmation) -> Result<(), String> {
    match confirmation {
        Confirmation::Ack(None) => Ok(()),
        Confirmation::Ack(Some(r)) => Err(format!(
            "message unroutable (mandatory): {:?} {:?}",
            r.reply_code, r.reply_text
        )),
        Confirmation::Nack(Some(r)) => Err(format!(
            "broker nacked publish: {:?} {:?}",
            r.reply_code, r.reply_text
        )),
        Confirmation::Nack(None) => Err("broker nacked publish".into()),
        Confirmation::NotRequested => Err("publisher confirms are not enabled".into()),
    }
}

/// MessageStream 没有逐消息的 ack/错误回调：
/// - 下一次 `poll_recv` 意味着上一消息已被 handler 成功处理（否则调用方不会
///   再来取），此时异步 ack 上一 delivery；
/// - `Drop` 意味着 handler 停止/失败/panic（或流被丢弃），此时异步
///   `nack(requeue=true)` 让 broker 重投。
/// shortcut: handler 报错后若不 poll 也不 drop 流，消息保持 unacked 直到 channel
/// 关闭（broker 断开时会重投）；要精确到 handler 返回值需给 MessageStream 加 ack 回调。
fn spawn_acker_event(acker: Acker, requeue: bool) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    handle.spawn(async move {
        if requeue {
            let _ = acker
                .nack(BasicNackOptions {
                    requeue: true,
                    ..Default::default()
                })
                .await;
        } else {
            let _ = acker.ack(BasicAckOptions::default()).await;
        }
    });
}

#[async_trait]
impl MessageQueue for RabbitmqMq {
    async fn publish(&self, topic: &str, payload: &[u8]) -> Result<(), MqError> {
        let exchange = self.exchange.as_deref().unwrap_or("");
        let confirmation = self
            .channel
            .basic_publish(
                exchange.into(),
                topic.into(),
                publish_options(),
                payload,
                BasicProperties::default(),
            )
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq publish: {e}")))?
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq publish: {e}")))?;
        ensure_confirmed(confirmation).map_err(|e| MqError::Other(format!("rabbitmq publish: {e}")))
    }

    async fn subscribe(&self, topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
        let queue = self
            .channel
            .queue_declare(topic.into(), queue_declare_options(), FieldTable::default())
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq queue_declare: {e}")))?;
        let consumer = self
            .channel
            .basic_consume(
                queue.name().as_str().into(),
                self.next_consumer_tag().into(),
                consume_options(),
                FieldTable::default(),
            )
            .await
            .map_err(|e| MqError::Other(format!("rabbitmq consume: {e}")))?;
        Ok(Box::new(RabbitStream {
            consumer,
            pending: None,
        }))
    }
}

struct RabbitStream {
    consumer: Consumer,
    pending: Option<Acker>,
}

impl MessageStream for RabbitStream {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, MqError>>> {
        if let Some(acker) = self.pending.take() {
            spawn_acker_event(acker, false);
        }
        match Pin::new(&mut self.consumer).poll_next(cx) {
            Poll::Ready(Some(Ok(delivery))) => {
                self.pending = Some(delivery.acker);
                Poll::Ready(Some(Ok(Bytes::from(delivery.data))))
            }
            Poll::Ready(Some(Err(e))) => {
                Poll::Ready(Some(Err(MqError::Other(format!("rabbitmq recv: {e}")))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for RabbitStream {
    fn drop(&mut self) {
        if let Some(acker) = self.pending.take() {
            spawn_acker_event(acker, true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_deserializes() {
        let cfg: RabbitmqConfig = serde_json::from_value(serde_json::json!({
            "url": "amqp://guest:guest@localhost:5672",
            "exchange": "events",
        }))
        .unwrap();
        assert_eq!(cfg.exchange.as_deref(), Some("events"));
    }

    #[tokio::test]
    async fn connect_fails_bad_url() {
        let result = RabbitmqMq::connect("amqp://127.0.0.1:1").await;
        assert!(result.is_err());
    }

    #[test]
    fn config_exchange_defaults_to_none() {
        let cfg: RabbitmqConfig =
            serde_json::from_value(serde_json::json!({"url": "amqp://localhost"})).unwrap();
        assert_eq!(cfg.url, "amqp://localhost");
        assert!(cfg.exchange.is_none());
    }

    #[test]
    fn config_rejects_missing_url() {
        let r = serde_json::from_value::<RabbitmqConfig>(serde_json::json!({}));
        assert!(r.is_err(), "url is required");
    }

    #[test]
    fn config_rejects_non_string_url() {
        let r = serde_json::from_value::<RabbitmqConfig>(serde_json::json!({"url": 42}));
        assert!(r.is_err());
    }

    #[test]
    fn prefetch_defaults_to_32_and_is_configurable() {
        let cfg: RabbitmqConfig =
            serde_json::from_value(serde_json::json!({"url": "amqp://localhost"})).unwrap();
        assert_eq!(prefetch(&cfg), 32);
        let cfg0: RabbitmqConfig =
            serde_json::from_value(serde_json::json!({"url": "amqp://localhost", "prefetch": 0}))
                .unwrap();
        assert_eq!(prefetch(&cfg0), 32);
        let cfg7: RabbitmqConfig =
            serde_json::from_value(serde_json::json!({"url": "amqp://localhost", "prefetch": 7}))
                .unwrap();
        assert_eq!(prefetch(&cfg7), 7);
    }

    #[test]
    fn options_enforce_durable_manual_ack_mandatory() {
        assert!(queue_declare_options().durable);
        assert!(!consume_options().no_ack);
        assert!(publish_options().mandatory);
    }

    #[test]
    fn confirm_translation_rejects_unroutable_nack_and_missing_confirms() {
        assert!(ensure_confirmed(Confirmation::Ack(None)).is_ok());
        assert!(
            ensure_confirmed(Confirmation::Nack(None))
                .unwrap_err()
                .contains("nacked")
        );
        assert!(
            ensure_confirmed(Confirmation::NotRequested)
                .unwrap_err()
                .contains("not enabled")
        );
        let returned = lapin::message::BasicReturnMessage {
            delivery: lapin::message::Delivery::mock(
                1,
                "ex".into(),
                "rk".into(),
                false,
                b"x".to_vec(),
            ),
            reply_code: 312,
            reply_text: "NO_ROUTE".into(),
        };
        let err = ensure_confirmed(Confirmation::Ack(Some(returned))).unwrap_err();
        assert!(err.contains("unroutable"), "got: {err}");
    }

    #[test]
    fn config_debug_redacts_url_credentials() {
        let cfg: RabbitmqConfig = serde_json::from_value(serde_json::json!({
            "url": "amqp://user:topsecret@broker:5672",
        }))
        .unwrap();
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("topsecret"), "got: {dbg}");
        assert!(dbg.contains("***@broker:5672"), "got: {dbg}");
    }
}
