// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use bytes::Bytes;
use ecat_mq::{MessageQueue, MessageStream, MqError};
use futures_util::StreamExt;
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Clone, Deserialize)]
pub struct KafkaConfig {
    pub brokers: String,
    #[serde(default)]
    pub group_id: Option<String>,
    /// true：每条消息在 handler 处理完成后由本客户端手动提交 offset
    /// （at-least-once；底层 librdkafka `enable.auto.commit` 恒为 false，
    /// 避免预取未处理的消息被提前提交）。false（默认）：不提交 offset，
    /// offset 不落盘，重启后从 latest 开始，停机期间消息会跳过。
    #[serde(default)]
    pub auto_commit: bool,
    /// librdkafka 原生 TLS/SASL：设为 `ssl` 或 `sasl_ssl` 开启 TLS，
    /// 缺省（None）为明文直连。例：
    /// `{"security_protocol":"sasl_ssl","sasl_mechanism":"SCRAM-SHA-256",
    ///   "sasl_username":"u","sasl_password":"p"}`
    #[serde(default)]
    pub security_protocol: Option<String>,
    /// SASL mechanism（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 等）。
    #[serde(default)]
    pub sasl_mechanism: Option<String>,
    #[serde(default)]
    pub sasl_username: Option<String>,
    #[serde(default)]
    pub sasl_password: Option<String>,
}

impl std::fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("brokers", &self.brokers)
            .field("group_id", &self.group_id)
            .field("auto_commit", &self.auto_commit)
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field("sasl_password", &self.sasl_password.as_ref().map(|_| "***"))
            .finish()
    }
}

pub struct KafkaMq {
    producer: FutureProducer,
    config: KafkaConfig,
}

impl KafkaMq {
    pub async fn connect(brokers: &str) -> Result<Self, MqError> {
        Self::from_config(KafkaConfig {
            brokers: brokers.to_string(),
            group_id: None,
            auto_commit: false,
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
        })
        .await
    }

    pub async fn from_config(cfg: KafkaConfig) -> Result<Self, MqError> {
        let mut client_config = ClientConfig::new();
        client_config
            .set("bootstrap.servers", &cfg.brokers)
            .set("message.timeout.ms", "5000");
        apply_security(&cfg, &mut client_config);
        let producer: FutureProducer = client_config
            .create()
            .map_err(|e| MqError::Other(format!("kafka producer: {e}")))?;
        Ok(Self {
            producer,
            config: cfg,
        })
    }
}

#[async_trait]
impl MessageQueue for KafkaMq {
    async fn publish(&self, topic: &str, payload: &[u8]) -> Result<(), MqError> {
        let record: FutureRecord<'_, str, [u8]> = FutureRecord::to(topic).payload(payload);
        self.producer
            .send(record, Duration::from_secs(5))
            .await
            .map_err(|(e, _)| MqError::Other(format!("kafka publish: {e}")))?;
        Ok(())
    }

    async fn subscribe(&self, topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
        let consumer: StreamConsumer = build_consumer_config(&self.config, topic)
            .create()
            .map_err(|e| MqError::Other(format!("kafka consumer: {e}")))?;
        consumer
            .subscribe(&[topic])
            .map_err(|e| MqError::Other(format!("kafka subscribe: {e}")))?;
        let consumer = Arc::new(consumer);

        let (tx, rx) = mpsc::channel::<(Bytes, Delivered)>(1024);
        // 入队/已消费计数：stream 被 drop 时量化未交付消息数。
        let queued = Arc::new(AtomicU64::new(0));
        let consumed = Arc::new(AtomicU64::new(0));
        let queued_ref = Arc::clone(&queued);
        let consumed_ref = Arc::clone(&consumed);
        let consumer_task = Arc::clone(&consumer);
        tokio::spawn(async move {
            // StreamConsumer 由 tokio 驱动：消息到达立即唤醒，空闲时挂起，
            // 无固定 poll/sleep 延迟，也不阻塞 tokio worker 线程。
            let mut stream = consumer_task.stream();
            while let Some(msg) = stream.next().await {
                let msg = match msg {
                    Ok(m) => m,
                    Err(e) => {
                        // librdkafka 内部有重连 backoff，此处只记录不节流
                        log_poll_error(&e);
                        continue;
                    }
                };
                if let Some(payload) = msg.payload() {
                    let delivered = Delivered {
                        topic: msg.topic().to_string(),
                        partition: msg.partition(),
                        offset: msg.offset(),
                    };
                    if tx
                        .send((Bytes::copy_from_slice(payload), delivered))
                        .await
                        .is_err()
                    {
                        // rx 已 drop：通道内未消费消息与本消息一并丢失
                        let lost = queued_ref.load(Ordering::Relaxed)
                            - consumed_ref.load(Ordering::Relaxed)
                            + 1;
                        tracing::warn!(
                            lost,
                            "kafka consumer dropped: receiver closed, undelivered messages lost"
                        );
                        break;
                    }
                }
                queued.fetch_add(1, Ordering::Relaxed);
            }
        });
        Ok(Box::new(KafkaStream {
            rx,
            consumer,
            auto_commit: self.config.auto_commit,
            pending: None,
            consumed,
        }))
    }
}

/// Offset metadata of a message handed to the handler.
struct Delivered {
    topic: String,
    partition: i32,
    offset: i64,
}

/// Kafka commits the *next* offset to fetch, i.e. `offset + 1`.
fn offset_commit_list(
    d: &Delivered,
) -> Result<rdkafka::TopicPartitionList, rdkafka::error::KafkaError> {
    let mut tpl = rdkafka::TopicPartitionList::new();
    tpl.add_partition_offset(&d.topic, d.partition, rdkafka::Offset::Offset(d.offset + 1))?;
    Ok(tpl)
}

struct KafkaStream {
    rx: mpsc::Receiver<(Bytes, Delivered)>,
    consumer: Arc<StreamConsumer>,
    auto_commit: bool,
    pending: Option<Delivered>,
    consumed: Arc<AtomicU64>,
}

impl KafkaStream {
    fn commit(&self, d: &Delivered) {
        let tpl = match offset_commit_list(d) {
            Ok(tpl) => tpl,
            Err(e) => {
                tracing::warn!(error = %e, "kafka offset commit list build failed");
                return;
            }
        };
        if let Err(e) = self.consumer.commit(&tpl, CommitMode::Async) {
            tracing::warn!(
                error = %e,
                topic = %d.topic,
                partition = d.partition,
                offset = d.offset,
                "kafka offset commit failed"
            );
        }
    }
}

impl MessageStream for KafkaStream {
    fn poll_recv(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, MqError>>> {
        // 再次 poll 意味着上一消息已被 handler 处理成功：此时才提交其 offset。
        // Drop 不提交 pending：无法区分 handler 成功还是失败，宁可重投（at-least-once）。
        if let Some(prev) = self.pending.take()
            && self.auto_commit
        {
            self.commit(&prev);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some((data, delivered))) => {
                self.consumed.fetch_add(1, Ordering::Relaxed);
                self.pending = Some(delivered);
                Poll::Ready(Some(Ok(data)))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Unpin for KafkaStream {}

fn topic_hash(topic: &str) -> String {
    Sha256::digest(topic.as_bytes())[..4]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// 消费组名派生。无配置 group_id 时每次订阅用随机组（独立消费者）；
/// 有 group_id 时按 `{group}-{topic_hash}` 派生：同一 (group, topic) 跨
/// 实例一致（共享消费组负载均衡、offset 组名稳定），不同 topic 隔离，
/// hash 后缀消除 group/topic 中 "-" 直接拼接的歧义碰撞。
fn consumer_group_id(group_id: Option<&str>, topic: &str) -> String {
    match group_id {
        Some(g) => format!("{g}-{}", topic_hash(topic)),
        None => format!("ecat-mq-{}", Uuid::new_v4()),
    }
}

fn build_consumer_config(cfg: &KafkaConfig, topic: &str) -> ClientConfig {
    let mut config = ClientConfig::new();
    config
        .set("bootstrap.servers", &cfg.brokers)
        // librdkafka 自动提交会在消息刚预取、handler 还没处理时就提交 offset，
        // 崩溃/重启会丢消息。恒关自动提交与自动 store：
        // auto_commit=true 时由 KafkaStream 在 handler 处理完成后手动提交
        // （at-least-once）；false（默认）时不提交。
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "latest");
    config.set(
        "group.id",
        consumer_group_id(cfg.group_id.as_deref(), topic),
    );
    apply_security(cfg, &mut config);
    config
}

/// TLS/SASL 由 librdkafka 原生处理（security.protocol / sasl.*），
/// 无需额外依赖。全部字段可选，缺省保持明文直连。
fn apply_security(cfg: &KafkaConfig, c: &mut ClientConfig) {
    if let Some(p) = &cfg.security_protocol {
        c.set("security.protocol", p);
    }
    if let Some(m) = &cfg.sasl_mechanism {
        c.set("sasl.mechanism", m);
    }
    if let Some(u) = &cfg.sasl_username {
        c.set("sasl.username", u);
    }
    if let Some(p) = &cfg.sasl_password {
        c.set("sasl.password", p);
    }
}

fn log_poll_error(e: &rdkafka::error::KafkaError) {
    tracing::warn!(error = %e, "kafka consumer poll error, message skipped");
}

#[cfg(test)]
mod tests;
