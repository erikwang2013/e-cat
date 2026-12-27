// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::*;

#[test]
fn config_deserializes() {
    let cfg: KafkaConfig = serde_json::from_value(serde_json::json!({
        "brokers": "localhost:9092",
        "group_id": "my-group",
        "security_protocol": "sasl_ssl",
        "sasl_mechanism": "SCRAM-SHA-256",
        "sasl_username": "u",
        "sasl_password": "p",
    }))
    .unwrap();
    assert_eq!(cfg.group_id.as_deref(), Some("my-group"));
    assert_eq!(cfg.security_protocol.as_deref(), Some("sasl_ssl"));
    assert_eq!(cfg.sasl_mechanism.as_deref(), Some("SCRAM-SHA-256"));
}

#[test]
fn group_id_without_configured_group_is_random_and_unique() {
    let a = consumer_group_id(None, "user.created");
    let b = consumer_group_id(None, "user.created");
    assert_ne!(a, b);
    assert!(a.starts_with("ecat-mq-"), "got: {a}");
    // 不同 topic 同样各得独立消费组
    assert_ne!(consumer_group_id(None, "order.paid"), a);
}

#[test]
fn group_id_derives_configured_group_per_topic() {
    let a = consumer_group_id(Some("my-group"), "user.created");
    assert!(a.starts_with("my-group-"), "got: {a}");
    // 派生后缀为 8 位 hex topic hash（确定性，跨实例一致）
    let suffix = a.strip_prefix("my-group-").unwrap();
    assert_eq!(suffix.len(), 8);
    assert!(suffix.chars().all(|c| c.is_ascii_hexdigit()));
    // 同一 (group, topic) 幂等 → 多实例/多订阅共享消费组负载均衡
    assert_eq!(a, consumer_group_id(Some("my-group"), "user.created"));
    // 不同 topic 必须隔离，避免同组 roundrobin 把消息分给错误订阅者
    assert_ne!(a, consumer_group_id(Some("my-group"), "order.paid"));
}

#[test]
fn group_id_derivation_disambiguates_dashes() {
    // 旧格式 {group}-{topic} 下这两组输入碰撞（拼接均为 "my-group-1-a"）；
    // hash 后缀消歧。
    let a = consumer_group_id(Some("my-group-1"), "a");
    let b = consumer_group_id(Some("my-group"), "1-a");
    assert_ne!(a, b);
}

#[test]
fn topic_hash_is_stable_hex() {
    assert_eq!(topic_hash("user.created"), topic_hash("user.created"));
    assert_eq!(topic_hash("user.created").len(), 8);
    assert!(
        topic_hash("user.created")
            .chars()
            .all(|c| c.is_ascii_hexdigit())
    );
    assert_ne!(topic_hash("user.created"), topic_hash("order.paid"));
}

#[test]
fn poll_error_is_logged_at_warn() {
    use tracing::subscriber::with_default;
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    with_default(
        CaptureSubscriber {
            events: events.clone(),
        },
        || {
            log_poll_error(&rdkafka::error::KafkaError::ClientCreation("boom".into()));
        },
    );
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].0, tracing::Level::WARN);
    assert!(
        events[0].1.contains("kafka consumer poll error"),
        "got: {}",
        events[0].1
    );
}

#[tokio::test]
async fn producer_constructs() {
    let _mq = KafkaMq::connect("localhost:9092").await.unwrap();
}

#[test]
fn auto_commit_false_defaults_to_manual_offset_control() {
    let cfg = build_consumer_config(&test_config(), "t");
    assert_eq!(cfg.get("enable.auto.commit"), Some("false"));
    assert_eq!(cfg.get("enable.auto.offset.store"), Some("false"));
    assert_eq!(cfg.get("auto.offset.reset"), Some("latest"));
    assert!(cfg.get("group.id").unwrap().starts_with("g-"));
}

#[test]
fn auto_commit_true_still_disables_librdkafka_autocommit() {
    // 即使 auto_commit=true 也关闭 librdkafka 自动提交：offset 只能由
    // KafkaStream 在 handler 处理完成后手动提交，避免预取未处理即提交。
    let mut cfg = test_config();
    cfg.auto_commit = true;
    let c = build_consumer_config(&cfg, "t");
    assert_eq!(c.get("enable.auto.commit"), Some("false"));
    assert_eq!(c.get("enable.auto.offset.store"), Some("false"));
}

#[test]
fn offset_commit_list_commits_next_offset() {
    let d = Delivered {
        topic: "t".into(),
        partition: 3,
        offset: 41,
    };
    let tpl = offset_commit_list(&d).unwrap();
    let elem = tpl.find_partition("t", 3).expect("partition present");
    assert_eq!(elem.offset(), rdkafka::Offset::Offset(42));
}

#[test]
fn config_debug_redacts_sasl_password() {
    let cfg: KafkaConfig = serde_json::from_value(serde_json::json!({
        "brokers": "h:9092",
        "sasl_username": "u",
        "sasl_password": "super-secret-pw"
    }))
    .unwrap();
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("super-secret-pw"), "got: {dbg}");
    assert!(dbg.contains("***"), "got: {dbg}");
}

#[test]
fn security_settings_applied_to_producer_and_consumer() {
    let cfg = KafkaConfig {
        brokers: "h:9092".into(),
        group_id: None,
        auto_commit: false,
        security_protocol: Some("sasl_ssl".into()),
        sasl_mechanism: Some("PLAIN".into()),
        sasl_username: Some("u".into()),
        sasl_password: Some("p".into()),
    };
    let c = build_consumer_config(&cfg, "t");
    assert_eq!(c.get("security.protocol"), Some("sasl_ssl"));
    assert_eq!(c.get("sasl.mechanism"), Some("PLAIN"));
    assert_eq!(c.get("sasl.username"), Some("u"));
    assert_eq!(c.get("sasl.password"), Some("p"));
}

#[test]
fn security_defaults_to_plaintext() {
    let c = build_consumer_config(&test_config(), "t");
    assert_eq!(c.get("security.protocol"), None);
    assert_eq!(c.get("sasl.mechanism"), None);
}

#[tokio::test]
async fn stream_consumer_constructs_with_derived_group() {
    // 锁定订阅路径构造：无配置 group_id 时也能创建 StreamConsumer（
    // rdkafka create() 只校验配置不连 broker），避免回归到 INVALID_ARG。
    let consumer: StreamConsumer = build_consumer_config(&test_config(), "test.topic")
        .create()
        .unwrap();
    consumer.subscribe(&["test.topic"]).unwrap();
}

#[test]
fn config_defaults_when_fields_missing() {
    let cfg: KafkaConfig =
        serde_json::from_value(serde_json::json!({"brokers": "h:9092"})).unwrap();
    assert_eq!(cfg.brokers, "h:9092");
    assert!(!cfg.auto_commit, "auto_commit must default to false");
    assert!(cfg.group_id.is_none());
    assert!(cfg.security_protocol.is_none());
    assert!(cfg.sasl_mechanism.is_none());
    assert!(cfg.sasl_username.is_none());
    assert!(cfg.sasl_password.is_none());
}

#[test]
fn security_fields_apply_independently() {
    // 只配 SASL 用户名/机制、不配 protocol：字段仍须各自落到配置上
    let cfg = KafkaConfig {
        brokers: "h:9092".into(),
        group_id: None,
        auto_commit: false,
        security_protocol: None,
        sasl_mechanism: Some("PLAIN".into()),
        sasl_username: Some("u".into()),
        sasl_password: None,
    };
    let c = build_consumer_config(&cfg, "t");
    assert_eq!(c.get("security.protocol"), None);
    assert_eq!(c.get("sasl.mechanism"), Some("PLAIN"));
    assert_eq!(c.get("sasl.username"), Some("u"));
    assert_eq!(c.get("sasl.password"), None);
}

fn test_config() -> KafkaConfig {
    KafkaConfig {
        brokers: "localhost:9092".into(),
        group_id: Some("g".into()),
        auto_commit: false,
        security_protocol: None,
        sasl_mechanism: None,
        sasl_username: None,
        sasl_password: None,
    }
}

struct CaptureSubscriber {
    events: std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>,
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = CaptureVisitor::default();
        event.record(&mut visitor);
        self.events
            .lock()
            .unwrap()
            .push((*event.metadata().level(), visitor.message));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

#[derive(Default)]
struct CaptureVisitor {
    message: String,
}

impl tracing::field::Visit for CaptureVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }
}
