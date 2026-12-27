// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! EventBus 测试：并发订阅失败回滚、consumer 独立重连与按序分发。
use super::*;
use bytes::Bytes;
use ecat_mq::{InMemoryMq, MessageQueue, MessageStream, MqError};
use serde::Deserialize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TestEvent {
    id: u32,
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !cond() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
}

struct EndingStream;

impl MessageStream for EndingStream {
    fn poll_recv(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, MqError>>> {
        Poll::Ready(None)
    }
}

struct ScriptedStream {
    items: std::collections::VecDeque<Bytes>,
}

impl MessageStream for ScriptedStream {
    fn poll_recv(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, MqError>>> {
        match self.items.pop_front() {
            Some(item) => Poll::Ready(Some(Ok(item))),
            None => Poll::Pending,
        }
    }
}

/// subscribe 立即返回结束流，用于观察自动重连计数。
struct EndingMq {
    subscribe_count: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MessageQueue for EndingMq {
    async fn publish(&self, _topic: &str, _payload: &[u8]) -> Result<(), MqError> {
        Ok(())
    }

    async fn subscribe(&self, _topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
        self.subscribe_count.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(EndingStream))
    }
}

/// poll_recv 直接 panic，用于验证 supervisor 捕获 panic 后重连。
struct PanicMq {
    subscribe_count: Arc<AtomicUsize>,
}

struct PanicStream;

impl MessageStream for PanicStream {
    fn poll_recv(&mut self, _cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, MqError>>> {
        panic!("simulated consumer panic")
    }
}

#[async_trait::async_trait]
impl MessageQueue for PanicMq {
    async fn publish(&self, _topic: &str, _payload: &[u8]) -> Result<(), MqError> {
        Ok(())
    }

    async fn subscribe(&self, _topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
        self.subscribe_count.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(PanicStream))
    }
}

/// 可切换失败开关的 MQ：失败期间 subscribe 返回 Err，恢复后委托给 InMemoryMq。
struct ToggleMq {
    fail: AtomicBool,
    inner: InMemoryMq,
    subscribe_count: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl MessageQueue for ToggleMq {
    async fn publish(&self, topic: &str, payload: &[u8]) -> Result<(), MqError> {
        self.inner.publish(topic, payload).await
    }

    async fn subscribe(&self, topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
        self.subscribe_count.fetch_add(1, Ordering::SeqCst);
        if self.fail.load(Ordering::SeqCst) {
            return Err(MqError::Other("simulated subscribe failure".into()));
        }
        self.inner.subscribe(topic).await
    }
}

/// 首次 subscribe 返回结束流，之后返回带一条消息的流，用于验证无需新 subscribe 的重连投递。
struct ReconnectMq {
    subscribe_count: Arc<AtomicUsize>,
    payload: Bytes,
}

#[async_trait::async_trait]
impl MessageQueue for ReconnectMq {
    async fn publish(&self, _topic: &str, _payload: &[u8]) -> Result<(), MqError> {
        Ok(())
    }

    async fn subscribe(&self, _topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
        let n = self.subscribe_count.fetch_add(1, Ordering::SeqCst);
        if n == 0 {
            Ok(Box::new(EndingStream))
        } else if n == 1 {
            Ok(Box::new(ScriptedStream {
                items: std::collections::VecDeque::from([self.payload.clone()]),
            }))
        } else {
            Ok(Box::new(ScriptedStream {
                items: std::collections::VecDeque::new(),
            }))
        }
    }
}

#[tokio::test]
async fn consumer_reconnects_without_new_subscribe() {
    let count = Arc::new(AtomicUsize::new(0));
    let payload = Bytes::from(serde_json::to_vec(&TestEvent { id: 9 }).unwrap());
    let mq: Arc<dyn MessageQueue> = Arc::new(ReconnectMq {
        subscribe_count: count.clone(),
        payload,
    });
    let bus = EventBus::remote(mq);
    let got = Arc::new(std::sync::Mutex::new(Vec::new()));
    let g = got.clone();

    bus.subscribe::<TestEvent, _, _>(move |e: TestEvent| {
        let g = g.clone();
        async move {
            g.lock().unwrap().push(e.id);
        }
    })
    .await
    .unwrap();

    // 不再调用 subscribe：流结束后 supervisor 应自行重连并投递消息。
    wait_for("reconnect delivery without new subscribe", || {
        got.lock().unwrap().contains(&9)
    })
    .await;
    assert!(
        count.load(Ordering::SeqCst) >= 2,
        "supervisor did not resubscribe"
    );
}

#[tokio::test]
async fn consumer_reconnects_after_stream_end() {
    let count = Arc::new(AtomicUsize::new(0));
    let mq: Arc<dyn MessageQueue> = Arc::new(EndingMq {
        subscribe_count: count.clone(),
    });
    let bus = EventBus::remote(mq);
    bus.subscribe::<TestEvent, _, _>(|_e: TestEvent| async {})
        .await
        .unwrap();
    wait_for("consumer to reconnect after stream end", || {
        count.load(Ordering::SeqCst) >= 2
    })
    .await;
}

#[tokio::test]
async fn consumer_reconnects_after_consumer_panic() {
    let count = Arc::new(AtomicUsize::new(0));
    let mq: Arc<dyn MessageQueue> = Arc::new(PanicMq {
        subscribe_count: count.clone(),
    });
    let bus = EventBus::remote(mq);
    bus.subscribe::<TestEvent, _, _>(|_e: TestEvent| async {})
        .await
        .unwrap();
    wait_for("consumer to reconnect after panic", || {
        count.load(Ordering::SeqCst) >= 2
    })
    .await;
}

#[tokio::test]
async fn concurrent_subscribe_failure_leaves_no_stranded_handler() {
    let count = Arc::new(AtomicUsize::new(0));
    let mq = Arc::new(ToggleMq {
        fail: AtomicBool::new(true),
        inner: InMemoryMq::new(),
        subscribe_count: count.clone(),
    });
    let bus = Arc::new(EventBus::remote(mq.clone()));

    let b1 = Arc::clone(&bus);
    let b2 = Arc::clone(&bus);
    let (r1, r2) = tokio::join!(
        b1.subscribe::<TestEvent, _, _>(|_e: TestEvent| async {}),
        b2.subscribe::<TestEvent, _, _>(|_e: TestEvent| async {})
    );
    assert!(r1.is_err(), "first concurrent subscribe must fail");
    assert!(r2.is_err(), "second concurrent subscribe must fail");

    let event_name = std::any::type_name::<TestEvent>().to_string();
    assert!(
        bus.local_handlers
            .read()
            .await
            .get(&event_name)
            .is_none_or(Vec::is_empty),
        "failed subscribe must not leave a stranded handler"
    );
    assert!(
        bus.consumers.lock().await.is_empty(),
        "failed subscribe must not leave a consumer placeholder"
    );

    // 失败后状态可重试；恢复后同一 bus 订阅成功且只保留一个 handler。
    mq.fail.store(false, Ordering::SeqCst);
    let got = Arc::new(AtomicUsize::new(0));
    let g = got.clone();
    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let g = g.clone();
        async move {
            g.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();
    assert_eq!(
        bus.local_handlers
            .read()
            .await
            .get(&event_name)
            .map(Vec::len),
        Some(1),
        "retry must register exactly one handler"
    );
    bus.publish(&TestEvent { id: 2 }).await.unwrap();
    wait_for("event delivery after retry on same bus", || {
        got.load(Ordering::SeqCst) == 1
    })
    .await;
}

#[tokio::test]
async fn subscribe_failure_allows_retry_and_delivery() {
    let mq = Arc::new(ToggleMq {
        fail: AtomicBool::new(true),
        inner: InMemoryMq::new(),
        subscribe_count: Arc::new(AtomicUsize::new(0)),
    });
    let bus = EventBus::remote(mq.clone());
    assert!(
        bus.subscribe::<TestEvent, _, _>(|_e: TestEvent| async {})
            .await
            .is_err()
    );

    mq.fail.store(false, Ordering::SeqCst);
    let got = Arc::new(AtomicUsize::new(0));
    let g = got.clone();
    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let g = g.clone();
        async move {
            g.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();

    bus.publish(&TestEvent { id: 1 }).await.unwrap();
    wait_for("event delivery after retry", || {
        got.load(Ordering::SeqCst) == 1
    })
    .await;
}

#[tokio::test]
async fn remote_messages_are_dispatched_in_order() {
    let payloads: Vec<Bytes> = (1..=3)
        .map(|id| Bytes::from(serde_json::to_vec(&TestEvent { id }).unwrap()))
        .collect();
    struct SeqMq {
        items: std::sync::Mutex<Option<std::collections::VecDeque<Bytes>>>,
    }
    #[async_trait::async_trait]
    impl MessageQueue for SeqMq {
        async fn publish(&self, _topic: &str, _payload: &[u8]) -> Result<(), MqError> {
            Ok(())
        }
        async fn subscribe(&self, _topic: &str) -> Result<Box<dyn MessageStream>, MqError> {
            let items = self.items.lock().unwrap().take().unwrap_or_default();
            Ok(Box::new(ScriptedStream { items }))
        }
    }
    let mq: Arc<dyn MessageQueue> = Arc::new(SeqMq {
        items: std::sync::Mutex::new(Some(payloads.into())),
    });
    let bus = EventBus::remote(mq);
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let s = seen.clone();
    bus.subscribe::<TestEvent, _, _>(move |e: TestEvent| {
        let s = s.clone();
        async move {
            // 让后到的消息更快完成：若并发 spawn，顺序会乱。
            let delay = if e.id == 1 { 30 } else { 0 };
            tokio::time::sleep(Duration::from_millis(delay)).await;
            s.lock().unwrap().push(e.id);
        }
    })
    .await
    .unwrap();
    wait_for("ordered dispatch of 3 messages", || {
        seen.lock().unwrap().len() == 3
    })
    .await;
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
}

#[tokio::test]
async fn local_pub_sub() {
    let bus = EventBus::local();
    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();

    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let c = c.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();

    bus.publish(&TestEvent { id: 42 }).await.unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn multiple_handlers() {
    let bus = EventBus::local();
    let counter = Arc::new(AtomicUsize::new(0));
    let c1 = counter.clone();
    let c2 = counter.clone();

    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let c = c1.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();

    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let c = c2.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();

    bus.publish(&TestEvent { id: 1 }).await.unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn remote_publish_delivers_via_mq_consumer() {
    let mq: Arc<dyn MessageQueue> = Arc::new(InMemoryMq::new());
    let bus = EventBus::remote(mq);
    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();

    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let c = c.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();

    bus.publish(&TestEvent { id: 7 }).await.unwrap();

    wait_for("remote event delivery", || {
        counter.load(Ordering::SeqCst) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn remote_events_from_other_bus_are_delivered() {
    let mq: Arc<dyn MessageQueue> = Arc::new(InMemoryMq::new());
    let bus = EventBus::remote(mq.clone());
    let counter = Arc::new(AtomicUsize::new(0));
    let c = counter.clone();

    bus.subscribe::<TestEvent, _, _>(move |_e: TestEvent| {
        let c = c.clone();
        async move {
            c.fetch_add(1, Ordering::SeqCst);
        }
    })
    .await
    .unwrap();

    let other = EventBus::remote(mq);
    other.publish(&TestEvent { id: 3 }).await.unwrap();

    wait_for("remote event from other bus", || {
        counter.load(Ordering::SeqCst) == 1
    })
    .await;
    assert_eq!(counter.load(Ordering::SeqCst), 1);
}
