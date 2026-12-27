use super::*;

/// 连续失败触发 `Open` 后，`state()` 必须报告 `Open` ——
/// 这是 `RdbmsRouting` 跳过已熔断端点的唯一依据。
#[tokio::test]
async fn state_reports_open_after_repeated_failures() {
    let breaker = Breaker::new(BreakerConfig::default());
    assert_eq!(breaker.state(), BreakerState::Closed);

    for _ in 0..5 {
        let r: Result<(), BreakerError<std::io::Error>> = breaker
            .call(|| async { Err::<(), std::io::Error>(std::io::Error::other("fail")) })
            .await;
        assert!(matches!(r, Err(BreakerError::Inner(_))));
    }

    assert_eq!(breaker.state(), BreakerState::Open);
}

/// 连续打 5 次失败把熔断器打到 `Open`。
async fn trip(breaker: &Breaker) {
    for _ in 0..5 {
        let r: Result<(), BreakerError<std::io::Error>> = breaker
            .call(|| async { Err::<(), std::io::Error>(std::io::Error::other("fail")) })
            .await;
        assert!(matches!(r, Err(BreakerError::Inner(_))));
    }
}

/// **冷却期过后 `state()` 必须报告 `HalfOpen`。**
///
/// 这是「跳过 `Open` 端点」那类调用方（如 `RdbmsRouting`）能恢复的**唯一**途径：
/// 真正的迁移在 `call` 里，而被跳过的端点没人调 `call` —— `state()` 不转换的话，
/// **任何失败过的端点被永久排除**，读能力单调缩水。
///
/// `open_duration = ZERO` 让冷却期立即过去 —— 测试**不依赖时间**，无 flake。
#[tokio::test]
async fn state_reports_half_open_once_the_cooldown_has_elapsed() {
    let breaker = Breaker::new(BreakerConfig {
        open_duration: Duration::ZERO,
        ..BreakerConfig::default()
    });
    trip(&breaker).await;
    assert_eq!(
        breaker.state(),
        BreakerState::HalfOpen,
        "冷却期已过 ⇒ 必须报告 HalfOpen，否则端点被永久排除"
    );
}

/// 反向对照：冷却期**未过**时仍报 `Open`。
///
/// 没有这条，上一条可能被实现成「恒 `HalfOpen`」而照样通过。
#[tokio::test]
async fn state_stays_open_while_the_cooldown_is_running() {
    let breaker = Breaker::new(BreakerConfig {
        open_duration: Duration::from_secs(600),
        ..BreakerConfig::default()
    });
    trip(&breaker).await;
    assert_eq!(breaker.state(), BreakerState::Open);
}

/// `opened_total` 数的是**打开次数**，不是当前状态 ——
/// 只断言「打开后 ≥1」是空验收（一个恒返回 1 的实现也能过）。
/// 这里驱动两次独立的打开：首次按失败率、之后由半开探测失败重新打开。
#[tokio::test]
async fn opened_total_counts_each_open_not_the_state() {
    let cfg = BreakerConfig {
        open_duration: Duration::from_millis(20),
        ..BreakerConfig::default()
    };
    let b = Breaker::new(cfg);
    assert_eq!(b.opened_total(), 0, "初始不得已经计过数");

    let fail = || async { Err::<(), &str>("backend down") };
    // 窗口的样本下限是 5（`breaker.rs` 的 `window.total() >= 5`），
    // 恰好打满才触发打开。
    for _ in 0..5 {
        let _ = b.call(fail).await;
    }
    assert_eq!(b.state(), BreakerState::Open);
    assert_eq!(b.opened_total(), 1);

    // 冷却 → 半开 → 探测失败 → 重新打开，计到 2。
    tokio::time::sleep(Duration::from_millis(30)).await;
    let _ = b.call(fail).await;
    assert_eq!(b.opened_total(), 2, "半开探测失败重新打开必须再计一次");
}

/// 三个状态的编码是**对外契约**（告警规则里写死了这些数），
/// 逐个钉住而不是只钉一个 —— 只钉一个的话，改另一个的映射不会被发现。
#[test]
fn state_codes_are_the_metric_contract() {
    assert_eq!(BreakerState::Closed.code(), 0);
    assert_eq!(BreakerState::Open.code(), 1);
    assert_eq!(BreakerState::HalfOpen.code(), 2);
}

/// serde 默认值必须与 `Default` **逐字段相同** ——
/// 配置文件省略字段与代码里 `BreakerConfig::default()` 是两条路径，
/// 分叉了就是「同一份配置在两种构造方式下行为不同」。
#[test]
fn deserialized_defaults_match_default_impl() {
    let from_json: BreakerConfig = serde_json::from_str("{}").unwrap();
    let d = BreakerConfig::default();
    assert_eq!(from_json.failure_ratio, d.failure_ratio);
    assert_eq!(from_json.window, d.window);
    assert_eq!(from_json.half_open_probes, d.half_open_probes);
    assert_eq!(from_json.open_duration, d.open_duration);

    // 显式给值也要生效（只测 `{}` 的话，一个忽略输入的实现也能过）。
    let given: BreakerConfig =
        serde_json::from_str(r#"{"failure_ratio": 0.9, "window": 5}"#).unwrap();
    assert_eq!(given.failure_ratio, 0.9);
    assert_eq!(given.window, Duration::from_secs(5));
}

/// 被取消的探测**必须**归还名额。
///
/// 借出名额在 `f().await` 之前，而名额的用掉在 await 之后的记录逻辑里 ——
/// 中间的 future 一旦被 drop，名额就丢了。`half_open_probes` 次之后熔断器
/// 永久停在 `HalfOpen`（每次调用直接 `ProbesExhausted`），**没有任何路径能恢复**。
///
/// 这里用 `tokio::time::timeout` 制造 drop —— 它正是 5a / 5b 给每个后端
/// 套的那一层，也是线上最常见的取消源。
#[tokio::test]
async fn cancelled_half_open_probes_return_their_permit() {
    let cfg = BreakerConfig {
        open_duration: Duration::from_millis(20),
        ..BreakerConfig::default()
    };
    let probes = cfg.half_open_probes;
    let b = Breaker::new(cfg);

    // 打满窗口的样本下限（5）把熔断器打开。
    let fail = || async { Err::<(), &str>("backend down") };
    for _ in 0..5 {
        let _ = b.call(fail).await;
    }
    assert_eq!(b.state(), BreakerState::Open);
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 借出名额后立刻取消，重复 `probes + 1` 次 —— 要比 `probes` 多一次：
    // 冷却后的**第一次**调用只做 `Open → HalfOpen` 迁移，它**不借名额**，
    // 所以 `probes` 次取消只借走 `probes - 1` 个。
    for _ in 0..(probes + 1) {
        let hang = || async { std::future::pending::<Result<(), &str>>().await };
        let _ = tokio::time::timeout(Duration::from_millis(5), b.call(hang)).await;
    }

    // 名额都还回来了 ⇒ 还能放行探测，且这次成功探测把熔断器关回去。
    let ok = || async { Ok::<(), &str>(()) };
    assert!(
        b.call(ok).await.is_ok(),
        "被取消的探测没归还名额 ⇒ 永久 ProbesExhausted"
    );
    assert_eq!(b.state(), BreakerState::Closed);
}

/// 非法/边界配置必须被修正：0 探测名额、0 窗口、负值/NaN 失败率；
/// `> 1.0` 是「永不触发」阈值，原样保留。
#[test]
fn config_is_sanitized() {
    let low = Breaker::new(BreakerConfig {
        failure_ratio: -1.0,
        window: Duration::ZERO,
        half_open_probes: 0,
        open_duration: Duration::ZERO,
    });
    assert_eq!(low.config.failure_ratio, 0.0);
    assert_eq!(low.config.window, Duration::from_millis(1));
    assert_eq!(low.config.half_open_probes, 1);
    assert_eq!(low.config.open_duration, Duration::ZERO);

    let high = Breaker::new(BreakerConfig {
        failure_ratio: 2.0,
        ..Default::default()
    });
    assert_eq!(high.config.failure_ratio, 2.0);

    let nan = Breaker::new(BreakerConfig {
        failure_ratio: f64::NAN,
        ..Default::default()
    });
    assert_eq!(nan.config.failure_ratio, 0.5);
}

/// failure_ratio = 0 时也必须至少有一个失败样本才能打开，
/// 全是成功响应时不能因为 `0 >= 0` 误熔断。
#[tokio::test]
async fn zero_failure_ratio_still_requires_a_failure() {
    let b = Breaker::new(BreakerConfig {
        failure_ratio: 0.0,
        window: Duration::from_secs(60),
        ..Default::default()
    });
    for _ in 0..5 {
        let r: Result<(), BreakerError<&str>> = b.call(|| async { Ok::<(), &str>(()) }).await;
        assert!(r.is_ok());
    }
    assert_eq!(
        b.state(),
        BreakerState::Closed,
        "5 successes must not open even when failure_ratio == 0"
    );

    let r: Result<(), BreakerError<&str>> = b.call(|| async { Err::<(), &str>("fail") }).await;
    assert!(matches!(r, Err(BreakerError::Inner("fail"))));
    assert_eq!(b.state(), BreakerState::Open);
}

/// call_classified 中 `is_failure` 返回 false 的 Err 按成功样本记录，
/// 不影响熔断判定；返回 true 的 Err 仍正常计入失败。
#[tokio::test]
async fn call_classified_ignores_classified_errors() {
    let b = Breaker::new(BreakerConfig::default());
    for _ in 0..10 {
        let r: Result<(), BreakerError<&str>> = b
            .call_classified(
                || async { Err::<(), &str>("not found") },
                |e| *e == "real failure",
            )
            .await;
        assert!(matches!(r, Err(BreakerError::Inner(e)) if e == "not found"));
    }
    {
        let mut inner = b.lock();
        assert_eq!(inner.window.total(), 10);
        assert_eq!(inner.window.failures(), 0);
        assert_eq!(inner.window.failure_ratio(), 0.0);
    }
    assert_eq!(b.state(), BreakerState::Closed);

    let b2 = Breaker::new(BreakerConfig {
        failure_ratio: 1.0,
        ..Default::default()
    });
    for _ in 0..5 {
        let r: Result<(), BreakerError<&str>> = b2
            .call_classified(
                || async { Err::<(), &str>("real failure") },
                |e| *e == "real failure",
            )
            .await;
        assert!(matches!(r, Err(BreakerError::Inner(e)) if e == "real failure"));
    }
    assert_eq!(b2.state(), BreakerState::Open);
}

/// 从 Closed 发起、在半开态才返回的成功调用不得关闭 HalfOpen。
#[tokio::test]
async fn stale_closed_call_does_not_close_half_open() {
    let b = Breaker::new(BreakerConfig {
        open_duration: Duration::from_millis(10),
        window: Duration::from_secs(60),
        ..Default::default()
    });
    let (c_tx, c_rx) = tokio::sync::oneshot::channel::<()>();
    let c_fut = b.call(|| async {
        let _ = c_rx.await;
        Ok::<&str, &str>("ok")
    });
    tokio::pin!(c_fut);
    // 让 C 在 Closed 态启动并挂起（角色已捕获）。
    assert!(
        tokio::time::timeout(Duration::from_millis(1), &mut c_fut)
            .await
            .is_err()
    );

    trip(&b).await;
    assert_eq!(b.state(), BreakerState::Open);

    tokio::time::sleep(Duration::from_millis(20)).await;
    // 冷去后的迁移调用作为半开探测挂起，使状态停在 HalfOpen。
    let p_fut = b.call(|| async { std::future::pending::<Result<(), &str>>().await });
    tokio::pin!(p_fut);
    assert!(
        tokio::time::timeout(Duration::from_millis(1), &mut p_fut)
            .await
            .is_err()
    );
    assert_eq!(b.state(), BreakerState::HalfOpen);

    // 陈旧的 Closed 调用成功返回，不得关闭 HalfOpen。
    c_tx.send(()).unwrap();
    assert!(c_fut.await.is_ok());
    assert_eq!(
        b.state(),
        BreakerState::HalfOpen,
        "stale Closed-started call must not close HalfOpen"
    );
    assert_eq!(b.opened_total(), 1);
}

/// 从 Closed 发起、在半开态才返回的失败调用不得重新打开 HalfOpen。
#[tokio::test]
async fn stale_closed_failure_does_not_reopen_half_open() {
    let b = Breaker::new(BreakerConfig {
        open_duration: Duration::from_millis(10),
        window: Duration::from_secs(60),
        ..Default::default()
    });
    let (c_tx, c_rx) = tokio::sync::oneshot::channel::<()>();
    let c_fut = b.call(|| async {
        let _ = c_rx.await;
        Err::<(), &str>("late failure")
    });
    tokio::pin!(c_fut);
    assert!(
        tokio::time::timeout(Duration::from_millis(1), &mut c_fut)
            .await
            .is_err()
    );

    trip(&b).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let p_fut = b.call(|| async { std::future::pending::<Result<(), &str>>().await });
    tokio::pin!(p_fut);
    assert!(
        tokio::time::timeout(Duration::from_millis(1), &mut p_fut)
            .await
            .is_err()
    );
    assert_eq!(b.state(), BreakerState::HalfOpen);

    c_tx.send(()).unwrap();
    assert!(c_fut.await.is_err());
    assert_eq!(
        b.state(),
        BreakerState::HalfOpen,
        "stale Closed-started failure must not reopen HalfOpen"
    );
    assert_eq!(b.opened_total(), 1);
}
