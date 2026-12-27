// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::window::SlidingWindow;

/// 熔断器状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

impl BreakerState {
    /// 指标的数值编码：`0` = closed、`1` = open、`2` = half-open。
    ///
    /// `ecat_outbound_breaker_state` 的取值即此。**不要改这个映射** ——
    /// 告警规则与仪表盘会写死这三个数；将来加状态只能往后再追加数字。
    ///
    /// 放在本 crate 而不是指标侧：编码器与枚举定义放一起才不会各改各的。
    pub fn code(self) -> u8 {
        match self {
            BreakerState::Closed => 0,
            BreakerState::Open => 1,
            BreakerState::HalfOpen => 2,
        }
    }
}

/// 熔断阈值。字段与 `CircuitBreakerLayer` 的 builder 一一对应，
/// 默认值与 `CircuitBreakerLayer::new()` 相同（0.5 / 30s / 3 / 10s）。
///
/// 每个字段都有 `#[serde(default)]`：配置文件里写 `breaker: {}`
/// 与 `breaker: {"failure_ratio": 0.5}` 都必须能反序列化（前者是常见写法）。
#[derive(Debug, Clone, serde::Deserialize)]
pub struct BreakerConfig {
    #[serde(default = "default_failure_ratio")]
    pub failure_ratio: f64,
    #[serde(default = "default_window", with = "duration_secs")]
    pub window: Duration,
    #[serde(default = "default_half_open_probes")]
    pub half_open_probes: u32,
    #[serde(default = "default_open_duration", with = "duration_secs")]
    pub open_duration: Duration,
}

fn default_failure_ratio() -> f64 {
    0.5
}

fn default_window() -> Duration {
    Duration::from_secs(30)
}

fn default_half_open_probes() -> u32 {
    3
}

fn default_open_duration() -> Duration {
    Duration::from_secs(10)
}

/// 修正外部/配置文件传入的极端配置：
/// - `half_open_probes == 0` 会让半开态永远无探测可放行（永久拒绝）；
/// - `window < 1ms`（尤其 ZERO）会让滑动窗口每次读写都立即清零；
/// - 负值/NaN 失败率会让 `ratio >= threshold` 判断失真；`> 1.0` 是文档约定的
///   「永不触发」写法（如 `1.1`），必须保留，不能夹到 `1.0`。
pub(crate) fn sanitize_config(mut config: BreakerConfig) -> BreakerConfig {
    config.half_open_probes = config.half_open_probes.max(1);
    config.window = config.window.max(Duration::from_millis(1));
    config.failure_ratio = if config.failure_ratio.is_nan() {
        default_failure_ratio()
    } else {
        config.failure_ratio.max(0.0)
    };
    config
}

/// `Duration` ↔ 秒的 serde 适配：配置里写 `window: 30`，
/// 而不是 serde 默认给的 `{secs, nanos}` 结构体。
mod duration_secs {
    use serde::{Deserialize, Deserializer};
    use std::time::Duration;

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        Ok(Duration::from_secs(u64::deserialize(d)?))
    }
}

impl Default for BreakerConfig {
    /// 走同一组 `default_*` 函数，而不是把四个数字再抄一遍 ——
    /// 抄两遍就会分叉：serde 侧省略字段拿到 30 秒、`Default` 侧拿到别的。
    fn default() -> Self {
        Self {
            failure_ratio: default_failure_ratio(),
            window: default_window(),
            half_open_probes: default_half_open_probes(),
            open_duration: default_open_duration(),
        }
    }
}

/// 分类回调：把"传输成功"的响应判定为业务失败（如 HTTP 5xx）。
/// 签名经 Any 泛化，配置时类型安全，调用时 downcast 不匹配则视为成功。
pub(crate) type Classify = Arc<dyn Fn(&dyn std::any::Any) -> bool + Send + Sync>;

/// 熔断状态机的内部状态（原 `BreakerInner`）。
pub(crate) struct Inner {
    pub(crate) state: BreakerState,
    pub(crate) window: SlidingWindow,
    pub(crate) opened_at: Option<Instant>,
    pub(crate) half_open_count: u32,
    /// `Closed → Open` 的累计次数。半开探测失败**重新打开也算一次**
    /// （那是「后端还是不行」的第二次确认，与首次打开同等重要）。
    pub(crate) opened_total: u64,
}

/// 调用发起时捕获的角色，await 之后只按此角色迁移状态。
///
/// 不能等返回后再看 `inner.state`：一个从 Closed 发起、跨越了
/// `Closed → Open → HalfOpen` 的慢调用返回时若被当成半开探测，
/// 会用陈旧结果错误关闭或重新打开半开态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CallRole {
    Closed,
    /// 半开探测，包括冷却后执行 `Open → HalfOpen` 迁移的那次调用。
    HalfOpenProbe,
}

/// 熔断器：`Open` 时不调用下游，直接快速失败。
///
/// 不依赖 tower，供非 tower 场景（如 RDBMS 端点路由）逐端点持有。
pub struct Breaker {
    config: BreakerConfig,
    classify: Option<Classify>,
    inner: Mutex<Inner>,
}

impl Breaker {
    pub fn new(config: BreakerConfig) -> Self {
        let config = sanitize_config(config);
        let inner = Inner {
            state: BreakerState::Closed,
            window: SlidingWindow::new(config.window),
            opened_at: None,
            half_open_count: 0,
            opened_total: 0,
        };
        Self {
            config,
            classify: None,
            inner: Mutex::new(inner),
        }
    }

    pub(crate) fn with_classify(mut self, classify: Option<Classify>) -> Self {
        self.classify = classify;
        self
    }

    /// 执行一次受熔断保护的调用。
    ///
    /// - 熔断器 `Open` → **不调用 `f`**，直接返回 `Err(BreakerError::Open)`
    /// - 半开态 → 放行 `half_open_probes` 个探测
    /// - `Ok`/`Err` 按 classify 判据记入滑动窗口；`call` 把所有 `Err` 视为失败
    pub async fn call<F, Fut, T, E>(&self, f: F) -> Result<T, BreakerError<E>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>> + Send,
        T: 'static,
        E: std::fmt::Display,
    {
        self.call_classified(f, |_| true).await
    }

    /// 与 [`call`](Self::call) 相同，但由调用方判定返回的 `Err` 是否计为失败：
    /// `is_failure(&e) == false` 的 `Err`（如 404/业务预期错误）按成功样本记入窗口。
    /// `Ok` 响应仍走构造时配置的 `classify` 回调。
    pub async fn call_classified<F, Fut, T, E, C>(
        &self,
        f: F,
        is_failure: C,
    ) -> Result<T, BreakerError<E>>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T, E>> + Send,
        T: 'static,
        E: std::fmt::Display,
        C: Fn(&E) -> bool,
    {
        let (role, permit) = {
            let mut inner = self.lock();
            match inner.state {
                BreakerState::Open => {
                    let cooled = inner
                        .opened_at
                        .is_none_or(|t| t.elapsed() >= self.config.open_duration);
                    if cooled {
                        tracing::info!("circuit breaker: open → half-open");
                        inner.state = BreakerState::HalfOpen;
                        inner.half_open_count = 0;
                        // 迁移这一跳不借名额（与原实现一致），但按半开探测角色收尾。
                        (CallRole::HalfOpenProbe, None)
                    } else {
                        return Err(BreakerError::Open);
                    }
                }
                BreakerState::HalfOpen => {
                    if inner.half_open_count >= self.config.half_open_probes {
                        return Err(BreakerError::ProbesExhausted);
                    }
                    inner.half_open_count += 1;
                    (
                        CallRole::HalfOpenProbe,
                        Some(ProbePermit {
                            breaker: self,
                            armed: true,
                        }),
                    )
                }
                BreakerState::Closed => (CallRole::Closed, None),
            }
        };

        let result = f().await;
        let mut inner = self.lock();

        let failed = match &result {
            Ok(resp) => {
                // 配置 classify 回调后，业务失败响应（如 HTTP 5xx）
                // 也计入失败窗口；未配置时传输成功一律计成功（兼容）。
                self.classify
                    .as_ref()
                    .is_some_and(|c| c(resp as &dyn std::any::Any))
            }
            Err(e) => {
                let failure = is_failure(e);
                if failure {
                    tracing::warn!(error = %e, "circuit breaker: request failed");
                }
                failure
            }
        };
        inner.window.record(!failed);

        match role {
            CallRole::Closed => {
                // 只允许仍是 Closed 时由 Closed 发起的调用触发打开。
                if inner.state == BreakerState::Closed
                    && inner.window.total() >= 5
                    && inner.window.failures() >= 1
                    && inner.window.failure_ratio() >= self.config.failure_ratio
                {
                    tracing::warn!(
                        ratio = inner.window.failure_ratio(),
                        "circuit breaker: closed → open"
                    );
                    inner.state = BreakerState::Open;
                    inner.opened_at = Some(Instant::now());
                    inner.opened_total += 1;
                }
            }
            CallRole::HalfOpenProbe => {
                // 只有仍在 HalfOpen 时才允许探测结果迁移状态；
                // 探测已重开/已关闭后，其余在飞探测的陈旧结果不再改状态。
                if inner.state == BreakerState::HalfOpen {
                    if !failed {
                        tracing::info!("circuit breaker: half-open → closed");
                        inner.state = BreakerState::Closed;
                        inner.opened_at = None;
                        // 清空窗口，否则旧的高失败率会立即再次触发 open。
                        inner.window.clear();
                    } else {
                        tracing::warn!("circuit breaker: half-open → open (probe failed)");
                        inner.state = BreakerState::Open;
                        inner.opened_at = Some(Instant::now());
                        inner.opened_total += 1;
                    }
                }
            }
        }

        // 探测已记录 ⇒ 名额归还的责任已由状态机承担，撤销 Drop 里的归还。
        if let Some(permit) = permit {
            permit.disarm();
        }

        result.map_err(BreakerError::Inner)
    }

    /// 读取**有效**状态，供选端点时判断是否跳过（如 `RdbmsRouting`）。
    ///
    /// **包含冷却期的 `Open` → `HalfOpen` 转换。** 这一点是**必需的，不是便利**：
    /// 调用方（如 `RdbmsRouting`）用它来**跳过** `Open` 的端点；若这里不转换，
    /// 被跳过的端点就永远没人调 `call` —— 而真正的状态迁移在 `call` 里 ——
    /// 于是冷却期过后也不会被重新放行，**任何失败过的端点被永久排除**，
    /// 读能力单调缩水。熔断器的意义正是「恢复后重新放行」。
    ///
    /// 本方法仍是**只读**的：它只**报告**冷却期已过，不改内部的 `state` 字段
    /// （真正的迁移仍由 `call` 做）。所以拿的是普通锁，不是可变语义。
    pub fn state(&self) -> BreakerState {
        let inner = self.lock();
        let cooled_down = inner
            .opened_at
            .is_some_and(|t| t.elapsed() >= self.config.open_duration);
        if inner.state == BreakerState::Open && cooled_down {
            BreakerState::HalfOpen
        } else {
            inner.state
        }
    }

    /// `Closed → Open` 的累计次数（半开探测失败重新打开也计入）。
    ///
    /// 供指标 `ecat_outbound_breaker_open_total`。用 `state()` 轮询猜测
    /// 「开了几次」是错的 —— 轮询间隔决定准确性，而且熔断器可能开又关，
    /// 两次探测之间发生的事抓不到。
    pub fn opened_total(&self) -> u64 {
        self.lock().opened_total
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// 半开探测名额的 RAII 归还。
///
/// 名额在 `f().await` **之前**借出（`call` 的 `HalfOpen` 分支），用掉却在那之后的
/// 记录逻辑里 —— 中间的 future 被 drop 就跑不到记录逻辑。本类型把「归还」挂到
/// `Drop` 上，让取消路径自动还名额。
///
/// **不归还的后果**：`half_open_probes` 次被取消的探测之后，熔断器永久停在
/// `HalfOpen`（每次调用立即 `ProbesExhausted`），只能靠重启进程恢复。
struct ProbePermit<'a> {
    breaker: &'a Breaker,
    /// `false` = 探测已记入滑动窗口，名额算用掉了，`Drop` 不再归还。
    armed: bool,
}

impl ProbePermit<'_> {
    /// 探测已按成功/失败记入窗口 —— 撤销归还。
    ///
    /// **必须在记录之后调用**：提前 disarm 等于回到「有借无还」。
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for ProbePermit<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut inner = self.breaker.lock();
            // `saturating_sub` **是承重的，不是防御性代码** —— 计数已经是 0 是
            // **可达**的：探测 A 借名额后挂起 → 探测 B 借名额、失败重开 → 冷却后
            // Open→HalfOpen 迁移把 `half_open_count` 清零 → A 这时被取消，本 `Drop`
            // 就减在 0 上。换回 `-` 会 debug 下 panic（attempt to subtract with
            // overflow）、release 下 wrap 成 `u32::MAX` ⇒ 永久 `ProbesExhausted`。
            // 计数为 0 时少还一个即可 —— 归还路径不得 panic。
            inner.half_open_count = inner.half_open_count.saturating_sub(1);
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BreakerError<E> {
    #[error("circuit breaker is open")]
    Open,
    #[error("circuit breaker: too many probes")]
    ProbesExhausted,
    #[error(transparent)]
    Inner(E),
}

#[cfg(test)]
mod tests;
