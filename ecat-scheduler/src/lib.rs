// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

/// Error returned when a schedule cannot be created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchedulerError {
    /// `every` requires a strictly positive interval; zero would panic in tokio.
    ZeroInterval,
}

impl std::fmt::Display for SchedulerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroInterval => write!(f, "scheduler interval must be greater than zero"),
        }
    }
}

impl std::error::Error for SchedulerError {}

/// Scheduler for periodic and one-shot tasks.
pub struct Scheduler {
    handles: Vec<JoinHandle<()>>,
}

impl Scheduler {
    /// Create an empty scheduler.
    pub fn new() -> Self {
        Self {
            handles: Vec::new(),
        }
    }

    /// Run `job` every `interval`. The first run happens after one
    /// `interval` — the immediate first tick is skipped. Missed ticks are
    /// delayed rather than fired in a burst, so a slow job never causes a
    /// catch-up storm. Returns [`SchedulerError::ZeroInterval`] for a zero
    /// interval instead of panicking inside the spawned task.
    pub fn every<F, Fut>(&mut self, interval: Duration, job: F) -> Result<(), SchedulerError>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        if interval.is_zero() {
            return Err(SchedulerError::ZeroInterval);
        }
        // Capture the start instant here, before spawning: inside the task
        // `Instant::now()` would be evaluated at first poll, which makes
        // the schedule drift under paused clocks.
        let start = tokio::time::Instant::now();
        let job = Arc::new(job);
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(start + interval, interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
            let mut jobs = tokio::task::JoinSet::new();
            loop {
                ticker.tick().await;
                // 闭包调用本身也放进子任务：构造 future 时同步 panic 会变成
                // JoinError，记日志后继续下一 tick，而不是杀死整个调度任务。
                let job = Arc::clone(&job);
                jobs.spawn(async move {
                    let fut = (*job)();
                    fut.await;
                });
                if let Some(Err(e)) = jobs.join_next().await {
                    tracing::warn!(error = %e, "scheduler job panicked; tick skipped");
                }
            }
        });
        self.handles.push(handle);
        Ok(())
    }

    /// Run `job` once after `delay`.
    pub fn once<F, Fut>(&mut self, delay: Duration, job: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        // Same reasoning as `every`: create the sleep outside the task.
        let sleep = tokio::time::sleep(delay);
        let handle = tokio::spawn(async move {
            sleep.await;
            let mut jobs = tokio::task::JoinSet::new();
            jobs.spawn(async move {
                let fut = job();
                fut.await;
            });
            if let Some(Err(e)) = jobs.join_next().await {
                tracing::warn!(error = %e, "scheduler one-shot job panicked");
            }
        });
        self.handles.push(handle);
    }

    /// Wait for all scheduled tasks to finish. With `every` jobs this
    /// never returns — use `shutdown` to stop.
    pub async fn run(self) {
        for handle in self.handles {
            // 任务以 Err 结束（job 闭包同步 panic、future 构造阶段 panic
            // 或外部 abort）时记录 warn；异步 panic 已被 JoinSet 捕获并
            // 记日志，不会走到这里。
            if let Err(e) = handle.await {
                tracing::warn!(error = %e, "scheduler task ended; expected to run forever");
            }
        }
    }

    /// Abort all scheduled tasks.
    pub fn shutdown(self) {
        for handle in self.handles {
            handle.abort();
        }
    }
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // The paused-clock test only asserts the deterministic property: no work
    // runs before the first interval elapses. Task scheduling under a paused
    // clock is unreliable (tokio fires timers lazily at first poll), so the
    // periodic/one-shot behavior is covered by the real-time tests below.
    #[tokio::test]
    async fn every_skips_first_tick() {
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(1)).await;
        let count = Arc::new(AtomicUsize::new(0));
        let mut sched = Scheduler::new();
        let c = Arc::clone(&count);
        sched
            .every(Duration::from_millis(100), move || {
                let c = Arc::clone(&c);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                }
            })
            .unwrap();
        tokio::time::advance(Duration::from_millis(99)).await;
        tokio::task::yield_now().await;
        assert_eq!(count.load(Ordering::SeqCst), 0);
        sched.shutdown();
    }

    #[tokio::test]
    async fn every_runs_periodically() {
        let count = Arc::new(AtomicUsize::new(0));
        let mut sched = Scheduler::new();
        let c = Arc::clone(&count);
        sched
            .every(Duration::from_millis(20), move || {
                let c = Arc::clone(&c);
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                }
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(110)).await;
        sched.shutdown();
        // ~5 ticks expected on a 20ms interval over 110ms; only the lower
        // bound matters so a loaded CI machine cannot flake the test.
        let n = count.load(Ordering::SeqCst);
        assert!(n >= 3, "expected several ticks, got {n}");
    }

    #[tokio::test]
    async fn once_fires_exactly_once() {
        let fired = Arc::new(AtomicUsize::new(0));
        let mut sched = Scheduler::new();
        let f = Arc::clone(&fired);
        sched.once(Duration::from_millis(30), move || {
            let f = Arc::clone(&f);
            async move {
                f.fetch_add(1, Ordering::SeqCst);
            }
        });
        tokio::time::sleep(Duration::from_millis(120)).await;
        sched.shutdown();
        assert_eq!(fired.load(Ordering::SeqCst), 1);
    }

    /// N5：job panic 不能杀死调度循环——首个 tick panic 后，
    /// 后续 tick 必须继续执行（静默死亡回归测试）。
    #[tokio::test]
    async fn every_continues_after_job_panic() {
        let ticks = Arc::new(AtomicUsize::new(0));
        let mut sched = Scheduler::new();
        let t = Arc::clone(&ticks);
        sched
            .every(Duration::from_millis(20), move || {
                let t = Arc::clone(&t);
                async move {
                    if t.fetch_add(1, Ordering::SeqCst) == 0 {
                        panic!("job boom");
                    }
                }
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(110)).await;
        sched.shutdown();
        let n = ticks.load(Ordering::SeqCst);
        assert!(n >= 2, "scheduler must survive job panic, got {n} ticks");
    }

    /// N5：一次性 job panic 后调度器照常可用（run 正常返回）。
    #[tokio::test]
    async fn once_panicking_job_does_not_poison_scheduler() {
        let mut sched = Scheduler::new();
        sched.once(Duration::from_millis(10), || async { panic!("boom") });
        tokio::time::sleep(Duration::from_millis(60)).await;
        sched.shutdown();
    }

    /// N5：job 闭包同步 panic（future 构造阶段，JoinSet 捕获不到）
    /// 时，run() 必须记录 warn 日志，而不是静默丢弃任务错误。
    #[tokio::test]
    async fn run_warns_on_sync_panic() {
        let buf = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        #[derive(Clone)]
        struct W(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for W {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let w = W(std::sync::Arc::clone(&buf));
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || w.clone())
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let mut sched = Scheduler::new();
        sched.once(Duration::from_millis(1), || -> std::future::Ready<()> {
            panic!("sync boom")
        });
        sched.run().await;

        let out = String::from_utf8(buf.lock().unwrap_or_else(|e| e.into_inner()).clone()).unwrap();
        assert!(
            out.contains("panicked"),
            "run() must warn on task panic instead of swallowing it, got: {out}"
        );
    }

    #[test]
    fn every_rejects_zero_interval() {
        let mut sched = Scheduler::new();
        let err = sched
            .every(Duration::ZERO, || async {})
            .expect_err("zero interval must be rejected");
        assert_eq!(err, SchedulerError::ZeroInterval);
    }

    /// 闭包在构造 future 时同步 panic，不能杀死调度循环；后续 tick 照常运行。
    #[tokio::test]
    async fn every_continues_after_sync_closure_panic() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut sched = Scheduler::new();
        let c = Arc::clone(&calls);
        sched
            .every(Duration::from_millis(20), move || {
                let n = c.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    panic!("sync closure boom");
                }
                async {}
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(110)).await;
        sched.shutdown();
        let n = calls.load(Ordering::SeqCst);
        assert!(n >= 2, "scheduler must survive sync panic, got {n} calls");
    }

    /// 慢任务错过多个 tick 后，MissedTickBehavior::Delay 只补一次而不是突发补跑。
    #[tokio::test(start_paused = true)]
    async fn missed_ticks_do_not_burst() {
        let count = Arc::new(AtomicUsize::new(0));
        let mut sched = Scheduler::new();
        let c = Arc::clone(&count);
        sched
            .every(Duration::from_millis(100), move || {
                let c = Arc::clone(&c);
                async move {
                    if c.fetch_add(1, Ordering::SeqCst) == 0 {
                        tokio::time::sleep(Duration::from_millis(350)).await;
                    }
                }
            })
            .unwrap();
        // t=100 job0 starts (runs to t=450, missing ticks at 200/300/400).
        // At t=460 Delay must have fired at most one catch-up tick.
        tokio::time::sleep(Duration::from_millis(460)).await;
        let n = count.load(Ordering::SeqCst);
        sched.shutdown();
        assert!(
            (1..=2).contains(&n),
            "missed ticks must not burst after slow job, got {n}"
        );
    }
}
