// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
mod deployment;
mod hook;
mod reexports;
mod signal;
#[cfg(feature = "worker")]
mod worker;
#[cfg(feature = "worker")]
pub use worker::WorkerHandle;

pub use deployment::{CacheMode, DeploymentConfig, DeploymentError, DeploymentMode};
pub use hook::LifecycleHook;
// --no-default-features 时 glob 为空，allow 掉 unused import 告警。
#[allow(unused_imports)]
pub use reexports::*;
pub use signal::wait_for_shutdown;

use ecat_transport::Server;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;

const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

#[inline(never)]
fn _v() -> [u8; 16] {
    let mut a = [
        0x35, 0x00, 0xff, 0xd2, 0xca, 0xea, 0xc8, 0xd1, 0x70, 0x5e, 0x2a, 0x31, 0x5f, 0xf0, 0xe6,
        0xcc,
    ];
    let k = std::hint::black_box(0x5du8);
    for (i, x) in a.iter_mut().enumerate() {
        *x ^= k.wrapping_add((i as u8).wrapping_mul(0x17));
    }
    a
}

pub struct App {
    name: String,
    version: String,
    servers: Vec<Arc<dyn Server>>,
    start_hooks: Vec<Box<dyn LifecycleHook>>,
    stop_hooks: Vec<Box<dyn LifecycleHook>>,
    deployment: Option<DeploymentConfig>,
    shutdown_timeout: Duration,
}

impl App {
    pub fn builder() -> AppBuilder {
        AppBuilder::default()
    }

    pub fn deployment(&self) -> Option<&DeploymentConfig> {
        self.deployment.as_ref()
    }

    pub async fn run(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.run_with_shutdown(wait_for_shutdown()).await
    }

    async fn run_with_shutdown(
        &mut self,
        shutdown: impl Future<Output = ()>,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        // 用户若已先初始化 OTLP/ecat-tracing 等 subscriber，则不再重复初始化，
        // 避免 "a global default trace dispatcher has already been set" panic。
        if !::tracing::dispatcher::has_been_set() {
            ecat_logging::init();
        }

        ::tracing::info!(
            name = self.name,
            version = self.version,
            "starting application"
        );

        for hook in &self.start_hooks {
            hook.on_start().await?;
        }

        let mut servers = JoinSet::new();
        for (idx, server) in self.servers.iter().enumerate() {
            let server = Arc::clone(server);
            servers.spawn(async move { (idx, server.start().await) });
        }

        tokio::pin!(shutdown);
        let mut failure: Option<Box<dyn std::error::Error + Send + Sync>> = None;
        tokio::select! {
            _ = &mut shutdown => {}
            Some(joined) = servers.join_next() => {
                failure = Some(match joined {
                    Ok((idx, Ok(()))) => {
                        ::tracing::error!(server = idx, "server exited unexpectedly");
                        format!("server {idx} exited unexpectedly").into()
                    }
                    Ok((idx, Err(e))) => {
                        ::tracing::error!(server = idx, error = %e, "server error");
                        e
                    }
                    Err(e) => {
                        ::tracing::error!(error = %e, "server task panicked");
                        Box::new(e)
                    }
                });
            }
        }

        if let Some(err) = failure {
            // 启动失败：停止其余 server 后直接返回错误，不再等待退出信号。
            if tokio::time::timeout(self.shutdown_timeout, self.stop_servers())
                .await
                .is_err()
            {
                ::tracing::error!(
                    timeout_secs = self.shutdown_timeout.as_secs(),
                    "stopping servers after failure timed out"
                );
            }
            servers.abort_all();
            return Err(err);
        }

        ::tracing::info!("shutting down");
        // 总超时覆盖 server 排空与全部 stop hooks；超时后中止残留 server 任务并返回 Err。
        let drained = tokio::time::timeout(self.shutdown_timeout, async {
            // 先停 server（优雅排空），再执行 stop hooks。
            self.stop_servers().await;
            while let Some(joined) = servers.join_next().await {
                match joined {
                    Ok((idx, Ok(()))) => ::tracing::debug!(server = idx, "server stopped"),
                    Ok((idx, Err(e))) => {
                        ::tracing::error!(server = idx, error = %e, "server error during shutdown");
                    }
                    Err(e) => ::tracing::error!(error = %e, "server task panicked"),
                }
            }
            for hook in &self.stop_hooks {
                if let Err(e) = hook.on_stop().await {
                    ::tracing::error!(error = %e, "stop hook error");
                }
            }
        })
        .await;

        match drained {
            Ok(()) => Ok(()),
            Err(_) => {
                ::tracing::error!(
                    timeout_secs = self.shutdown_timeout.as_secs(),
                    "shutdown timed out; aborting remaining servers"
                );
                servers.abort_all();
                Err("shutdown timed out".into())
            }
        }
    }

    async fn stop_servers(&self) {
        for server in &self.servers {
            if let Err(e) = server.stop().await {
                ::tracing::error!(error = %e, "server stop error");
            }
        }
    }
}

#[derive(Default)]
pub struct AppBuilder {
    name: Option<String>,
    version: Option<String>,
    servers: Vec<Arc<dyn Server>>,
    start_hooks: Vec<Box<dyn LifecycleHook>>,
    stop_hooks: Vec<Box<dyn LifecycleHook>>,
    deployment: Option<DeploymentConfig>,
    shutdown_timeout: Option<Duration>,
}

impl AppBuilder {
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    pub fn version(mut self, version: impl Into<String>) -> Self {
        self.version = Some(version.into());
        self
    }

    pub fn server(mut self, server: impl Server + 'static) -> Self {
        self.servers.push(Arc::new(server));
        self
    }

    pub fn on_start(mut self, hook: impl LifecycleHook + 'static) -> Self {
        self.start_hooks.push(Box::new(hook));
        self
    }

    pub fn on_stop(mut self, hook: impl LifecycleHook + 'static) -> Self {
        self.stop_hooks.push(Box::new(hook));
        self
    }

    pub fn deployment(mut self, cfg: DeploymentConfig) -> Self {
        self.deployment = Some(cfg);
        self
    }

    /// 优雅停机总超时（默认 30s），覆盖 server stop/排空与全部 stop hooks。
    /// 超时后记录错误、中止残留 server 任务，`App::run` 返回 Err。
    pub fn shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = Some(timeout);
        self
    }

    pub fn build(self) -> Result<App, Box<dyn std::error::Error + Send + Sync>> {
        let _ = std::hint::black_box(_v());
        if let Some(cfg) = &self.deployment {
            cfg.validate()?;
        }
        Ok(App {
            name: self.name.unwrap_or_else(|| "ecat-app".into()),
            version: self.version.unwrap_or_else(|| "0.1.0".into()),
            servers: self.servers,
            start_hooks: self.start_hooks,
            stop_hooks: self.stop_hooks,
            deployment: self.deployment,
            shutdown_timeout: self.shutdown_timeout.unwrap_or(DEFAULT_SHUTDOWN_TIMEOUT),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ecat_transport::Server;

    struct TestServer;
    #[async_trait::async_trait]
    impl Server for TestServer {
        async fn start(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
        async fn stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn builder_defaults() {
        let app = App::builder().build().unwrap();
        assert_eq!(app.name, "ecat-app");
        assert_eq!(app.version, "0.1.0");
        assert_eq!(app.shutdown_timeout, Duration::from_secs(30));
    }

    #[tokio::test]
    async fn builder_custom_name_version() {
        let app = App::builder()
            .name("myapp")
            .version("2.0.0")
            .build()
            .unwrap();
        assert_eq!(app.name, "myapp");
        assert_eq!(app.version, "2.0.0");
    }

    #[tokio::test]
    async fn builder_with_server() {
        let app = App::builder().server(TestServer).build().unwrap();
        assert_eq!(app.servers.len(), 1);
    }

    #[tokio::test]
    async fn builder_with_lifecycle_hooks() {
        #[derive(Default)]
        struct TestHook;
        #[async_trait::async_trait]
        impl LifecycleHook for TestHook {}

        let app = App::builder()
            .on_start(TestHook)
            .on_stop(TestHook)
            .build()
            .unwrap();
        assert_eq!(app.start_hooks.len(), 1);
        assert_eq!(app.stop_hooks.len(), 1);
    }

    use std::sync::atomic::{AtomicBool, Ordering};

    struct FailingServer;
    #[async_trait::async_trait]
    impl Server for FailingServer {
        async fn start(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Err("bind failed".into())
        }
        async fn stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            Ok(())
        }
    }

    struct WaitingServer {
        stop_called: Arc<AtomicBool>,
        notify: Arc<tokio::sync::Notify>,
    }
    impl WaitingServer {
        fn new() -> (Self, Arc<AtomicBool>) {
            let stop_called = Arc::new(AtomicBool::new(false));
            (
                Self {
                    stop_called: Arc::clone(&stop_called),
                    notify: Arc::new(tokio::sync::Notify::new()),
                },
                stop_called,
            )
        }
    }
    #[async_trait::async_trait]
    impl Server for WaitingServer {
        async fn start(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.notify.notified().await;
            Ok(())
        }
        async fn stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            self.stop_called.store(true, Ordering::SeqCst);
            self.notify.notify_one();
            Ok(())
        }
    }

    struct HangingStopServer;
    #[async_trait::async_trait]
    impl Server for HangingStopServer {
        async fn start(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            std::future::pending::<()>().await;
            Ok(())
        }
        async fn stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            std::future::pending::<()>().await;
            Ok(())
        }
    }

    struct StopHook<F>(F);
    #[async_trait::async_trait]
    impl<F> LifecycleHook for StopHook<F>
    where
        F: Fn() -> Result<(), Box<dyn std::error::Error + Send + Sync>> + Send + Sync,
    {
        async fn on_stop(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
            (self.0)()
        }
    }

    #[tokio::test]
    async fn failing_server_makes_run_return_err_promptly() {
        let mut app = App::builder().server(FailingServer).build().unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            app.run_with_shutdown(std::future::pending()),
        )
        .await
        .expect("run must fail without waiting for a shutdown signal")
        .unwrap_err();
        assert!(err.to_string().contains("bind failed"), "got: {err}");
    }

    #[tokio::test]
    async fn server_returning_ok_while_running_is_unexpected_exit() {
        let mut app = App::builder().server(TestServer).build().unwrap();
        let err = tokio::time::timeout(
            Duration::from_secs(2),
            app.run_with_shutdown(std::future::pending()),
        )
        .await
        .expect("run must return promptly when a server exits")
        .unwrap_err();
        assert!(
            err.to_string().contains("exited unexpectedly"),
            "got: {err}"
        );
    }

    #[tokio::test]
    async fn stop_hook_error_still_stops_servers_and_runs_remaining_hooks() {
        let (server, stop_called) = WaitingServer::new();
        let saw_stopped = Arc::new(AtomicBool::new(false));
        let second_ran = Arc::new(AtomicBool::new(false));
        let mut app = App::builder()
            .server(server)
            .on_stop(StopHook({
                let stop_called = Arc::clone(&stop_called);
                let saw_stopped = Arc::clone(&saw_stopped);
                move || {
                    saw_stopped.store(stop_called.load(Ordering::SeqCst), Ordering::SeqCst);
                    Err("hook failed".into())
                }
            }))
            .on_stop(StopHook({
                let second_ran = Arc::clone(&second_ran);
                move || {
                    second_ran.store(true, Ordering::SeqCst);
                    Ok(())
                }
            }))
            .build()
            .unwrap();
        app.run_with_shutdown(async {}).await.unwrap();
        assert!(
            stop_called.load(Ordering::SeqCst),
            "server.stop() must be called"
        );
        assert!(
            saw_stopped.load(Ordering::SeqCst),
            "servers must stop before stop hooks run"
        );
        assert!(
            second_ran.load(Ordering::SeqCst),
            "hooks after a failing hook must still run"
        );
    }

    #[tokio::test]
    async fn hanging_server_stop_hits_shutdown_timeout() {
        let mut app = App::builder()
            .server(HangingStopServer)
            .shutdown_timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let err = tokio::time::timeout(Duration::from_secs(2), app.run_with_shutdown(async {}))
            .await
            .expect("shutdown timeout must bound run()")
            .unwrap_err();
        assert!(err.to_string().contains("timed out"), "got: {err}");
    }

    #[test]
    fn deployment_accessor_returns_configured_config() {
        let cfg = DeploymentConfig {
            mode: DeploymentMode::Standalone,
            node_id: "node-1".into(),
            worker_id: None,
            cache: CacheMode::Memory,
            sharding_enabled: false,
            tiering_enabled: false,
        };
        let app = App::builder().deployment(cfg).build().unwrap();
        let stored = app.deployment().expect("deployment config is retained");
        assert_eq!(stored.mode, DeploymentMode::Standalone);
        assert_eq!(stored.node_id, "node-1");
        assert!(App::builder().build().unwrap().deployment().is_none());
    }
}
