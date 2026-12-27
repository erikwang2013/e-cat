// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use base64::Engine as _;
use ecat_config::ConfigError;
/// 重新导出，便于只依赖本 crate 的调用方（如分片拓扑源）调用 `load`。
pub use ecat_config::ConfigSource;
use std::collections::HashMap;
use std::time::Duration;

#[cfg(feature = "etcd")]
mod etcd;
#[cfg(feature = "etcd")]
pub use etcd::EtcdConfigSource;

/// 阻塞查询 wait 参数：服务端最长持有连接等待变更的时长。
const CONSUL_BLOCK_WAIT: &str = "5m";
/// 请求超时秒数：须大于 wait（300s），预留 30s 余量。
const REQUEST_TIMEOUT_SECS: u64 = 330;
/// watch 出错后的重试间隔秒数。
const WATCH_RETRY_DELAY_SECS: u64 = 1;
/// watch mpsc channel 容量。
const WATCH_CHANNEL_CAPACITY: usize = 8;

#[derive(Clone)]
pub struct ConsulConfigSource {
    client: reqwest::Client,
    base_url: String,
    prefix: String,
    token: Option<String>,
}

impl ConsulConfigSource {
    pub fn new(base_url: impl Into<String>, prefix: impl Into<String>) -> Self {
        Self {
            client: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("static reqwest client config"),
            base_url: base_url.into(),
            prefix: prefix.into(),
            token: None,
        }
    }

    pub fn token(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// 拉取 KV。index 为 Some 时使用 Consul 阻塞查询（index + wait=5m），
    /// 返回 (配置 map, 新 X-Consul-Index)。
    async fn fetch(
        &self,
        index: Option<&str>,
    ) -> Result<(HashMap<String, serde_json::Value>, Option<String>), ConfigError> {
        validate_token_transport(&self.base_url, self.token.is_some())?;
        let url = format!("{}/v1/kv/{}", self.base_url, self.prefix);
        let mut builder = self.client.get(&url).query(&[("recurse", "true")]);
        if let Some(idx) = index {
            builder = builder.query(&[("index", idx), ("wait", CONSUL_BLOCK_WAIT)]);
        }
        builder = builder.timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS));
        if let Some(ref token) = self.token {
            builder = builder.header("X-Consul-Token", token);
        }

        let resp = builder
            .send()
            .await
            .map_err(|e| ConfigError::Other(format!("consul kv: {e}")))?;

        let status = resp.status();
        let new_index = resp
            .headers()
            .get("x-consul-index")
            .and_then(|h| h.to_str().ok())
            .map(str::to_string);
        if status == reqwest::StatusCode::NOT_FOUND {
            // 前缀下所有 key 被删除时 Consul 返回 404：视为空配置并继续推送，
            // 否则 watch 会一直重试旧 index，服务保留过期拓扑。
            return Ok((HashMap::new(), new_index));
        }
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(ConfigError::Other(format!("consul kv failed: {body}")));
        }

        // 阻塞查询响应必须携带 X-Consul-Index；缺失时视为错误，
        // 避免 index 恒为 Some 而 new_index 恒为 None 导致的重复推送/忙等。
        if index.is_some() && new_index.is_none() {
            return Err(ConfigError::Other(
                "consul kv: blocking query response missing X-Consul-Index".to_string(),
            ));
        }

        let entries: Vec<ConsulKvEntry> = resp
            .json()
            .await
            .map_err(|e| ConfigError::Other(format!("consul parse: {e}")))?;

        let mut map = HashMap::new();
        for entry in entries {
            let Some(relative) = strip_key_prefix(&entry.key, &self.prefix) else {
                continue;
            };
            let key = relative.trim_matches('/').replace('/', ".");
            if let Some(decoded) = entry.decoded_value() {
                if let Ok(v) = serde_json::from_str(&decoded) {
                    map.insert(key, v);
                } else {
                    map.insert(key, serde_json::Value::String(decoded));
                }
            }
        }

        Ok((map, new_index))
    }

    /// 启动 Consul 阻塞查询 watch，配置变更通过 mpsc channel 推送。
    /// receiver 被 drop 后后台任务自动退出。
    pub fn watch(
        &self,
    ) -> tokio::sync::mpsc::Receiver<Result<HashMap<String, serde_json::Value>, ConfigError>> {
        let (tx, rx) = tokio::sync::mpsc::channel(WATCH_CHANNEL_CAPACITY);
        let source = self.clone();
        tokio::spawn(async move {
            let mut index: Option<String> = None;
            loop {
                match source.fetch(index.as_deref()).await {
                    Ok((map, new_index)) => {
                        // 首帧（index=None）强制推送：兼容缺失 X-Consul-Index 的服务器，
                        // 否则 None != None 恒为 false 会丢首帧。
                        if (index.as_deref() != new_index.as_deref() || index.is_none())
                            && tx.send(Ok(map)).await.is_err()
                        {
                            break; // receiver dropped
                        }
                        index = new_index;
                        // 服务器不发送 X-Consul-Index 时无法做阻塞查询：fetch 立即返回
                        // 且 index 恒为 None，不加退避就会高速重复推送（紧循环）。
                        if index.is_none() {
                            tokio::time::sleep(Duration::from_secs(WATCH_RETRY_DELAY_SECS)).await;
                        }
                    }
                    Err(e) => {
                        // 错误后重置 index：下一次用非阻塞查询重新同步，
                        // 避免服务端索引回退/重启时带着旧 index 永久卡住。
                        index = None;
                        if tx.send(Err(e)).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_secs(WATCH_RETRY_DELAY_SECS)).await;
                    }
                }
            }
        });
        rx
    }
}

#[async_trait]
impl ConfigSource for ConsulConfigSource {
    async fn load(&self) -> Result<HashMap<String, serde_json::Value>, ConfigError> {
        Ok(self.fetch(None).await?.0)
    }
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    host == "localhost"
        || host == "::1"
        || host
            .parse::<std::net::Ipv4Addr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// 带 token 时拒绝明文远程 http，避免凭据在链路上泄露；回环 http 允许开发用。
fn validate_token_transport(base_url: &str, has_token: bool) -> Result<(), ConfigError> {
    if !has_token {
        return Ok(());
    }
    let url = reqwest::Url::parse(base_url)
        .map_err(|e| ConfigError::Other(format!("invalid consul base_url '{base_url}': {e}")))?;
    let host = url.host_str().unwrap_or("");
    if url.scheme() != "https" && !is_loopback_host(host) {
        return Err(ConfigError::Other(format!(
            "consul token requires https (loopback http allowed for dev), got '{base_url}'"
        )));
    }
    Ok(())
}

/// 剥掉 KV 前缀并去掉边界 `/`；`app/config` 不得误匹配 `app/config2/x`。
pub(crate) fn strip_key_prefix<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    let prefix = prefix.trim_end_matches('/');
    if prefix.is_empty() {
        return Some(key.trim_start_matches('/'));
    }
    if key == prefix {
        return Some("");
    }
    key.strip_prefix(prefix)?.strip_prefix('/')
}

#[derive(Debug, serde::Deserialize)]
struct ConsulKvEntry {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "Value")]
    value: Option<String>,
}

impl ConsulKvEntry {
    fn decoded_value(&self) -> Option<String> {
        self.value.as_ref().and_then(|v| {
            base64::engine::general_purpose::STANDARD
                .decode(v)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok())
        })
    }
}

#[cfg(test)]
mod tests;
