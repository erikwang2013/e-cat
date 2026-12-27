// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use async_trait::async_trait;
use ecat_registry::{Registration, Registry, RegistryError, ServiceInfo};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinHandle;

const REQUEST_TIMEOUT_SECS: u64 = 10;

#[derive(Clone)]
pub struct EtcdRegistry {
    client: reqwest::Client,
    endpoints: Vec<String>,
    prefix: String,
    lease_ttl: u64,
    keepalives: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl EtcdRegistry {
    pub fn new(endpoints: Vec<String>, prefix: impl Into<String>) -> Self {
        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(REQUEST_TIMEOUT_SECS))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("static reqwest client config"),
            endpoints,
            prefix: prefix.into(),
            lease_ttl: 30,
            keepalives: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn lease_ttl(mut self, ttl: u64) -> Self {
        self.lease_ttl = ttl;
        self
    }

    fn targets(&self) -> Vec<String> {
        if self.endpoints.is_empty() {
            vec!["http://127.0.0.1:2379".to_string()]
        } else {
            self.endpoints
                .iter()
                .map(|e| e.trim_end_matches('/').to_string())
                .collect()
        }
    }

    /// 依次尝试各 endpoint；传输失败换下一个，HTTP 非 2xx 直接把 etcd 错误体
    /// 作为 RegistryError 返回。
    async fn post_json(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<serde_json::Value, RegistryError> {
        let mut last_err = None;
        for base in self.targets() {
            let url = format!("{base}{path}");
            let resp = match self.client.post(&url).json(body).send().await {
                Ok(resp) => resp,
                Err(e) => {
                    last_err = Some(format!("etcd {path}: {e}"));
                    continue;
                }
            };
            let status = resp.status();
            let text = match resp.text().await {
                Ok(text) => text,
                Err(e) => {
                    last_err = Some(format!("etcd {path}: {e}"));
                    continue;
                }
            };
            if !status.is_success() {
                return Err(RegistryError::Other(format!(
                    "etcd {path} failed: {status}: {text}"
                )));
            }
            if text.trim().is_empty() {
                return Ok(serde_json::Value::Null);
            }
            return serde_json::from_str(&text)
                .map_err(|e| RegistryError::Other(format!("etcd {path} parse: {e}")));
        }
        Err(RegistryError::Other(
            last_err.unwrap_or_else(|| "etcd: no endpoints configured".into()),
        ))
    }

    async fn create_lease(&self, ttl: u64) -> Result<i64, RegistryError> {
        let body = self
            .post_json(
                "/v3/lease/grant",
                &serde_json::json!({"TTL": ttl.to_string()}),
            )
            .await?;
        body.get("ID")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| RegistryError::Other("no lease ID".into()))
    }

    async fn range_services(&self, prefix: &str) -> Result<Vec<ServiceInfo>, RegistryError> {
        let result = self
            .post_json(
                "/v3/kv/range",
                &serde_json::json!({
                    "key": b64(prefix),
                    "range_end": b64(&prefix_end(prefix)),
                }),
            )
            .await?;
        let mut services = Vec::new();
        if let Some(kvs) = result.get("kvs").and_then(|v| v.as_array()) {
            for kv in kvs {
                if let Some(v) = kv.get("value").and_then(|v| v.as_str())
                    && let Ok(svc) = decode_b64_str(v).and_then(|s| {
                        serde_json::from_str::<ServiceInfo>(&s).map_err(|e| e.to_string())
                    })
                {
                    services.push(svc);
                }
            }
        }
        Ok(services)
    }

    /// 后台任务周期调用 lease keepalive，防止注册的租约过期被 etcd 回收。
    /// 任务句柄按实例 id 保存，deregister 时 abort。
    fn spawn_keepalive(&self, id: &str, lease_id: i64) {
        let bases = self.targets();
        let client = self.client.clone();
        let interval_secs = (self.lease_ttl / 3).max(1);
        let handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // interval 首个 tick 立即触发，先消耗掉，避免注册后立刻续约
            interval.tick().await;
            let body = serde_json::json!({"ID": lease_id.to_string()});
            loop {
                interval.tick().await;
                let mut ok = false;
                for base in &bases {
                    let url = format!("{base}/v3/lease/keepalive");
                    match client.post(&url).json(&body).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            ok = true;
                            break;
                        }
                        Ok(resp) => {
                            tracing::warn!(status = %resp.status(), lease_id, "etcd lease keepalive rejected")
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, lease_id, "etcd lease keepalive failed")
                        }
                    }
                }
                if !ok {
                    tracing::warn!(lease_id, "etcd lease keepalive failed on all endpoints");
                }
            }
        });
        if let Some(old) = self
            .keepalives
            .lock()
            .unwrap()
            .insert(id.to_string(), handle)
        {
            old.abort();
        }
    }
}

#[async_trait]
impl Registry for EtcdRegistry {
    async fn register(&self, service: ServiceInfo) -> Result<Registration, RegistryError> {
        let instance = uuid::Uuid::new_v4().to_string();
        // 实例级 id：同一服务的多个副本互不覆盖 keepalive，deregister 也只删自身键。
        let id = format!("{}/{}", service.name, instance);
        let lease_id = self.create_lease(self.lease_ttl).await?;
        let key = format!("/ecat/services/{}/{}/{instance}", self.prefix, service.name);
        let value = serde_json::to_string(&service)
            .map_err(|e| RegistryError::Other(format!("serialize: {e}")))?;
        let body = serde_json::json!({
            "key": b64(&key),
            "value": b64(&value),
            "lease": lease_id.to_string(),
        });
        self.post_json("/v3/kv/put", &body).await?;
        self.spawn_keepalive(&id, lease_id);
        Ok(Registration::new(id, service, Arc::new(self.clone())))
    }

    async fn deregister(&self, id: &str) -> Result<(), RegistryError> {
        if let Some(handle) = self.keepalives.lock().unwrap().remove(id) {
            handle.abort();
        }
        // 精确删除本实例键（不带 range_end），不影响同一服务的其他副本。
        let key = format!("/ecat/services/{}/{id}", self.prefix);
        self.post_json("/v3/kv/deleterange", &serde_json::json!({"key": b64(&key)}))
            .await?;
        Ok(())
    }

    async fn discover(&self, name: &str) -> Result<Vec<ServiceInfo>, RegistryError> {
        let prefix = format!("/ecat/services/{}/{name}/", self.prefix);
        self.range_services(&prefix).await
    }

    async fn list_services(&self) -> Result<Vec<String>, RegistryError> {
        let prefix = format!("/ecat/services/{}/", self.prefix);
        let mut names: Vec<String> = self
            .range_services(&prefix)
            .await?
            .into_iter()
            .map(|s| s.name)
            .collect();
        names.sort();
        names.dedup();
        Ok(names)
    }
}

fn prefix_end(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    for i in (0..bytes.len()).rev() {
        if bytes[i] < 0xff {
            bytes[i] += 1;
            bytes.truncate(i + 1);
            return String::from_utf8_lossy(&bytes).into_owned();
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

use base64::Engine;

fn b64(s: &str) -> String {
    base64::engine::general_purpose::STANDARD.encode(s.as_bytes())
}

fn decode_b64_str(s: &str) -> Result<String, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(s)
        .map_err(|e| format!("base64: {e}"))?;
    String::from_utf8(bytes).map_err(|e| format!("utf8: {e}"))
}

#[cfg(test)]
mod tests;
