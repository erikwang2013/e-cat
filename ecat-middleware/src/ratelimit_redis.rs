// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use super::ratelimit::RateLimitStore;
use async_trait::async_trait;
use redis::aio::MultiplexedConnection;
use std::time::Duration;

/// Redis 命令超时：Redis 挂起时不能让请求无限等待。
const REDIS_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);

/// Redis-backed fixed-window rate limit store (keys prefixed with `rl:`).
pub struct RedisRateLimitStore {
    conn: MultiplexedConnection,
}

impl RedisRateLimitStore {
    pub async fn connect(url: &str) -> Result<Self, String> {
        let client = redis::Client::open(url).map_err(|e| e.to_string())?;
        let conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| e.to_string())?;
        Ok(Self { conn })
    }
}

/// Atomic fixed-window increment: INCR, and on the first request set the
/// window TTL in milliseconds (PEXPIRE; ms >= 1 so sub-second windows work).
/// If PEXPIRE fails (e.g. wrong key type), the key is deleted so a later
/// successful request can restart the window instead of leaving a permanent
/// key that would block the client forever.
const INCR_SCRIPT: &str = r#"
local c = redis.call('INCR', KEYS[1])
if c == 1 then
    local ok, err = pcall(redis.call, 'PEXPIRE', KEYS[1], ARGV[1])
    if not ok then
        redis.call('DEL', KEYS[1])
    end
end
return c
"#;

#[async_trait]
impl RateLimitStore for RedisRateLimitStore {
    async fn check(&self, key: &str, max: u32, window: Duration) -> Result<(), String> {
        let mut conn = self.conn.clone();
        let rkey = format!("rl:{key}");
        let window_ms = u64::try_from(window.as_millis()).unwrap_or(u64::MAX).max(1);
        let script = redis::Script::new(INCR_SCRIPT);
        // Fail-open: if Redis is unreachable/times out we cannot rate limit,
        // so allow the request and log — an outage must not lock every client out.
        let result = tokio::time::timeout(
            REDIS_COMMAND_TIMEOUT,
            script
                .key(&rkey)
                .arg(window_ms)
                .invoke_async::<i64>(&mut conn),
        )
        .await;
        let count: i64 = match result {
            Ok(Ok(c)) => c,
            Ok(Err(e)) => {
                tracing::warn!(
                    error = %e,
                    "redis rate-limit store unavailable; allowing request (fail-open)"
                );
                return Ok(());
            }
            Err(_) => {
                tracing::warn!("redis rate-limit command timed out; allowing request (fail-open)");
                return Ok(());
            }
        };
        if count > i64::from(max) {
            Err("rate limit exceeded".into())
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn connect_fails_bad_url() {
        let result = RedisRateLimitStore::connect("redis://nonexistent:9999").await;
        assert!(result.is_err());
    }
}
