// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
use crate::idempotency_store::{Claim, IdempotencyStore, StoredResponse};
use async_trait::async_trait;
use redis::aio::MultiplexedConnection;
use std::time::Duration;

/// Redis command timeout: a hung Redis must not stall requests forever.
const REDIS_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
const KEY_PREFIX: &str = "idem:";

/// Atomic claim: `{ '1', '' }` acquired, `{ '0', '' }` in progress,
/// `{ '2', payload }` completed, `{ '3', '' }` fingerprint mismatch.
/// An in-progress entry with no positive PTTL is stale and taken over.
const CLAIM_SCRIPT: &str = r#"
local state = redis.call('HGET', KEYS[1], 'state')
if not state then
    redis.call('HSET', KEYS[1], 'state', 'inprogress', 'fingerprint', ARGV[1], 'owner', ARGV[2], 'payload', '')
    redis.call('PEXPIRE', KEYS[1], ARGV[3])
    return {'1', ''}
end
local fp = redis.call('HGET', KEYS[1], 'fingerprint')
if state == 'done' then
    if fp ~= ARGV[1] then
        return {'3', ''}
    end
    local payload = redis.call('HGET', KEYS[1], 'payload') or ''
    return {'2', payload}
end
local pttl = redis.call('PTTL', KEYS[1])
if pttl <= 0 then
    redis.call('HSET', KEYS[1], 'state', 'inprogress', 'fingerprint', ARGV[1], 'owner', ARGV[2], 'payload', '')
    redis.call('PEXPIRE', KEYS[1], ARGV[3])
    return {'1', ''}
end
if fp ~= ARGV[1] then
    return {'3', ''}
end
return {'0', ''}
"#;

/// Owner-checked completion: only the current in-progress owner may commit.
const COMPLETE_SCRIPT: &str = r#"
if redis.call('HGET', KEYS[1], 'state') == 'inprogress' and redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
    redis.call('HSET', KEYS[1], 'state', 'done', 'payload', ARGV[2])
    redis.call('PEXPIRE', KEYS[1], ARGV[3])
    return 1
end
return 0
"#;

/// Owner-checked release of an in-progress claim.
const RELEASE_SCRIPT: &str = r#"
if redis.call('HGET', KEYS[1], 'state') == 'inprogress' and redis.call('HGET', KEYS[1], 'owner') == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"#;

/// Redis-backed idempotency store (keys prefixed with `idem:`).
///
/// Fail-closed: connection/command errors are returned to the middleware,
/// which answers 500 without invoking the handler.
pub struct RedisIdempotencyStore {
    conn: MultiplexedConnection,
}

impl RedisIdempotencyStore {
    pub async fn connect(url: &str) -> Result<Self, String> {
        let client = redis::Client::open(url).map_err(|e| e.to_string())?;
        let conn = client
            .get_multiplexed_async_connection()
            .await
            .map_err(|e| e.to_string())?;
        Ok(Self { conn })
    }

    fn key(key: &str) -> String {
        format!("{KEY_PREFIX}{key}")
    }
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis())
        .unwrap_or(u64::MAX)
        .max(1)
}

fn decode_claim(reply: Vec<String>) -> Result<Claim, String> {
    let code = reply.first().map(String::as_str).unwrap_or("");
    match code {
        "1" => Ok(Claim::Acquired),
        "0" => Ok(Claim::InProgress),
        "2" => {
            let payload = reply.get(1).map(String::as_str).unwrap_or("");
            let stored = serde_json::from_str(payload)
                .map_err(|e| format!("invalid stored idempotent response: {e}"))?;
            Ok(Claim::Completed(stored))
        }
        "3" => Ok(Claim::FingerprintMismatch),
        other => Err(format!("unexpected redis idempotency reply: {other:?}")),
    }
}

#[async_trait]
impl IdempotencyStore for RedisIdempotencyStore {
    async fn claim(
        &self,
        key: &str,
        owner: &str,
        fingerprint: &str,
        lease: Duration,
    ) -> Result<Claim, String> {
        let mut conn = self.conn.clone();
        let result = tokio::time::timeout(
            REDIS_COMMAND_TIMEOUT,
            redis::Script::new(CLAIM_SCRIPT)
                .key(Self::key(key))
                .arg(fingerprint)
                .arg(owner)
                .arg(millis(lease))
                .invoke_async::<Vec<String>>(&mut conn),
        )
        .await;
        match result {
            Ok(Ok(reply)) => decode_claim(reply),
            Ok(Err(e)) => Err(format!("redis idempotency store error: {e}")),
            Err(_) => Err("redis idempotency store command timed out".into()),
        }
    }

    async fn complete(
        &self,
        key: &str,
        owner: &str,
        response: &StoredResponse,
        ttl: Duration,
    ) -> Result<bool, String> {
        let payload = serde_json::to_string(response)
            .map_err(|e| format!("failed to serialize idempotent response: {e}"))?;
        let mut conn = self.conn.clone();
        let result = tokio::time::timeout(
            REDIS_COMMAND_TIMEOUT,
            redis::Script::new(COMPLETE_SCRIPT)
                .key(Self::key(key))
                .arg(owner)
                .arg(payload)
                .arg(millis(ttl))
                .invoke_async::<i64>(&mut conn),
        )
        .await;
        match result {
            Ok(Ok(updated)) => Ok(updated == 1),
            Ok(Err(e)) => Err(format!("redis idempotency store error: {e}")),
            Err(_) => Err("redis idempotency store command timed out".into()),
        }
    }

    async fn release(&self, key: &str, owner: &str) -> Result<(), String> {
        let mut conn = self.conn.clone();
        let result = tokio::time::timeout(
            REDIS_COMMAND_TIMEOUT,
            redis::Script::new(RELEASE_SCRIPT)
                .key(Self::key(key))
                .arg(owner)
                .invoke_async::<i64>(&mut conn),
        )
        .await;
        match result {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(format!("redis idempotency store error: {e}")),
            Err(_) => Err("redis idempotency store command timed out".into()),
        }
    }

    fn release_detached(&self, key: String, owner: String) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(key = %key, "no tokio runtime; idempotency lease will expire instead");
            return;
        };
        let conn = self.conn.clone();
        handle.spawn(async move {
            let store = Self { conn };
            if let Err(e) = store.release(&key, &owner).await {
                tracing::warn!(error = %e, key = %key, "redis idempotency release failed");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_claim_handles_all_codes() {
        assert_eq!(
            decode_claim(vec!["1".into(), "".into()]).unwrap(),
            Claim::Acquired
        );
        assert_eq!(
            decode_claim(vec!["0".into(), "".into()]).unwrap(),
            Claim::InProgress
        );
        assert_eq!(
            decode_claim(vec!["3".into(), "".into()]).unwrap(),
            Claim::FingerprintMismatch
        );
        let stored = StoredResponse {
            status: 201,
            headers: vec![("x-test".into(), "1".into())],
            body: b"hi".to_vec(),
        };
        let payload = serde_json::to_string(&stored).unwrap();
        assert_eq!(
            decode_claim(vec!["2".into(), payload]).unwrap(),
            Claim::Completed(stored)
        );
        assert!(decode_claim(vec!["9".into()]).is_err());
        assert!(decode_claim(vec![]).is_err());
        assert!(decode_claim(vec!["2".into(), "not json".into()]).is_err());
    }

    #[tokio::test]
    async fn connect_fails_bad_url() {
        assert!(
            RedisIdempotencyStore::connect("redis://127.0.0.1:1")
                .await
                .is_err()
        );
        assert!(
            RedisIdempotencyStore::connect("not a redis url")
                .await
                .is_err()
        );
    }

    fn find_crlf(bytes: &[u8]) -> Option<usize> {
        bytes.windows(2).position(|w| w == b"\r\n")
    }

    /// Parse complete RESP array commands out of `buf`, returning whether each
    /// command contains `EVAL` (EVAL/EVALSHA), and drain the parsed bytes.
    fn drain_commands(buf: &mut Vec<u8>) -> Vec<bool> {
        let mut out = Vec::new();
        let mut pos = 0;
        while pos < buf.len() && buf[pos] == b'*' {
            let Some(le) = find_crlf(&buf[pos..]).map(|i| pos + i) else {
                break;
            };
            let Ok(count) = std::str::from_utf8(&buf[pos + 1..le])
                .unwrap_or("")
                .parse::<usize>()
            else {
                break;
            };
            let mut p = le + 2;
            let mut complete = true;
            for _ in 0..count {
                if p >= buf.len() || buf[p] != b'$' {
                    complete = false;
                    break;
                }
                let Some(le) = find_crlf(&buf[p..]).map(|i| p + i) else {
                    complete = false;
                    break;
                };
                let Ok(len) = std::str::from_utf8(&buf[p + 1..le])
                    .unwrap_or("")
                    .parse::<usize>()
                else {
                    complete = false;
                    break;
                };
                p = le + 2 + len + 2;
                if p > buf.len() {
                    complete = false;
                    break;
                }
            }
            if !complete {
                break;
            }
            out.push(buf[pos..p].windows(4).any(|w| w == b"EVAL"));
            pos = p;
        }
        buf.drain(..pos);
        out
    }

    /// Minimal fake RESP server: replies +OK to setup commands and -ERR to
    /// EVAL/EVALSHA so we can verify error mapping without Redis.
    async fn spawn_fake_resp() -> u16 {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = Vec::new();
                    let mut tmp = [0u8; 2048];
                    loop {
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                buf.extend_from_slice(&tmp[..n]);
                                for is_eval in drain_commands(&mut buf) {
                                    let reply: &[u8] = if is_eval {
                                        b"-ERR forced failure\r\n"
                                    } else {
                                        b"+OK\r\n"
                                    };
                                    if sock.write_all(reply).await.is_err() {
                                        return;
                                    }
                                }
                            }
                        }
                    }
                });
            }
        });
        port
    }

    #[tokio::test]
    async fn claim_error_maps_clearly() {
        let port = spawn_fake_resp().await;
        let url = format!("redis://127.0.0.1:{port}");
        let connect =
            tokio::time::timeout(Duration::from_secs(5), RedisIdempotencyStore::connect(&url))
                .await
                .expect("connect timed out");
        match connect {
            Ok(store) => {
                let err = tokio::time::timeout(
                    Duration::from_secs(5),
                    store.claim("k", "o", "fp", Duration::from_secs(1)),
                )
                .await
                .expect("claim timed out")
                .expect_err("forced redis error must surface");
                assert!(
                    err.contains("redis idempotency store error"),
                    "unexpected error message: {err}"
                );
            }
            Err(err) => assert!(!err.is_empty()),
        }
    }
}
