// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! release 必须检查 Lua 脚本返回值：token 不匹配/锁不在时不能假装成功。
use super::super::*;
use super::drain_commands;

/// 假 Redis：握手/其它命令回 +OK，EVALSHA 固定返回给定整数应答。
async fn spawn_evalsha_redis(reply: &'static str) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    let Ok(n) = tokio::io::AsyncReadExt::read(&mut sock, &mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    for cmd in drain_commands(&mut buf) {
                        let response = if cmd == "EVALSHA" { reply } else { "+OK\r\n" };
                        if tokio::io::AsyncWriteExt::write_all(&mut sock, response.as_bytes())
                            .await
                            .is_err()
                        {
                            return;
                        }
                        if tokio::io::AsyncWriteExt::flush(&mut sock).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    format!("redis://{addr}")
}

#[tokio::test]
async fn release_errors_when_script_reports_token_mismatch() {
    let url = spawn_evalsha_redis(":0\r\n").await;
    let lock = RedisLock::connect(&url).await.unwrap();
    let err = lock.release("job", "wrong-token").await.unwrap_err();
    assert!(err.to_string().contains("token mismatch"), "{err}");
}

#[tokio::test]
async fn release_succeeds_when_script_deletes_lock() {
    let url = spawn_evalsha_redis(":1\r\n").await;
    let lock = RedisLock::connect(&url).await.unwrap();
    lock.release("job", "right-token").await.unwrap();
}
