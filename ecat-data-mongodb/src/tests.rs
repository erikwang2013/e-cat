// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
mod resilience;

use super::*;

fn cfg_with_tls(tls: TlsClientConfig) -> MongoConfig {
    MongoConfig {
        url: "mongodb://localhost:27017".into(),
        database: "app".into(),
        tls: Some(tls),
        query_timeout_secs: None,
        breaker: None,
        max_pool_size: None,
        min_pool_size: None,
    }
}

#[test]
fn config_deserializes() {
    let cfg: MongoConfig = serde_json::from_value(serde_json::json!({
        "url": "mongodb://localhost:27017",
        "database": "app",
    }))
    .unwrap();
    assert_eq!(cfg.database, "app");
}

#[tokio::test]
async fn from_config_rejects_bad_uri() {
    let result = MongoClient::from_config(MongoConfig {
        url: "not-a-valid-uri".into(),
        database: "app".into(),
        tls: None,
        query_timeout_secs: None,
        breaker: None,
        max_pool_size: None,
        min_pool_size: None,
    })
    .await;
    assert!(result.is_err());
}

#[test]
fn config_missing_url_or_database_is_error() {
    assert!(serde_json::from_str::<MongoConfig>(r#"{"database":"app"}"#).is_err());
    assert!(serde_json::from_str::<MongoConfig>(r#"{"url":"mongodb://localhost:27017"}"#).is_err());
}

/// serde_json i64 → bson i64 → serde_json 的全程保真：超过 f64 精确表示
/// 范围的整数不得被 float 转换截断（如 ObjectId 式大 id / 时间戳）。
#[test]
fn bson_roundtrip_preserves_large_i64_precision() {
    let v: Value = serde_json::json!({"big": 9_007_199_254_740_993_i64});
    let doc = bson::to_document(&v).unwrap();
    let back: Value = serde_json::to_value(doc).unwrap();
    assert_eq!(back["big"], serde_json::json!(9_007_199_254_740_993_i64));
}

#[test]
fn bson_roundtrip_preserves_nested_and_negative() {
    let v: Value = serde_json::json!({
        "neg": -42,
        "f": -0.25,
        "arr": [1, "two", null],
        "deep": {"a": {"b": {"c": true}}},
    });
    let doc = bson::to_document(&v).unwrap();
    let back: Value = serde_json::to_value(doc).unwrap();
    assert_eq!(v, back);
}

/// insert/find/update/delete 的公共输入路径：serde_json::Value →
/// bson::Document 往返保真（嵌套、数组、各标量类型、null）。
#[test]
fn bson_roundtrip_preserves_json_object() {
    let v: Value = serde_json::json!({
        "name": "alice",
        "age": 30,
        "active": true,
        "score": 1.5,
        "tags": ["a", "b", "c"],
        "nested": {"level": 2, "nil": null},
        "none": null,
    });
    let doc = bson::to_document(&v).unwrap();
    let back: Value = serde_json::to_value(doc).unwrap();
    assert_eq!(v, back);
}

/// bson::to_document 要求顶层为文档：null / 数组等非文档值必须报错
/// （否则 insert 会拿非法文档直达网络）。
#[test]
fn bson_to_document_rejects_non_document_top_level() {
    assert!(bson::to_document(&Value::Null).is_err());
    assert!(bson::to_document(&serde_json::json!([1, 2, 3])).is_err());
    assert!(bson::to_document(&Value::from("str")).is_err());
}

/// 错误路径先于网络访问：insert 的 bson 转换失败返回 Error，
/// 不发起任何连接（url 指向不可达端口也无妨）。
#[tokio::test]
async fn insert_rejects_non_document_before_network() {
    let client = MongoClient::from_config(MongoConfig {
        url: "mongodb://127.0.0.1:1".into(),
        database: "app".into(),
        tls: None,
        query_timeout_secs: None,
        breaker: None,
        max_pool_size: None,
        min_pool_size: None,
    })
    .await
    .unwrap();
    let err = client.insert("col", &Value::Null).await.unwrap_err();
    assert!(err.to_string().contains("mongodb bson:"), "got: {err}");
}

#[tokio::test]
async fn tls_config_applies_ca_to_client_options() {
    let cfg = cfg_with_tls(TlsClientConfig {
        ca_cert: Some("/etc/ssl/ca.pem".into()),
        client_cert: None,
        client_key: None,
        skip_verify: None,
    });
    let options = MongoClient::build_options(&cfg).await.unwrap();
    match options.tls {
        Some(mongodb::options::Tls::Enabled(o)) => {
            assert_eq!(
                o.ca_file_path,
                Some(std::path::PathBuf::from("/etc/ssl/ca.pem"))
            );
            assert!(o.cert_key_file_path.is_none());
        }
        other => panic!("expected TLS enabled, got {other:?}"),
    }
}

#[tokio::test]
async fn tls_skip_verify_sets_allow_invalid_certificates() {
    let cfg = cfg_with_tls(TlsClientConfig {
        ca_cert: None,
        client_cert: None,
        client_key: None,
        skip_verify: Some(true),
    });
    let options = MongoClient::build_options(&cfg).await.unwrap();
    match options.tls {
        Some(mongodb::options::Tls::Enabled(o)) => {
            assert_eq!(o.allow_invalid_certificates, Some(true));
            assert!(o.ca_file_path.is_none());
        }
        other => panic!("expected TLS enabled, got {other:?}"),
    }
}

#[tokio::test]
async fn tls_rejects_skip_verify_with_ca_cert() {
    let cfg = cfg_with_tls(TlsClientConfig {
        ca_cert: Some("/etc/ssl/ca.pem".into()),
        client_cert: None,
        client_key: None,
        skip_verify: Some(true),
    });
    let err = MongoClient::build_options(&cfg).await.unwrap_err();
    assert!(err.to_string().contains("skip_verify"), "got: {err}");
}

#[tokio::test]
async fn tls_rejects_client_cert_without_key() {
    let cfg = cfg_with_tls(TlsClientConfig {
        ca_cert: None,
        client_cert: Some("/cert.pem".into()),
        client_key: None,
        skip_verify: None,
    });
    let err = MongoClient::build_options(&cfg).await.unwrap_err();
    assert!(err.to_string().contains("client_cert"), "got: {err}");
}

#[tokio::test]
async fn tls_combines_separate_cert_and_key_files() {
    let dir = std::env::temp_dir();
    let tag = std::process::id();
    let cert_path = dir.join(format!("ecat-mongo-test-cert-{tag}.pem"));
    let key_path = dir.join(format!("ecat-mongo-test-key-{tag}.pem"));
    std::fs::write(&cert_path, b"CERT-PEM\n").unwrap();
    std::fs::write(&key_path, b"KEY-PEM\n").unwrap();
    let cfg = cfg_with_tls(TlsClientConfig {
        ca_cert: None,
        client_cert: Some(cert_path.to_str().unwrap().into()),
        client_key: Some(key_path.to_str().unwrap().into()),
        skip_verify: None,
    });
    let options = MongoClient::build_options(&cfg).await.unwrap();
    let combined = match options.tls {
        Some(mongodb::options::Tls::Enabled(o)) => {
            o.cert_key_file_path.expect("cert_key_file_path set")
        }
        other => panic!("expected TLS enabled, got {other:?}"),
    };
    assert_eq!(std::fs::read(&combined).unwrap(), b"CERT-PEM\nKEY-PEM\n");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&combined).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "combined key file must be private");
    }
    for p in [cert_path, key_path, combined] {
        let _ = std::fs::remove_file(p);
    }
}

#[test]
fn config_debug_redacts_url_credentials() {
    let cfg: MongoConfig = serde_json::from_value(serde_json::json!({
        "url": "mongodb://user:topsecret@host:27017",
        "database": "app",
    }))
    .unwrap();
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("topsecret"), "got: {dbg}");
    assert!(dbg.contains("***@host:27017"), "got: {dbg}");
}
