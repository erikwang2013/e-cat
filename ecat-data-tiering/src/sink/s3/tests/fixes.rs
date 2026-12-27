// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 评审修复：S3 写入幂等——已有对象先比对校验和，不一致重传对象与 manifest。

use std::sync::Arc;

use super::{BUCKET, FakeStorage, ID_COL, PARTITION, TABLE, make_sink, manifest, rows};
use crate::archive::ColdSink;
use crate::checksum::sha256_hex;

#[tokio::test]
async fn s3_conflicting_existing_object_is_reuploaded_with_matching_manifest() {
    let storage = Arc::new(FakeStorage::default());
    let sink = make_sink(&storage, None);
    let key = sink.chunk_key(TABLE, PARTITION, 0);
    let manifest_key = sink.manifest_key(TABLE, PARTITION, 0);
    // 模拟上次半成品/行内容已变：旧对象 + 旧 manifest 都留在存储里。
    storage.insert(BUCKET, &key, b"{\"id\":1,\"payload\":\"stale\"}\n");
    storage.insert(BUCKET, &manifest_key, br#"{"checksum":"stale"}"#);
    storage.reset();

    let checksum = sink
        .write_chunk(TABLE, PARTITION, 0, &rows(&[1]))
        .await
        .expect("write");
    assert_eq!(
        checksum,
        crate::checksum::rows_checksum(&rows(&[1]), ID_COL).unwrap(),
        "S3 与 archive 共用规范 NDJSON 校验和"
    );
    let object = storage.object(&key).expect("object");
    assert_eq!(
        sha256_hex(&object),
        checksum,
        "重传字节必须与返回 checksum 一致"
    );
    assert_ne!(object.as_slice(), b"{\"id\":1,\"payload\":\"stale\"}\n");

    let ops = storage.ops();
    let get_at = ops
        .iter()
        .position(|op| *op == format!("get {key}"))
        .expect("must read existing object");
    let put_obj_at = ops
        .iter()
        .position(|op| *op == format!("put {key}"))
        .expect("must re-upload conflicting object");
    let put_manifest_at = ops
        .iter()
        .position(|op| *op == format!("put {manifest_key}"))
        .expect("must rewrite manifest");
    assert!(
        get_at < put_obj_at && put_obj_at < put_manifest_at,
        "{ops:?}"
    );
    assert!(
        sink.verify_chunk(TABLE, PARTITION, 0, &checksum)
            .await
            .expect("verify"),
        "修复后对象与 manifest 必须一致"
    );
    let written = manifest(&storage, &sink, 0);
    assert_eq!(written["checksum"], checksum.as_str());
    assert_eq!(written["rows"], 1);
}

#[tokio::test]
async fn s3_matching_object_with_stale_manifest_repairs_manifest_only() {
    let storage = Arc::new(FakeStorage::default());
    let sink = make_sink(&storage, None);
    let key = sink.chunk_key(TABLE, PARTITION, 0);
    let manifest_key = sink.manifest_key(TABLE, PARTITION, 0);
    storage.insert(BUCKET, &key, b"{\"id\":1,\"payload\":\"p1\"}\n");
    storage.insert(BUCKET, &manifest_key, br#"{"checksum":"stale"}"#);
    storage.reset();

    let checksum = sink
        .write_chunk(TABLE, PARTITION, 0, &rows(&[1]))
        .await
        .expect("write");
    let ops = storage.ops();
    assert!(
        !ops.iter().any(|op| *op == format!("put {key}")),
        "对象内容一致不重传: {ops:?}"
    );
    assert!(ops.contains(&format!("put {manifest_key}")));
    assert_eq!(manifest(&storage, &sink, 0)["checksum"], checksum.as_str());
    assert!(
        sink.verify_chunk(TABLE, PARTITION, 0, &checksum)
            .await
            .expect("verify")
    );
}

#[tokio::test]
async fn s3_health_check_lists_prefix() {
    let storage = Arc::new(FakeStorage::default());
    let sink = make_sink(&storage, None);
    sink.health_check().await.expect("health");
    assert!(storage.ops().contains(&"list cold/".to_string()));
}
