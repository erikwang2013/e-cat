// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! claim token 围栏、最大尝试次数/死信与事务内 append 测试。
use super::*;

async fn expire_lease(store: &OutboxStore, id: &str) {
    let old = OffsetDateTime::now_utc() - Duration::hours(2);
    store
        .db
        .execute_with(
            "UPDATE ecat_outbox SET claimed_at = ? WHERE id = ?",
            &[
                serde_json::json!(fmt_ts(old).unwrap()),
                serde_json::json!(id),
            ],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn stale_claim_token_cannot_overwrite_reclaimed_record() {
    let store = fresh_store().await;
    store.append(&record("a")).await.unwrap();
    let first = store.claim(10, Duration::hours(1)).await.unwrap();
    let (first_attempts, first_claimed_at) = token(&first[0]);

    expire_lease(&store, "a").await;
    assert!(
        store
            .claim(10, Duration::hours(1))
            .await
            .unwrap()
            .is_empty()
    );
    set_next_attempt(
        &store,
        "a",
        OffsetDateTime::now_utc() - Duration::seconds(1),
    )
    .await;
    let second = store.claim(10, Duration::hours(1)).await.unwrap();
    let (second_attempts, second_claimed_at) = token(&second[0]);
    assert_eq!(second_attempts, 1);

    assert!(
        !store
            .mark_done("a", first_attempts, first_claimed_at)
            .await
            .unwrap(),
        "late mark_done from expired lease must be a no-op"
    );
    assert!(
        !store
            .mark_failed("a", first_attempts, first_claimed_at, Duration::ZERO)
            .await
            .unwrap(),
        "late mark_failed from expired lease must be a no-op"
    );
    assert_eq!(
        status_and_attempts(&store, "a").await,
        ("processing".to_owned(), 1)
    );

    assert!(
        store
            .mark_done("a", second_attempts, second_claimed_at)
            .await
            .unwrap()
    );
    assert_eq!(
        status_and_attempts(&store, "a").await,
        ("done".to_owned(), 1)
    );
}

#[tokio::test]
async fn failed_records_dead_letter_after_max_attempts() {
    let store = fresh_store().await.with_max_attempts(2);
    store.append(&record("a")).await.unwrap();

    let first = store.claim(10, Duration::minutes(1)).await.unwrap();
    let (attempts, claimed_at) = token(&first[0]);
    assert!(
        store
            .mark_failed("a", attempts, claimed_at, Duration::ZERO)
            .await
            .unwrap()
    );
    assert_eq!(
        status_and_attempts(&store, "a").await,
        ("failed".to_owned(), 1)
    );

    set_next_attempt(
        &store,
        "a",
        OffsetDateTime::now_utc() - Duration::seconds(1),
    )
    .await;
    let second = store.claim(10, Duration::minutes(1)).await.unwrap();
    let (attempts, claimed_at) = token(&second[0]);
    assert!(
        store
            .mark_failed("a", attempts, claimed_at, Duration::ZERO)
            .await
            .unwrap()
    );
    assert_eq!(
        status_and_attempts(&store, "a").await,
        ("dead".to_owned(), 2)
    );

    assert!(
        store
            .claim(10, Duration::minutes(1))
            .await
            .unwrap()
            .is_empty(),
        "dead records must never be claimed again"
    );
    assert_eq!(store.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn stale_reclaim_dead_letters_at_max_attempts() {
    let store = fresh_store().await.with_max_attempts(2);
    store.append(&record("a")).await.unwrap();
    store.claim(10, Duration::hours(1)).await.unwrap();
    let old = OffsetDateTime::now_utc() - Duration::hours(2);
    store
        .db
        .execute_with(
            "UPDATE ecat_outbox SET attempts = 1, claimed_at = ? WHERE id = ?",
            &[
                serde_json::json!(fmt_ts(old).unwrap()),
                serde_json::json!("a"),
            ],
        )
        .await
        .unwrap();

    assert!(
        store
            .claim(10, Duration::hours(1))
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        status_and_attempts(&store, "a").await,
        ("dead".to_owned(), 2)
    );
    assert_eq!(store.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn append_with_uses_caller_transaction() {
    let store = fresh_store().await;

    let tx = store.db.transaction().await.unwrap();
    store
        .append_with(&tx, &record("rolled-back"))
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        store.pending_count().await.unwrap(),
        0,
        "rolled-back transaction must not leave an outbox event"
    );

    let tx = store.db.transaction().await.unwrap();
    store.append_with(&tx, &record("committed")).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(store.pending_count().await.unwrap(), 1);
    assert_eq!(
        ids(&store.claim(10, Duration::minutes(1)).await.unwrap()),
        ["committed"]
    );
}
