// Copyright (c) 2026 erik <erik@erik.xyz> — https://erik.xyz
//! 2PC 恢复、租约与固定连接清理回归测试。
use super::*;
use std::time::Duration;

#[tokio::test]
async fn xa_recover_lists_in_doubt() {
    let (participant, _) = fake_with_in_doubt(&["in-doubt-xid"]);
    let in_doubt = participant.xa_recover().await.unwrap();
    assert_eq!(in_doubt, vec!["in-doubt-xid"]);
}

fn registry_of(
    entries: &[(&str, Arc<dyn XaParticipant>)],
) -> HashMap<String, Arc<dyn XaParticipant>> {
    entries
        .iter()
        .map(|(name, participant)| ((*name).to_owned(), Arc::clone(participant)))
        .collect()
}

async fn seed_log(
    coordinator: &TwoPhaseCoordinator,
    id: &str,
    status: &str,
    decision: Option<&str>,
) {
    coordinator.ensure_schema().await.unwrap();
    coordinator
        .insert_log(id, status, &["p1", "p2"], decision)
        .await
        .unwrap();
    coordinator.expire_log_lease(id).await.unwrap();
}

#[tokio::test]
async fn recovery_commits_participants_listing_the_xid() {
    let (p1, log1) = fake_with_in_doubt(&["tx-present"]);
    let (p2, log2) = fake_with_in_doubt(&["tx-present"]);
    let coordinator = TwoPhaseCoordinator::new(db().await, registry(p1, p2));
    seed_log(&coordinator, "tx-present", "committing", Some("commit")).await;

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 1,
            failed: 0
        }
    );
    for log in [log(&log1).await, log(&log2).await] {
        assert_eq!(
            log.iter().filter(|entry| *entry == "commit").count(),
            1,
            "in-doubt participant must be committed once: {log:?}"
        );
    }
}

#[tokio::test]
async fn recovery_skips_participants_without_the_in_doubt_xid() {
    let (p1, log1) = fake_with_in_doubt(&["tx-absent"]);
    let (p2, log2) = fake_with_in_doubt(&[]);
    let coordinator = TwoPhaseCoordinator::new(db().await, registry(p1, p2));
    seed_log(&coordinator, "tx-absent", "prepared", Some("commit")).await;

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 1,
            failed: 0
        }
    );
    assert_eq!(
        log(&log1)
            .await
            .iter()
            .filter(|entry| *entry == "commit")
            .count(),
        1
    );
    assert!(
        !log(&log2).await.contains(&"commit".to_owned()),
        "participant without the XID must not be reissued: {:?}",
        log(&log2).await
    );
    let row = coordinator.load_log("tx-absent").await.unwrap().unwrap();
    assert_eq!(row.status, "committed");
}

#[tokio::test]
async fn recovery_skips_prepared_rollback_participants_without_the_in_doubt_xid() {
    let (p1, log1) = fake_with_in_doubt(&["tx-absent-rollback"]);
    let (p2, log2) = fake_with_in_doubt(&[]);
    let coordinator = TwoPhaseCoordinator::new(db().await, registry(p1, p2));
    seed_log(
        &coordinator,
        "tx-absent-rollback",
        "prepared",
        Some("rollback"),
    )
    .await;

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 1,
            failed: 0
        }
    );
    assert_eq!(
        log(&log1)
            .await
            .iter()
            .filter(|entry| *entry == "rollback")
            .count(),
        1
    );
    assert!(
        !log(&log2).await.contains(&"rollback".to_owned()),
        "participant without the XID must not be reissued: {:?}",
        log(&log2).await
    );
    let row = coordinator
        .load_log("tx-absent-rollback")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "rolled_back");
}

#[tokio::test]
async fn rolling_back_replays_active_branch_not_listed_by_xa_recover() {
    // END 但未 PREPARE 的分支仍是 active，XA RECOVER 看不到；不能因空列表而跳过。
    let (p1, state1) = fake_with(FakeState {
        active: vec!["tx-rolling-active".into()],
        ..FakeState::default()
    });
    let coordinator = TwoPhaseCoordinator::new(db().await, registry_of(&[("p1", p1)]));
    coordinator.ensure_schema().await.unwrap();
    coordinator
        .insert_log(
            "tx-rolling-active",
            "rolling_back",
            &["p1"],
            Some("rollback"),
        )
        .await
        .unwrap();
    coordinator
        .expire_log_lease("tx-rolling-active")
        .await
        .unwrap();

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 1,
            failed: 0
        }
    );
    let entries = log(&state1).await;
    assert!(entries.contains(&"end".to_owned()), "must END: {entries:?}");
    assert!(
        entries.contains(&"rollback".to_owned()),
        "must ROLLBACK the active branch: {entries:?}"
    );
    assert!(
        state1.lock().await.active.is_empty(),
        "recovery must resolve the active branch"
    );
    let row = coordinator
        .load_log("tx-rolling-active")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "rolled_back");
}

#[tokio::test]
async fn recovery_replays_log_when_xa_recover_fails() {
    let (p1, state1) = fake_with(FakeState {
        fail_recover: true,
        fail_commit: true,
        ..FakeState::default()
    });
    let (p2, _) = fake_with_in_doubt(&["tx-recover-error"]);
    let coordinator = TwoPhaseCoordinator::new(db().await, registry_of(&[("p1", p1), ("p2", p2)]));
    seed_log(&coordinator, "tx-recover-error", "prepared", Some("commit")).await;

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 0,
            failed: 1
        },
        "xa_recover failure must fall back to replay and report the failed attempt"
    );
    assert!(
        log(&state1).await.contains(&"commit".to_owned()),
        "recover error must not suppress the log replay"
    );
    let row = coordinator
        .load_log("tx-recover-error")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        row.status, "prepared",
        "failed recovery must stay retryable"
    );

    state1.lock().await.fail_commit = false;
    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 1,
            failed: 0
        }
    );
    let row = coordinator
        .load_log("tx-recover-error")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.status, "committed");
}

#[tokio::test]
async fn started_recovery_rolls_back_without_in_doubt_cross_check() {
    // `started` 的 XID 是 active 事务，XA RECOVER 不会列出；仍须按日志回滚。
    let (p1, log1) = fake_with_in_doubt(&[]);
    let coordinator = TwoPhaseCoordinator::new(db().await, registry_of(&[("p1", p1)]));
    coordinator.ensure_schema().await.unwrap();
    coordinator
        .insert_log("tx-started", "started", &["p1"], None)
        .await
        .unwrap();
    coordinator.expire_log_lease("tx-started").await.unwrap();

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 1,
            failed: 0
        }
    );
    assert!(log(&log1).await.contains(&"rollback".to_owned()));
    let row = coordinator.load_log("tx-started").await.unwrap().unwrap();
    assert_eq!(row.status, "rolled_back");
}

#[tokio::test]
async fn recovery_skips_fresh_lease_rows() {
    let (p1, log1) = fake_with_in_doubt(&["tx-fresh"]);
    let coordinator = TwoPhaseCoordinator::new(db().await, registry_of(&[("p1", p1)]));
    coordinator.ensure_schema().await.unwrap();
    coordinator
        .insert_log("tx-fresh", "prepared", &["p1"], Some("commit"))
        .await
        .unwrap();

    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 0,
            failed: 0
        },
        "fresh lease row must not be recovered"
    );
    assert!(!log(&log1).await.contains(&"commit".to_owned()));
    let row = coordinator.load_log("tx-fresh").await.unwrap().unwrap();
    assert_eq!(row.status, "prepared");
}

#[tokio::test]
async fn active_tx_heartbeat_keeps_lease_fresh() {
    let (p1, log1) = fake(false);
    let db = db().await;
    let coordinator = TwoPhaseCoordinator::new(db.clone(), registry_of(&[("p1", p1.clone())]))
        .with_lease_timeout(Duration::from_millis(40));
    let observer = TwoPhaseCoordinator::new(db, registry_of(&[("p1", p1.clone())]))
        .with_lease_timeout(Duration::from_millis(40));

    let tx = coordinator.begin(&[("p1", p1)]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let report = observer.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 0,
            failed: 0
        },
        "heartbeat must keep active tx lease fresh"
    );
    assert!(!log(&log1).await.contains(&"rollback".to_owned()));
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn recovery_surfaces_generic_commit_and_rollback_errors() {
    // 泛化 SQL 错误（例如表不存在）不能被当作 XA 已解决而吞掉。
    let (p1, _) = fake_with(FakeState {
        in_doubt: vec!["tx-generic".into()],
        commit_error: Some("relation \"orders\" does not exist".into()),
        ..FakeState::default()
    });
    let coordinator = TwoPhaseCoordinator::new(db().await, registry_of(&[("p1", p1)]));
    seed_log(&coordinator, "tx-generic", "prepared", Some("commit")).await;
    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 0,
            failed: 1
        }
    );
    assert_eq!(
        coordinator
            .load_log("tx-generic")
            .await
            .unwrap()
            .unwrap()
            .status,
        "prepared",
        "failed commit must stay retryable"
    );

    let (p2, log2) = fake_with(FakeState {
        in_doubt: vec!["tx-generic-rb".into()],
        rollback_error: Some("relation \"orders\" does not exist".into()),
        ..FakeState::default()
    });
    let coordinator =
        TwoPhaseCoordinator::new(db().await, registry_of(&[("p1", p2.clone()), ("p2", p2)]));
    seed_log(&coordinator, "tx-generic-rb", "prepared", Some("rollback")).await;
    let report = coordinator.recover().await.unwrap();
    assert_eq!(
        report,
        RecoveryReport {
            recovered: 0,
            failed: 1
        }
    );
    assert!(
        log(&log2).await.contains(&"rollback".to_owned()),
        "rollback error must come from participant, not missing registration"
    );
    assert_eq!(
        coordinator
            .load_log("tx-generic-rb")
            .await
            .unwrap()
            .unwrap()
            .status,
        "prepared",
        "failed rollback must stay retryable"
    );
}

#[tokio::test]
async fn commit_failure_releases_remaining_participant_pins() {
    let (p1, state1) = fake(false);
    let (p2, _) = fake_with(FakeState {
        fail_commit: true,
        in_doubt: vec!["placeholder".into()],
        ..FakeState::default()
    });
    let (p3, state3) = fake(false);
    let coordinator = TwoPhaseCoordinator::new(
        db().await,
        registry_of(&[("p1", p1.clone()), ("p2", p2.clone()), ("p3", p3.clone())]),
    );
    let tx = coordinator
        .begin(&[("p1", p1), ("p2", p2), ("p3", p3)])
        .await
        .unwrap();
    let id = tx.id().to_owned();
    assert!(tx.commit().await.is_err());

    assert!(
        state1.lock().await.released.contains(&id),
        "already-committed participant pin must also be released"
    );
    assert!(
        state3.lock().await.released.contains(&id),
        "remaining participant pin must be released on commit failure"
    );
    let row = coordinator.load_log(&id).await.unwrap().unwrap();
    assert_eq!(
        row.status, "committing",
        "failed commit must stay recoverable"
    );
}

#[tokio::test]
async fn drop_without_finish_rolls_back_and_releases() {
    let (p1, state1) = fake(false);
    let (p2, state2) = fake(false);
    let coordinator = TwoPhaseCoordinator::new(
        db().await,
        registry_of(&[("p1", p1.clone()), ("p2", p2.clone())]),
    );
    let tx = coordinator.begin(&[("p1", p1), ("p2", p2)]).await.unwrap();
    let id = tx.id().to_owned();
    drop(tx);

    let row = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Some(row) = coordinator.load_log(&id).await.unwrap()
                && row.status == "rolled_back"
            {
                break row;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("drop cleanup did not roll back tx");
    assert_eq!(row.status, "rolled_back");
    for state in [&state1, &state2] {
        let entries = log(state).await;
        assert!(
            entries.contains(&"rollback".to_owned()),
            "dropped tx must roll back participants: {entries:?}"
        );
        assert!(
            state.lock().await.released.contains(&id),
            "dropped tx must release participant pins"
        );
    }
}
