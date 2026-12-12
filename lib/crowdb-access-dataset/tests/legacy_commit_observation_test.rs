// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/composition.rs"]
#[allow(dead_code)]
mod common;
#[path = "common/publication.rs"]
mod publication;
#[path = "common/split_store.rs"]
mod split_store;
use crowdb_access_dataset::*;
use std::sync::atomic::Ordering;

fn key(prefix: &[u8], identity: &DatasetIdentity, suffix: &[u8]) -> Vec<u8> {
    [prefix, identity.key().unwrap().as_slice(), suffix].concat()
}
async fn legacy_binding(store: &dyn DatasetStore, identity: &DatasetIdentity, snapshot: SnapshotId) {
    let key = key(b"DS\0CB\0", identity, snapshot.as_bytes());
    let stored = store.get(&key).await.unwrap().unwrap();
    let mut binding: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
    binding["version"] = 1.into();
    assert!(matches!(
        store
            .compare_exchange(&key, Some(&stored.bytes), &serde_json::to_vec(&binding).unwrap())
            .await
            .unwrap(),
        CasOutcome::Applied(_)
    ));
}

#[tokio::test]
async fn retired_receipts_are_rejected_and_cannot_control_new_publication() {
    let (store, authority, identity, snapshot) = split_store::fixture().await;
    let old = common::attempt(&authority, &identity, snapshot).await;
    let receipt = SuccessfulCommit {
        version: 1,
        attempt: old.clone(),
        committed_head: old.expected_head.unwrap(),
    };
    for (prefix, suffix) in [
        (b"DS\0CR\0".as_slice(), old.id.as_bytes()),
        (b"DS\0SC\0", snapshot.as_bytes()),
    ] {
        store
            .compare_exchange(&key(prefix, &identity, suffix), None, &receipt.encode().unwrap())
            .await
            .unwrap();
    }
    store.reject_publishing_ledgers.store(true, Ordering::Relaxed);
    let writes = store.mutations.load(Ordering::Relaxed);
    assert!(matches!(
        authority.commit_status(&identity, old.id).await,
        Err(AuthorityError::Corrupt)
    ));
    assert!(matches!(
        authority.snapshot_commit(&identity, snapshot).await,
        Err(AuthorityError::Corrupt)
    ));
    assert_eq!(store.mutations.load(Ordering::Relaxed), writes);
    let next = authority
        .prepare_snapshot_candidate(
            &identity,
            None,
            publication::publication_manifest(2),
            OperationId::random(),
        )
        .await
        .unwrap();
    authority
        .publish_snapshot_candidate(&identity, &common::attempt(&authority, &identity, next).await)
        .await
        .unwrap();
    assert!(matches!(
        authority.publish_snapshot_candidate(&identity, &old).await,
        Err(AuthorityError::SnapshotHeadConflict { .. })
    ));
    assert_eq!(authority.latest(&identity).await.unwrap(), Some(next));
}

#[tokio::test]
async fn retired_snapshot_heads_cannot_be_read_or_replaced() {
    let (store, authority, identity, snapshot) = split_store::fixture().await;
    let attempt = common::attempt(&authority, &identity, snapshot).await;
    let head_key = key(b"DS\0H\0", &identity, &[]);
    let head = HeadRecord {
        latest: Some(snapshot),
        stable: None,
    };
    let fence = OperationId::random();
    for bytes in [
        bincode::serialize(&(1u16, &head)).unwrap(),
        bincode::serialize(&(2u16, &head, fence)).unwrap(),
        bincode::serialize(&(3u16, &head, fence, &attempt)).unwrap(),
    ] {
        let previous = store.get(&head_key).await.unwrap().unwrap();
        assert!(matches!(
            store
                .compare_exchange(&head_key, Some(&previous.bytes), &bytes)
                .await
                .unwrap(),
            CasOutcome::Applied(_)
        ));
        let writes = store.mutations.load(Ordering::Relaxed);
        assert!(matches!(
            authority.inspect_head(&identity).await,
            Err(AuthorityError::Corrupt)
        ));
        let update = SnapshotHeadUpdate {
            snapshot,
            expected_head: Some(CommitGeneration::from_head(&bytes)),
        };
        assert!(matches!(
            authority.update_snapshot_head(&identity, &update).await,
            Err(AuthorityError::Corrupt)
        ));
        assert!(authority
            .commit_status(&identity, attempt.id)
            .await
            .unwrap()
            .is_none());
        assert_eq!(store.get(&head_key).await.unwrap().unwrap().bytes, bytes);
        assert_eq!(store.mutations.load(Ordering::Relaxed), writes);
    }
}

#[tokio::test]
async fn retired_candidate_bindings_are_rejected_for_prepared_and_published_snapshots() {
    let (store, authority, identity, parent) = split_store::fixture().await;
    let incomplete = authority
        .prepare_snapshot_with_operation(
            &identity,
            Some(parent),
            publication::publication_manifest(2),
            OperationId::random(),
        )
        .await
        .unwrap();
    legacy_binding(store.as_ref(), &identity, incomplete).await;
    assert!(matches!(
        authority.require_committed_snapshot(&identity, incomplete).await,
        Err(AuthorityError::Corrupt)
    ));
    let binding_key = key(b"DS\0CB\0", &identity, parent.as_bytes());
    let stored = store.get(&binding_key).await.unwrap().unwrap();
    let mut binding: serde_json::Value = serde_json::from_slice(&stored.bytes).unwrap();
    binding["version"] = 1.into();
    binding["initial_split"] =
        serde_json::to_value(SplitRevisionId::from_bytes(OperationId::random().as_bytes()).unwrap()).unwrap();
    store
        .compare_exchange(
            &binding_key,
            Some(&stored.bytes),
            &serde_json::to_vec(&binding).unwrap(),
        )
        .await
        .unwrap();
    assert!(matches!(
        authority.require_committed_snapshot(&identity, parent).await,
        Err(AuthorityError::Corrupt)
    ));
    assert!(matches!(
        authority
            .update_snapshot_head(
                &identity,
                &SnapshotHeadUpdate {
                    snapshot: parent,
                    expected_head: authority.inspect_head(&identity).await.unwrap().generation
                }
            )
            .await,
        Err(AuthorityError::Corrupt)
    ));
}

#[tokio::test]
async fn a_retired_anchor_cannot_grant_visibility_or_authorize_reclamation() {
    let (store, authority, identity, parent) = split_store::fixture().await;
    let snapshot = authority
        .prepare_snapshot_candidate(
            &identity,
            Some(parent),
            publication::publication_manifest(2),
            OperationId::random(),
        )
        .await
        .unwrap();
    let anchor = serde_json::to_vec(&serde_json::json!({
        "version": 1, "head": { "latest": snapshot, "stable": null }
    }))
    .unwrap();
    assert!(matches!(
        store
            .compare_exchange(&key(b"DS\0LA\0", &identity, &[]), None, &anchor)
            .await
            .unwrap(),
        CasOutcome::Applied(_)
    ));
    let cb = key(b"DS\0CB\0", &identity, snapshot.as_bytes());
    store.delete(&cb).await.unwrap();
    let writes = store.mutations.load(Ordering::Relaxed);
    assert!(matches!(
        authority.require_committed_snapshot(&identity, snapshot).await,
        Err(AuthorityError::SnapshotNotFound)
    ));
    assert!(matches!(
        authority.begin_reclaim(&identity, snapshot).await,
        Err(AuthorityError::Corrupt)
    ));
    assert_eq!(store.mutations.load(Ordering::Relaxed), writes);
    let visibility = serde_json::to_vec(&serde_json::json!({"version": 1, "snapshot": snapshot})).unwrap();
    assert!(matches!(
        store
            .compare_exchange(
                &key(b"DS\0LC\0", &identity, snapshot.as_bytes()),
                None,
                &visibility
            )
            .await
            .unwrap(),
        CasOutcome::Applied(_)
    ));
    assert!(matches!(
        authority.require_committed_snapshot(&identity, snapshot).await,
        Err(AuthorityError::Corrupt)
    ));
}

#[tokio::test]
async fn completed_binding_requires_its_retained_deadline() {
    let (store, authority, identity, snapshot) = split_store::fixture().await;
    let binding = key(b"DS\0CB\0", &identity, snapshot.as_bytes());
    let stored = store.get(&binding).await.unwrap().unwrap().bytes;
    for deadline in [None, Some(serde_json::json!(0))] {
        let mut partial: serde_json::Value = serde_json::from_slice(&stored).unwrap();
        partial.as_object_mut().unwrap().remove("expires_at");
        if let Some(deadline) = deadline {
            partial["expires_at"] = deadline;
        }
        let partial = serde_json::to_vec(&partial).unwrap();
        assert!(matches!(
            store
                .compare_exchange(&binding, Some(&stored), &partial)
                .await
                .unwrap(),
            CasOutcome::Applied(_)
        ));
        assert!(matches!(
            authority.require_committed_snapshot(&identity, snapshot).await,
            Err(AuthorityError::Corrupt)
        ));
        assert!(matches!(
            store
                .compare_exchange(&binding, Some(&partial), &stored)
                .await
                .unwrap(),
            CasOutcome::Applied(_)
        ));
    }
}
