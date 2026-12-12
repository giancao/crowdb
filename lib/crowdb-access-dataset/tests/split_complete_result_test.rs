// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/publication.rs"]
mod publication;
#[path = "common/split_store.rs"]
mod split_store;

use crowdb_access_dataset::{
    composition::{CompositionRequest, CompositionSource, SampleChange},
    split::*,
    *,
};
use std::sync::atomic::Ordering;

#[tokio::test]
async fn losing_pointer_cas_keeps_result_readable_without_split_proofs_or_writes() {
    let (store, authority, identity, snapshot) = split_store::fixture().await;
    let winner = split_store::prepared(&authority, &identity, snapshot, None).await;
    let candidate = split_store::prepared(&authority, &identity, snapshot, None).await;
    let attempt = split_store::attempt(&authority, &identity, &candidate).await;
    split_store::publish_revision(&authority, &identity, &winner).await;
    assert!(matches!(
        authority
            .update_split_head(
                &identity,
                snapshot,
                &SplitHeadUpdate {
                    revision: candidate.revision,
                    expected_revision: None,
                    expected_head: attempt.expected_head
                }
            )
            .await,
        Err(SplitLifecycleError::HeadConflict { .. })
    ));
    let head = authority.inspect_split_head(&identity, snapshot).await.unwrap();
    assert_eq!(head.revision, Some(winner.revision));
    store.reject_split_proof_reads.store(true, Ordering::Relaxed);
    store.inspect_only.store(true, Ordering::Relaxed);
    let before = store.revision_reads.load(Ordering::Relaxed);
    let total = store.bounded_reads.load(Ordering::Relaxed);
    let restarted = DatasetAuthority::new(store.clone());
    assert_eq!(
        restarted
            .get_split_revision(
                &identity,
                snapshot,
                candidate.revision,
                budget(),
                &ReadCancellation::new()
            )
            .await
            .unwrap(),
        candidate
    );
    assert_eq!(store.revision_reads.load(Ordering::Relaxed) - before, 1);
    assert_eq!(store.bounded_reads.load(Ordering::Relaxed) - total, 3);
    let split = candidate.splits.iter().find(|s| s.count > 0).unwrap();
    let mut after = None;
    let mut members = Vec::new();
    loop {
        let page = restarted
            .split_members_page(
                &identity,
                snapshot,
                candidate.revision,
                &split.name,
                after,
                MetadataScanBudget { items: 1, ..budget() },
                &ReadCancellation::new(),
            )
            .await
            .unwrap();
        members.extend(page.entries);
        after = page.after;
        if after.is_none() {
            break;
        }
    }
    assert_eq!(members.len() as u64, split.count);
    store.inspect_only.store(false, Ordering::Relaxed);
    store.reject_split_proof_reads.store(false, Ordering::Relaxed);
    assert_eq!(
        restarted.inspect_split_head(&identity, snapshot).await.unwrap(),
        head
    );
}

#[tokio::test]
async fn unpublished_revision_can_supply_frozen_child_membership() {
    let (_, authority, identity, parent) = split_store::fixture().await;
    let source = split_store::prepared(&authority, &identity, parent, None).await;
    let child = SnapshotId::random();
    let result = authority
        .prepare_composition_resource(
            &identity,
            child,
            &CompositionRequest {
                parent: Some(parent),
                source: CompositionSource::All,
                schema: None,
                samples: vec![],
                splits: source
                    .splits
                    .iter()
                    .map(|split| DraftSplit {
                        name: split.name.clone(),
                        definition: split.definition.clone(),
                        origin: MembershipOrigin::Inherited(SplitSource {
                            snapshot: parent,
                            revision: source.revision,
                            name: split.name.clone(),
                        }),
                    })
                    .collect(),
                policy: source.policy,
            },
            None,
            &ReadCancellation::new(),
        )
        .await
        .unwrap();
    let head = authority.inspect_head(&identity).await.unwrap();
    authority
        .update_snapshot_head(
            &identity,
            &SnapshotHeadUpdate {
                snapshot: child,
                expected_head: head.generation,
            },
        )
        .await
        .unwrap();
    let revision = result.initial_split.unwrap();
    let child_splits = authority
        .get_split_revision(&identity, child, revision, budget(), &ReadCancellation::new())
        .await
        .unwrap();
    assert_eq!(
        child_splits.splits.iter().map(|s| s.count).sum::<u64>(),
        source.splits.iter().map(|s| s.count).sum::<u64>()
    );
    assert!(child_splits.splits.iter().all(|s| matches!(&s.origin, MembershipOrigin::Inherited(origin) if origin.snapshot == parent && origin.revision == source.revision)));
    let root = SnapshotId::random();
    let manifest: ManifestRecord = bincode::deserialize(&publication::publication_manifest(7)).unwrap();
    authority
        .prepare_composition_resource(
            &identity,
            root,
            &CompositionRequest {
                parent: None,
                source: CompositionSource::All,
                schema: Some(manifest.schema),
                samples: manifest.samples.into_iter().map(SampleChange::Upsert).collect(),
                splits: vec![],
                policy: SplitPolicy::default(),
            },
            None,
            &ReadCancellation::new(),
        )
        .await
        .unwrap();
    let head = authority.inspect_head(&identity).await.unwrap();
    authority
        .update_snapshot_head(
            &identity,
            &SnapshotHeadUpdate {
                snapshot: root,
                expected_head: head.generation,
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        authority.begin_reclaim(&identity, parent).await,
        Err(AuthorityError::SnapshotProtected)
    ));
    authority.begin_reclaim(&identity, child).await.unwrap();
    assert!(authority
        .get_split_revision(&identity, child, revision, budget(), &ReadCancellation::new())
        .await
        .is_err());
}

fn budget() -> MetadataScanBudget {
    MetadataScanBudget {
        items: 20,
        bytes: 1024 * 1024,
        timeout: std::time::Duration::from_secs(2),
    }
}
