// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Immutable chunk-KV range-catalog loading and transition cutover.

use bytes::Bytes;
use crowdb_paxos_kv::cluster::group_operations::{KvGroupMutation, KvGroupOperationError};
use crowdb_protocol::chunk_kv::{
    AuthorityReleaseProof, ChunkKvRangeCatalogEntry, ChunkKvRangeCatalogHead, ChunkKvRangeCatalogPage,
    ChunkKvRangeCatalogPageRef, ChunkKvRangeCatalogPartitionState, SplitPhase, SplitTransition,
    TransferPhase, TransferTransition,
};
use crowdb_protocol::key::{
    ChunkKvRangeCatalogHeadKey, ChunkKvRangeCatalogPageKey, ChunkKvSplitKey, TextKey,
};

use crate::group0_control_plane::Group0ControlPlane;

mod endpoints;
pub(super) use endpoints::refresh as refresh_endpoints;

pub struct VersionedRangeCatalog {
    pub head: ChunkKvRangeCatalogHead,
    pub pages: Vec<ChunkKvRangeCatalogPage>,
    head_revision: u64,
}

pub async fn load_current(control: &Group0ControlPlane) -> Result<Option<VersionedRangeCatalog>, String> {
    let head_path = ChunkKvRangeCatalogHeadKey.to_path();
    let head_read = control
        .get(head_path.as_bytes())
        .await
        .map_err(|error| operation_error(&error))?;
    let Some(head_bytes) = head_read.value else {
        return Ok(None);
    };
    let head: ChunkKvRangeCatalogHead =
        serde_json::from_slice(&head_bytes).map_err(|error| error.to_string())?;
    let mut pages = Vec::with_capacity(head.pages.len());
    for reference in &head.pages {
        let path = ChunkKvRangeCatalogPageKey {
            generation: reference.page_generation,
            page_index: reference.page_index,
        }
        .to_path();
        let read = control
            .get(path.as_bytes())
            .await
            .map_err(|error| operation_error(&error))?;
        let bytes = read
            .value
            .ok_or_else(|| format!("range catalog page is missing: {path}"))?;
        pages.push(serde_json::from_slice(&bytes).map_err(|error| error.to_string())?);
    }
    head.validate_pages(&pages).map_err(|error| error.to_string())?;
    Ok(Some(VersionedRangeCatalog {
        head,
        pages,
        head_revision: head_read.revision,
    }))
}

pub async fn publish_transfer(
    control: &Group0ControlPlane,
    transition: &TransferTransition,
) -> Result<u64, String> {
    transition.validate().map_err(|error| error.to_string())?;
    if !matches!(
        transition.phase,
        TransferPhase::TargetCatchingUp
            | TransferPhase::CatchupPublished
            | TransferPhase::TargetReady
            | TransferPhase::CatalogCommitted
    ) {
        return Err("transfer is not ready for range catalog publication".into());
    }
    let catalog = load_current(control)
        .await?
        .ok_or_else(|| "range catalog is not published".to_string())?;
    if let Some(marker) = catalog
        .pages
        .iter()
        .flat_map(|page| &page.entries)
        .find(|entry| transfer_source_matches(entry, transition))
        .and_then(|entry| entry.transition_id)
    {
        let key = ChunkKvSplitKey {
            transition_id: marker,
        }
        .to_path();
        if control
            .get(key.as_bytes())
            .await
            .map_err(|e| e.to_string())?
            .value
            .is_some()
        {
            return Err("single-partition transfer cannot supersede a marked split".into());
        }
    }
    let desired = transfer_entry(transition);
    if publication_complete(
        &catalog.pages,
        std::slice::from_ref(&desired),
        transition.transition_id,
    )? {
        return Ok(catalog.head.generation);
    }
    let advancing = matches!(
        transition.phase,
        TransferPhase::TargetReady | TransferPhase::CatalogCommitted
    );
    // Lease-excluded recovery reopens the original artifacts and moves directly
    // to TargetReady. It does not publish a catching-up assignment first.
    let direct_recovery = advancing
        && matches!(
            transition.release_proof,
            Some(AuthorityReleaseProof::LeaseExpired { .. })
        )
        && exact_entries(&catalog.pages, |entry| transfer_source_matches(entry, transition)) == 1;
    reject_reused_transition_id(
        &catalog.pages,
        transition.transition_id,
        usize::from(advancing && !direct_recovery),
    )?;
    let source = |entry: &ChunkKvRangeCatalogEntry| {
        let source_serving = transfer_source_matches(entry, transition);
        let target_catching_up = entry.owner.instance_id == transition.target.instance_id
            && entry.owner_epoch == transition.target_epoch
            && entry.state == ChunkKvRangeCatalogPartitionState::TargetCatchingUp
            && entry.artifact == transition.target_artifact
            && entry.transition_id == Some(transition.transition_id);
        entry.partition_id == transition.partition_id
            && entry.range == transition.range
            && if advancing && !direct_recovery {
                target_catching_up
            } else {
                source_serving
            }
    };
    let (head, pages) = replace_one(catalog.head, catalog.pages, source, vec![desired])?;
    publish(control, head, pages, catalog.head_revision).await
}

fn transfer_source_matches(entry: &ChunkKvRangeCatalogEntry, transition: &TransferTransition) -> bool {
    entry.partition_id == transition.partition_id
        && entry.range == transition.range
        && entry.owner.instance_id == transition.source.instance_id
        && entry.owner_epoch == transition.source_epoch
        && entry.state == ChunkKvRangeCatalogPartitionState::Serving
        && entry.artifact == transition.artifact
        && (entry.transition_id.is_none()
            || entry.artifact.tail_overlay.is_none()
            || matches!(
                transition.release_proof,
                Some(AuthorityReleaseProof::LeaseExpired { .. })
            ))
        && entry.transition_id != Some(transition.transition_id)
}

pub async fn publish_materialized_partition(
    control: &Group0ControlPlane,
    expected: &ChunkKvRangeCatalogEntry,
) -> Result<u64, String> {
    let partition_id = expected.partition_id;
    let catalog = load_current(control)
        .await?
        .ok_or_else(|| "range catalog is not published".to_string())?;
    let Some(current) = catalog
        .pages
        .iter()
        .flat_map(|page| &page.entries)
        .find(|entry| entry.partition_id == partition_id)
        .cloned()
    else {
        return Err("materialized partition is absent from the catalog".into());
    };
    if current.artifact.tail_overlay.is_none() {
        return Ok(catalog.head.generation);
    }
    if &current != expected {
        return Err("materialized split assignment changed before publication".into());
    }
    let transition_id = current
        .transition_id
        .ok_or_else(|| "materialized split child has no transition identity".to_string())?;
    validate_materialized_split(control, &catalog.pages, transition_id).await?;
    let (head, pages) = release_materialized_split(catalog.head, catalog.pages, transition_id, partition_id)?;
    publish(control, head, pages, catalog.head_revision).await
}

async fn validate_materialized_split(
    control: &Group0ControlPlane,
    pages: &[ChunkKvRangeCatalogPage],
    transition_id: crowdb_protocol::chunk_kv::Id128,
) -> Result<(), String> {
    let path = ChunkKvSplitKey { transition_id }.to_path();
    let read = control
        .get(path.as_bytes())
        .await
        .map_err(|error| error.to_string())?;
    let bytes = read.value.ok_or("materialized split transition is absent")?;
    let transition: SplitTransition = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
    transition.validate().map_err(|error| error.to_string())?;
    if transition.transition_id != transition_id
        || !matches!(
            transition.phase,
            SplitPhase::ChildPrepared | SplitPhase::CatalogCommitted
        )
    {
        return Err("materialized split transition is not published".into());
    }
    marked_pair(pages, &transition)?;
    Ok(())
}

pub(super) fn marked_pair<'a>(
    pages: &'a [ChunkKvRangeCatalogPage],
    split: &SplitTransition,
) -> Result<(&'a ChunkKvRangeCatalogEntry, &'a ChunkKvRangeCatalogEntry), String> {
    let mut entries = pages
        .iter()
        .flat_map(|page| &page.entries)
        .filter(|entry| entry.transition_id == Some(split.transition_id));
    // Catalog range order puts the retained parent immediately before its child.
    match (entries.next(), entries.next(), entries.next()) {
        (Some(parent), Some(child), None) if split.matches_marked_pair(parent, child) => Ok((parent, child)),
        _ => Err("materialized split must retain both exact marked assignments".into()),
    }
}

pub(super) async fn reassign_split(
    control: &Group0ControlPlane,
    catalog: VersionedRangeCatalog,
    split: &SplitTransition,
    target: &crowdb_protocol::chunk_kv::OwnerDescriptor,
) -> Result<(), String> {
    marked_pair(&catalog.pages, split)?;
    let generation = catalog
        .head
        .generation
        .checked_add(1)
        .ok_or("range catalog generation overflowed")?;
    let mut pages = catalog.pages;
    for page in &mut pages {
        for entry in &mut page.entries {
            if entry.transition_id == Some(split.transition_id) {
                entry.owner.clone_from(target);
                entry.owner_epoch = entry
                    .owner_epoch
                    .checked_add(1)
                    .ok_or("split owner epoch overflowed")?;
                page.generation = generation;
            }
        }
    }
    let (head, pages) = seal_changed_pages(catalog.head, pages, generation)?;
    publish(control, head, pages, catalog.head_revision).await?;
    Ok(())
}

pub async fn publish_materialized_transfer(
    control: &Group0ControlPlane,
    expected: &ChunkKvRangeCatalogEntry,
) -> Result<u64, String> {
    let catalog = load_current(control)
        .await?
        .ok_or_else(|| "range catalog is not published".to_string())?;
    let Some(current) = catalog
        .pages
        .iter()
        .flat_map(|page| &page.entries)
        .find(|entry| entry.partition_id == expected.partition_id)
    else {
        return Err("materialized transfer target is absent from the catalog".into());
    };
    if current.artifact.tail_overlay.is_none() && current.transition_id.is_none() {
        return Ok(catalog.head.generation);
    }
    if current != expected {
        return Err("materialized transfer assignment changed before publication".into());
    }
    let transition_id = current
        .transition_id
        .ok_or_else(|| "materialized transfer target has no transition identity".to_string())?;
    let (head, pages) =
        release_materialized_transfer(catalog.head, catalog.pages, transition_id, expected.partition_id)?;
    publish(control, head, pages, catalog.head_revision).await
}

fn release_materialized_transfer(
    head: ChunkKvRangeCatalogHead,
    mut pages: Vec<ChunkKvRangeCatalogPage>,
    transition_id: crowdb_protocol::chunk_kv::Id128,
    partition_id: crowdb_protocol::chunk_kv::Id128,
) -> Result<(ChunkKvRangeCatalogHead, Vec<ChunkKvRangeCatalogPage>), String> {
    let generation = head
        .generation
        .checked_add(1)
        .ok_or_else(|| "range catalog generation overflowed".to_string())?;
    let mut matched = 0;
    for page in &mut pages {
        let mut changed = false;
        for entry in &mut page.entries {
            if entry.transition_id != Some(transition_id) {
                continue;
            }
            matched += 1;
            if entry.partition_id != partition_id {
                return Err("materialized transfer target identity is inconsistent".into());
            }
            entry.artifact.tail_overlay = None;
            entry.transition_id = None;
            changed = true;
        }
        if changed {
            page.generation = generation;
            page.seal().map_err(|error| error.to_string())?;
        }
    }
    if matched != 1 {
        return Err("materialized transfer must match exactly one catalog entry".into());
    }
    let mut references = head.pages;
    for page in pages.iter().filter(|page| page.generation == generation) {
        let reference = references
            .iter_mut()
            .find(|reference| reference.page_index == page.page_index)
            .ok_or_else(|| "changed range catalog page has no head reference".to_string())?;
        *reference = page_reference(page)?;
    }
    let mut next = ChunkKvRangeCatalogHead {
        generation,
        previous_generation: Some(head.generation),
        pages: references,
        checksum: [0; 32],
    };
    next.seal().map_err(|error| error.to_string())?;
    next.validate_pages(&pages).map_err(|error| error.to_string())?;
    Ok((next, pages))
}

fn release_materialized_split(
    head: ChunkKvRangeCatalogHead,
    mut pages: Vec<ChunkKvRangeCatalogPage>,
    transition_id: crowdb_protocol::chunk_kv::Id128,
    partition_id: crowdb_protocol::chunk_kv::Id128,
) -> Result<(ChunkKvRangeCatalogHead, Vec<ChunkKvRangeCatalogPage>), String> {
    let generation = head
        .generation
        .checked_add(1)
        .ok_or_else(|| "range catalog generation overflowed".to_string())?;
    let mut matched = 0;
    let mut partition_matched = false;
    for page in &mut pages {
        let mut changed = false;
        for entry in &mut page.entries {
            if entry.transition_id != Some(transition_id) {
                continue;
            }
            matched += 1;
            if entry.partition_id == partition_id {
                if entry.artifact.tail_overlay.is_none() {
                    return Err("materialized split partition overlay is absent".into());
                }
                entry.artifact.tail_overlay = None;
                partition_matched = true;
                changed = true;
            }
        }
        if changed {
            page.generation = generation;
        }
    }
    if matched != 2 || !partition_matched {
        return Err("materialized split must match both marked partitions".into());
    }
    let all_materialized = pages
        .iter()
        .flat_map(|page| &page.entries)
        .filter(|entry| entry.transition_id == Some(transition_id))
        .all(|entry| entry.artifact.tail_overlay.is_none());
    if all_materialized {
        for page in &mut pages {
            let mut changed = false;
            for entry in &mut page.entries {
                if entry.transition_id == Some(transition_id) {
                    entry.transition_id = None;
                    changed = true;
                }
            }
            if changed {
                page.generation = generation;
            }
        }
    }
    seal_changed_pages(head, pages, generation)
}

fn seal_changed_pages(
    head: ChunkKvRangeCatalogHead,
    mut pages: Vec<ChunkKvRangeCatalogPage>,
    generation: u64,
) -> Result<(ChunkKvRangeCatalogHead, Vec<ChunkKvRangeCatalogPage>), String> {
    for page in pages.iter_mut().filter(|page| page.generation == generation) {
        page.seal().map_err(|error| error.to_string())?;
    }
    let mut references = head.pages;
    for page in pages.iter().filter(|page| page.generation == generation) {
        let reference = references
            .iter_mut()
            .find(|reference| reference.page_index == page.page_index)
            .ok_or_else(|| "changed range catalog page has no head reference".to_string())?;
        *reference = page_reference(page)?;
    }
    let mut next = ChunkKvRangeCatalogHead {
        generation,
        previous_generation: Some(head.generation),
        pages: references,
        checksum: [0; 32],
    };
    next.seal().map_err(|error| error.to_string())?;
    next.validate_pages(&pages).map_err(|error| error.to_string())?;
    Ok((next, pages))
}

pub async fn publish_split(
    control: &Group0ControlPlane,
    transition: &SplitTransition,
) -> Result<u64, String> {
    transition.validate().map_err(|error| error.to_string())?;
    if !matches!(
        transition.phase,
        SplitPhase::ChildPrepared | SplitPhase::CatalogCommitted
    ) {
        return Err("split is not ready for range catalog publication".into());
    }
    let catalog = load_current(control)
        .await?
        .ok_or_else(|| "range catalog is not published".to_string())?;
    let desired = split_entries(transition);
    if publication_complete(&catalog.pages, &desired, transition.transition_id)? {
        return Ok(catalog.head.generation);
    }
    reject_reused_transition_id(&catalog.pages, transition.transition_id, 0)?;
    let parent = |entry: &ChunkKvRangeCatalogEntry| {
        entry.partition_id == transition.parent_id
            && entry.range == transition.parent_range
            && entry.owner.instance_id == transition.parent_owner.instance_id
            && entry.owner_epoch == transition.parent_epoch
            && entry.state == ChunkKvRangeCatalogPartitionState::Serving
            && entry.artifact == transition.parent_artifact
    };
    let (head, pages) = replace_one(catalog.head, catalog.pages, parent, desired)?;
    publish(control, head, pages, catalog.head_revision).await
}

async fn publish(
    control: &Group0ControlPlane,
    head: ChunkKvRangeCatalogHead,
    pages: Vec<ChunkKvRangeCatalogPage>,
    expected_head_revision: u64,
) -> Result<u64, String> {
    let generation = head.generation;
    let head_path = ChunkKvRangeCatalogHeadKey.to_path();
    for page in pages.iter().filter(|page| page.generation == generation) {
        let path = ChunkKvRangeCatalogPageKey {
            generation: page.generation,
            page_index: page.page_index,
        }
        .to_path();
        let encoded = serde_json::to_vec(page).map_err(|error| error.to_string())?;
        match control
            .compare_and_put(Bytes::from(path.clone()), Bytes::from(encoded.clone()), 0)
            .await
        {
            Ok(_) => {}
            Err(KvGroupOperationError::CompareFailed { .. }) => {
                let read = control
                    .get(path.as_bytes())
                    .await
                    .map_err(|error| operation_error(&error))?;
                let stored: ChunkKvRangeCatalogPage = serde_json::from_slice(
                    read.value
                        .as_deref()
                        .ok_or_else(|| "immutable range catalog page disappeared".to_string())?,
                )
                .map_err(|error| error.to_string())?;
                if stored != *page {
                    replace_abandoned_page(control, &head_path, expected_head_revision, path, encoded)
                        .await?;
                }
            }
            Err(error) => return Err(error.to_string()),
        }
    }
    let encoded = serde_json::to_vec(&head).map_err(|error| error.to_string())?;
    match control
        .compare_and_put(
            Bytes::from(head_path.clone()),
            Bytes::from(encoded),
            expected_head_revision,
        )
        .await
    {
        Ok(_) => Ok(generation),
        Err(KvGroupOperationError::CompareFailed { .. }) => {
            let current = load_current(control).await?;
            if current.as_ref().is_some_and(|catalog| catalog.head == head) {
                Ok(generation)
            } else {
                Err("range catalog head changed concurrently".into())
            }
        }
        Err(error) => Err(error.to_string()),
    }
}

/// Replaces a page of the generation being published that another
/// publication wrote before it failed to move the head.
///
/// A publication writes its pages before the head, so one that stops in
/// between leaves pages of the next generation that no head names, and the
/// publication that follows may be a different one. While the head keeps the
/// revision this publication started from, it is still the previous
/// generation and names no page of this one, so the stored page is such a
/// leftover. The write is conditional on that revision: a head that moved
/// may name the stored page, and then it stays as it is.
async fn replace_abandoned_page(
    control: &Group0ControlPlane,
    head_path: &str,
    expected_head_revision: u64,
    path: String,
    encoded: Vec<u8>,
) -> Result<(), String> {
    let replacement = [KvGroupMutation::Put {
        key: Bytes::from(path.clone()),
        value: Bytes::from(encoded),
    }];
    match control
        .compare_and_batch(
            &replacement,
            Bytes::from(head_path.to_owned()),
            expected_head_revision,
        )
        .await
    {
        Ok(_) => {
            tracing::warn!(page = %path, "replaced a range catalog page an abandoned publication left");
            Ok(())
        }
        Err(KvGroupOperationError::CompareFailed { .. }) => {
            Err("range catalog head changed concurrently".into())
        }
        Err(error) => Err(error.to_string()),
    }
}

fn transfer_entry(transition: &TransferTransition) -> ChunkKvRangeCatalogEntry {
    ChunkKvRangeCatalogEntry {
        partition_id: transition.partition_id,
        range: transition.range.clone(),
        owner: transition.target.clone(),
        owner_epoch: transition.target_epoch,
        state: if matches!(
            transition.phase,
            TransferPhase::TargetCatchingUp | TransferPhase::CatchupPublished
        ) {
            ChunkKvRangeCatalogPartitionState::TargetCatchingUp
        } else {
            ChunkKvRangeCatalogPartitionState::Serving
        },
        artifact: transition.target_artifact.clone(),
        transition_id: Some(transition.transition_id),
    }
}

fn split_entries(transition: &SplitTransition) -> Vec<ChunkKvRangeCatalogEntry> {
    vec![
        ChunkKvRangeCatalogEntry {
            partition_id: transition.parent_id,
            range: crowdb_protocol::chunk_kv::KeyRange {
                start: transition.parent_range.start.clone(),
                end: Some(transition.split_key.clone()),
            },
            owner: transition.preparing_owner().clone(),
            owner_epoch: transition.retained_writer_epoch(),
            state: ChunkKvRangeCatalogPartitionState::Serving,
            artifact: transition.retained_parent_artifact.clone(),
            transition_id: Some(transition.transition_id),
        },
        ChunkKvRangeCatalogEntry {
            partition_id: transition.child.partition_id,
            range: transition.child.range.clone(),
            owner: transition.child_writer_owner().clone(),
            owner_epoch: transition.child_writer_epoch(),
            state: ChunkKvRangeCatalogPartitionState::Serving,
            artifact: transition.child.artifact.clone(),
            transition_id: Some(transition.transition_id),
        },
    ]
}

fn replace_one<F>(
    head: ChunkKvRangeCatalogHead,
    mut pages: Vec<ChunkKvRangeCatalogPage>,
    matches: F,
    replacement: Vec<ChunkKvRangeCatalogEntry>,
) -> Result<(ChunkKvRangeCatalogHead, Vec<ChunkKvRangeCatalogPage>), String>
where
    F: Fn(&ChunkKvRangeCatalogEntry) -> bool,
{
    let mut found = None;
    for (page_offset, page) in pages.iter().enumerate() {
        for (entry_offset, entry) in page.entries.iter().enumerate() {
            if matches(entry) && found.replace((page_offset, entry_offset)).is_some() {
                return Err("range catalog transition matched multiple entries".into());
            }
        }
    }
    let (page_offset, entry_offset) =
        found.ok_or_else(|| "range catalog transition source is missing".to_string())?;
    let generation = head
        .generation
        .checked_add(1)
        .ok_or_else(|| "range catalog generation overflowed".to_string())?;
    let changed = &mut pages[page_offset];
    changed.generation = generation;
    changed.entries.splice(entry_offset..=entry_offset, replacement);
    changed.seal().map_err(|error| error.to_string())?;
    let mut references = head.pages;
    references[page_offset] = page_reference(changed)?;
    let mut next = ChunkKvRangeCatalogHead {
        generation,
        previous_generation: Some(head.generation),
        pages: references,
        checksum: [0; 32],
    };
    next.seal().map_err(|error| error.to_string())?;
    next.validate_pages(&pages).map_err(|error| error.to_string())?;
    Ok((next, pages))
}

fn page_reference(page: &ChunkKvRangeCatalogPage) -> Result<ChunkKvRangeCatalogPageRef, String> {
    Ok(ChunkKvRangeCatalogPageRef {
        page_generation: page.generation,
        page_index: page.page_index,
        first_key: page
            .entries
            .first()
            .ok_or_else(|| "range catalog page became empty".to_string())?
            .range
            .start
            .clone(),
        page_checksum: page.checksum,
    })
}

fn exact_entries<F>(pages: &[ChunkKvRangeCatalogPage], matches: F) -> usize
where
    F: Fn(&ChunkKvRangeCatalogEntry) -> bool,
{
    pages
        .iter()
        .flat_map(|page| &page.entries)
        .filter(|entry| matches(entry))
        .count()
}

fn publication_complete(
    pages: &[ChunkKvRangeCatalogPage],
    desired: &[ChunkKvRangeCatalogEntry],
    transition_id: crowdb_protocol::chunk_kv::Id128,
) -> Result<bool, String> {
    if !desired
        .iter()
        .all(|wanted| exact_entries(pages, |entry| published_assignment_matches(entry, wanted)) == 1)
    {
        return Ok(false);
    }
    let retained_markers = desired
        .iter()
        .map(|wanted| {
            exact_entries(pages, |entry| {
                entry.transition_id == Some(transition_id) && published_assignment_matches(entry, wanted)
            })
        })
        .sum();
    reject_reused_transition_id(pages, transition_id, retained_markers)?;
    Ok(true)
}

fn published_assignment_matches(
    current: &ChunkKvRangeCatalogEntry,
    desired: &ChunkKvRangeCatalogEntry,
) -> bool {
    // Connections may move while ownership and the fixed transition stay intact.
    let mut current = current.clone();
    if current.owner.instance_id == desired.owner.instance_id {
        current.owner.rpc_endpoint.clone_from(&desired.owner.rpc_endpoint);
    }
    if current == *desired {
        return true;
    }
    // Materialization may advance the catalog after publication but before its
    // separate durable transition-status write. Preserve that newer catalog.
    if desired.state != ChunkKvRangeCatalogPartitionState::Serving
        || current.artifact.tail_overlay.is_some()
        || current
            .transition_id
            .is_some_and(|id| Some(id) != desired.transition_id)
    {
        return false;
    }
    let mut materialized = current;
    materialized
        .artifact
        .tail_overlay
        .clone_from(&desired.artifact.tail_overlay);
    materialized.transition_id = desired.transition_id;
    materialized == *desired
}

fn reject_reused_transition_id(
    pages: &[ChunkKvRangeCatalogPage],
    transition_id: crowdb_protocol::chunk_kv::Id128,
    expected: usize,
) -> Result<(), String> {
    let actual = exact_entries(pages, |entry| entry.transition_id == Some(transition_id));
    if actual == expected {
        Ok(())
    } else {
        Err("range catalog transition identity was reused".into())
    }
}

fn operation_error(error: &KvGroupOperationError) -> String {
    error.to_string()
}

#[cfg(test)]
mod tests {
    use crowdb_protocol::chunk_kv::{
        Id128, KeyRange, OwnerDescriptor, PartitionArtifact, TailOverlayArtifact,
    };
    use crowdb_protocol::chunk_stream::StreamName;

    use super::*;

    #[test]
    fn materialization_releases_each_overlay_before_completed_split_identity() {
        let transition_id = Id128 { high: 7, low: 8 };
        let parent_id = Id128 { high: 1, low: 1 };
        let child_id = Id128 { high: 1, low: 2 };
        let child = ChunkKvRangeCatalogEntry {
            partition_id: child_id,
            range: KeyRange {
                start: b"m".to_vec(),
                end: None,
            },
            owner: OwnerDescriptor {
                instance_id: 3,
                rpc_endpoint: "127.0.0.1:9003".into(),
            },
            owner_epoch: 4,
            state: ChunkKvRangeCatalogPartitionState::Serving,
            artifact: PartitionArtifact {
                tree_id: 5,
                stream_name: StreamName { high: 6, low: 7 },
                tail_overlay: Some(TailOverlayArtifact {
                    source_partition_id: Id128 { high: 9, low: 10 },
                    source_epoch: 3,
                    source_stream_name: StreamName { high: 11, low: 12 },
                    source_stream_generation: 1,
                    replay_offset: 0,
                    cutover_offset: 16,
                    base_root_manifest_generation: 1,
                    base_tree_manifest: 1,
                    base_applied_seq: 2,
                    cutover_seq: 3,
                    target_stream_start_seq: 4,
                }),
            },
            transition_id: Some(transition_id),
        };
        let mut parent = child.clone();
        parent.partition_id = parent_id;
        parent.range = KeyRange {
            start: Vec::new(),
            end: Some(b"m".to_vec()),
        };
        parent.artifact.tree_id = 4;
        let mut page = ChunkKvRangeCatalogPage {
            generation: 1,
            page_index: 0,
            entries: vec![parent, child],
            checksum: [0; 32],
        };
        page.seal().unwrap();
        let mut head = ChunkKvRangeCatalogHead {
            generation: 1,
            previous_generation: None,
            pages: vec![page_reference(&page).unwrap()],
            checksum: [0; 32],
        };
        head.seal().unwrap();

        let (head, pages) = release_materialized_split(head, vec![page], transition_id, parent_id).unwrap();
        let parent = pages[0]
            .entries
            .iter()
            .find(|entry| entry.partition_id == parent_id)
            .unwrap();
        let child = pages[0]
            .entries
            .iter()
            .find(|entry| entry.partition_id == child_id)
            .unwrap();
        assert!(parent.artifact.tail_overlay.is_none());
        assert!(child.artifact.tail_overlay.is_some());
        assert_eq!(parent.transition_id, Some(transition_id));
        assert_eq!(child.transition_id, Some(transition_id));

        let (_, pages) = release_materialized_split(head, pages, transition_id, child_id).unwrap();

        assert!(pages[0]
            .entries
            .iter()
            .all(|entry| entry.artifact.tail_overlay.is_none() && entry.transition_id.is_none()));
    }

    #[test]
    fn materialization_releases_one_completed_transfer_identity() {
        let transition_id = Id128 { high: 17, low: 18 };
        let partition_id = Id128 { high: 2, low: 1 };
        let mut entry = ChunkKvRangeCatalogEntry {
            partition_id,
            range: KeyRange {
                start: Vec::new(),
                end: None,
            },
            owner: OwnerDescriptor {
                instance_id: 3,
                rpc_endpoint: "127.0.0.1:9003".into(),
            },
            owner_epoch: 4,
            state: ChunkKvRangeCatalogPartitionState::Serving,
            artifact: PartitionArtifact {
                tree_id: 5,
                stream_name: StreamName { high: 6, low: 7 },
                tail_overlay: Some(TailOverlayArtifact {
                    source_partition_id: partition_id,
                    source_epoch: 3,
                    source_stream_name: StreamName { high: 8, low: 9 },
                    source_stream_generation: 1,
                    replay_offset: 0,
                    cutover_offset: 16,
                    base_root_manifest_generation: 1,
                    base_tree_manifest: 1,
                    base_applied_seq: 2,
                    cutover_seq: 3,
                    target_stream_start_seq: 4,
                }),
            },
            transition_id: Some(transition_id),
        };
        let mut page = ChunkKvRangeCatalogPage {
            generation: 1,
            page_index: 0,
            entries: vec![entry.clone()],
            checksum: [0; 32],
        };
        page.seal().unwrap();
        let mut head = ChunkKvRangeCatalogHead {
            generation: 1,
            previous_generation: None,
            pages: vec![page_reference(&page).unwrap()],
            checksum: [0; 32],
        };
        head.seal().unwrap();

        let (head, pages) =
            release_materialized_transfer(head, vec![page], transition_id, partition_id).unwrap();
        entry.artifact.tail_overlay = None;
        entry.transition_id = None;
        assert_eq!(head.generation, 2);
        assert_eq!(pages[0].entries, vec![entry]);
    }

    /// Two publications start from the same head. The one that comes second
    /// finds the page of the first under its key; the head has moved and
    /// names that page, so it is not a leftover and stays as it is.
    #[tokio::test]
    async fn a_page_the_moved_head_names_is_not_replaced() {
        use crowdb_paxos_kv::cluster::group::PxGroup;
        use crowdb_paxos_kv::cluster::{PxKvStore, PxLocalReplica, PxLocalReplicaRole};

        let store = std::sync::Arc::new(PxKvStore::new(0, "127.0.0.1:0".parse().unwrap()));
        store.add_group(PxGroup::new(
            0,
            PxLocalReplica::new(1, PxLocalReplicaRole::Leader),
        ));
        let control = Group0ControlPlane::acquire(&store).await.unwrap();
        let entry = ChunkKvRangeCatalogEntry {
            partition_id: Id128 { high: 2, low: 1 },
            range: KeyRange {
                start: Vec::new(),
                end: None,
            },
            owner: OwnerDescriptor {
                instance_id: 3,
                rpc_endpoint: "127.0.0.1:9003".into(),
            },
            owner_epoch: 4,
            state: ChunkKvRangeCatalogPartitionState::Serving,
            artifact: PartitionArtifact {
                tree_id: 5,
                stream_name: StreamName { high: 6, low: 7 },
                tail_overlay: None,
            },
            transition_id: None,
        };
        let mut page = ChunkKvRangeCatalogPage {
            generation: 1,
            page_index: 0,
            entries: vec![entry.clone()],
            checksum: [0; 32],
        };
        page.seal().unwrap();
        let mut head = ChunkKvRangeCatalogHead {
            generation: 1,
            previous_generation: None,
            pages: vec![page_reference(&page).unwrap()],
            checksum: [0; 32],
        };
        head.seal().unwrap();
        let page_path = |generation| {
            ChunkKvRangeCatalogPageKey {
                generation,
                page_index: 0,
            }
            .to_path()
        };
        control
            .compare_and_put(
                Bytes::from(page_path(1)),
                Bytes::from(serde_json::to_vec(&page).unwrap()),
                0,
            )
            .await
            .unwrap();
        control
            .compare_and_put(
                Bytes::from(ChunkKvRangeCatalogHeadKey.to_path()),
                Bytes::from(serde_json::to_vec(&head).unwrap()),
                0,
            )
            .await
            .unwrap();
        let start = load_current(&control).await.unwrap().unwrap();
        let successor = |owner_epoch| {
            let mut next = entry.clone();
            next.owner_epoch = owner_epoch;
            replace_one(head.clone(), vec![page.clone()], |_| true, vec![next]).unwrap()
        };

        let (first_head, first_pages) = successor(5);
        publish(
            &control,
            first_head.clone(),
            first_pages.clone(),
            start.head_revision,
        )
        .await
        .unwrap();
        let (second_head, second_pages) = successor(6);
        let error = publish(&control, second_head, second_pages, start.head_revision)
            .await
            .unwrap_err();

        assert_eq!(error, "range catalog head changed concurrently");
        let current = load_current(&control).await.unwrap().unwrap();
        assert_eq!(current.head, first_head);
        assert_eq!(current.pages, first_pages);
    }
}
