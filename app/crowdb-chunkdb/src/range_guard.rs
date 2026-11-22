// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Immutable service hash slot admission snapshots, independent of storage destinations.

use arc_swap::ArcSwapOption;
use crowdb_paxos_kv_client::{ChunkHashSlotMapClient, PaxosKvClient};
use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotBitmap, ChunkHashSlotMap, CHUNK_HASH_SLOT_COUNT,
};
use crowdb_protocol::common::ChunkId;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq)]
struct OwnedHashSlots {
    generation: u64,
    instance_id: u64,
    hash_slots: ChunkHashSlotBitmap,
    epochs: Option<Box<[u64; CHUNK_HASH_SLOT_COUNT as usize]>>,
}

tokio::task_local! {
    static EXECUTION: ExecutionAuthority;
}

/// Immutable authority captured before an execution's first asynchronous step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionAuthority(Option<Arc<OwnedHashSlots>>);

impl ExecutionAuthority {
    pub(crate) fn cache_epoch(id: &ChunkId) -> Option<(u64, u64)> {
        EXECUTION
            .try_with(|execution| {
                execution.0.as_ref().and_then(|owned| {
                    owned.epochs.as_ref().map(|epochs| {
                        (
                            owned.instance_id,
                            epochs[usize::from(ChunkHashSlot::for_chunk(id).value())],
                        )
                    })
                })
            })
            .ok()
            .flatten()
    }
    pub async fn scope<F: std::future::Future>(self, future: F) -> F::Output {
        EXECUTION.scope(self, future).await
    }
}

#[derive(Debug, Clone, thiserror::Error)]
#[error("chunk hash slot {bucket} is not owned by this instance")]
pub struct NotMyRange {
    pub bucket: u16,
}

#[derive(Default)]
pub struct RangeGuard {
    owned: ArcSwapOption<OwnedHashSlots>,
}

impl RangeGuard {
    #[must_use]
    pub fn capture(&self) -> ExecutionAuthority {
        EXECUTION
            .try_with(Clone::clone)
            .unwrap_or_else(|_| ExecutionAuthority(self.owned.load_full()))
    }

    /// Local, allocation-free submission check. Already submitted work is not drained.
    /// Only this hash slot's owner/epoch matters, never the map publication generation.
    pub fn check_submission(&self, id: &ChunkId, captured: &ExecutionAuthority) -> Result<(), NotMyRange> {
        let hash_slot = ChunkHashSlot::for_chunk(id);
        let current = self.owned.load();
        let valid = match (&captured.0, current.as_ref()) {
            (Some(before), Some(after)) => {
                before.instance_id == after.instance_id
                    && before.hash_slots.contains(hash_slot)
                    && after.hash_slots.contains(hash_slot)
                    && match (&before.epochs, &after.epochs) {
                        (None, None) => true,
                        (Some(a), Some(b)) => {
                            a[usize::from(hash_slot.value())] == b[usize::from(hash_slot.value())]
                        }
                        _ => false,
                    }
            }
            _ => false,
        };
        if valid {
            Ok(())
        } else {
            Err(NotMyRange {
                bucket: hash_slot.value(),
            })
        }
    }

    /// Install complete dynamic authority; incarnation is diagnostic, not admission.
    /// Restart/regrant must durably advance each affected hash slot epoch before serving.
    pub fn install_dynamic(
        &self,
        map: &ChunkHashSlotMap<ChunkHashSlotAuthority>,
        instance_id: u64,
    ) -> crowdb_paxos_kv_client::Result<()> {
        let hash_slots = ChunkHashSlot::all()
            .filter(|hash_slot| map.owner(*hash_slot).instance_id() == instance_id)
            .collect();
        let mut epochs = Box::new([0; CHUNK_HASH_SLOT_COUNT as usize]);
        for hash_slot in ChunkHashSlot::all() {
            epochs[usize::from(hash_slot.value())] = map.owner(hash_slot).generation();
        }
        let replacement = Arc::new(OwnedHashSlots {
            generation: map.head().generation,
            instance_id,
            hash_slots,
            epochs: Some(epochs),
        });
        loop {
            let current = self.owned.load_full();
            if let Some(before) = &current {
                if before.instance_id != instance_id
                    || before.epochs.is_none()
                    || replacement.generation < before.generation
                {
                    return Err(invalid(
                        "dynamic authority cannot replace fixed or newer authority",
                    ));
                }
                let old_epochs = before.epochs.as_ref().expect("dynamic snapshot has epochs");
                let new_epochs = replacement.epochs.as_ref().expect("dynamic snapshot has epochs");
                for hash_slot in ChunkHashSlot::all() {
                    let index = usize::from(hash_slot.value());
                    if new_epochs[index] < old_epochs[index]
                        || (before.hash_slots.contains(hash_slot)
                            != replacement.hash_slots.contains(hash_slot)
                            && new_epochs[index] <= old_epochs[index])
                    {
                        return Err(invalid(
                            "hash slot epoch rollback or owner change without advancement",
                        ));
                    }
                }
                if replacement.generation == before.generation && **before != *replacement {
                    return Err(invalid("conflicting authority at the same generation"));
                }
            }
            let previous = self
                .owned
                .compare_and_swap(&current, Some(Arc::clone(&replacement)));
            if match (&*previous, &current) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            } {
                return Ok(());
            }
        }
    }
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Empty and uninitialized owners never admit chunk work.
    ///
    /// # Errors
    /// Returns the rejected hash slot when this instance has no authority for it.
    pub fn check(&self, chunk_id: &ChunkId) -> Result<(), NotMyRange> {
        let hash_slot = ChunkHashSlot::for_chunk(chunk_id);
        if self
            .owned
            .load()
            .as_ref()
            .is_some_and(|owned| owned.hash_slots.contains(hash_slot))
        {
            Ok(())
        } else {
            Err(NotMyRange {
                bucket: hash_slot.value(),
            })
        }
    }

    /// Install a bitmap without per-hash-slot epochs, for tests of what an owned
    /// hash slot admits.
    ///
    /// # Errors
    /// Rejects a second, different assignment.
    #[cfg(feature = "test-util")]
    pub fn install(
        &self,
        map: &ChunkHashSlotMap<u64>,
        instance_id: u64,
    ) -> crowdb_paxos_kv_client::Result<()> {
        let binding = map
            .bindings()
            .iter()
            .find(|binding| binding.owner == instance_id)
            .map_or_else(ChunkHashSlotBitmap::default, |binding| binding.hash_slots.clone());
        let replacement = Arc::new(OwnedHashSlots {
            generation: map.head().generation,
            instance_id,
            hash_slots: binding,
            epochs: None,
        });
        loop {
            let current = self.owned.load_full();
            if let Some(current) = &current {
                return if **current == *replacement {
                    Ok(())
                } else {
                    Err(invalid(
                        "service hash slot assignment is fixed; handoff is required",
                    ))
                };
            }
            let previous = self
                .owned
                .compare_and_swap(&current, Some(Arc::clone(&replacement)));
            if previous.is_none() {
                return Ok(());
            }
        }
    }

    /// Reload the complete service authority; endpoint changes are separate.
    ///
    /// # Errors
    /// Returns read or validation errors, and an error for a map whose
    /// per-hash-slot epochs were never published.
    pub async fn load_from_group0(
        &self,
        kv: &Arc<PaxosKvClient>,
        instance_id: u64,
    ) -> crowdb_paxos_kv_client::Result<()> {
        let maps = ChunkHashSlotMapClient::new(Arc::clone(kv));
        let snapshot = maps
            .read_dynamic_service_snapshot()
            .await?
            .ok_or_else(|| invalid("service hash slot epochs are not initialized"))?;
        self.install_dynamic(snapshot.authority(), instance_id)
    }

    /// Immutable fixed-layout authority used to bound maintenance scans.
    #[must_use]
    pub fn owned_hash_slots(&self) -> ChunkHashSlotBitmap {
        self.owned
            .load()
            .as_ref()
            .map_or_else(ChunkHashSlotBitmap::default, |owned| owned.hash_slots.clone())
    }

    #[must_use]
    pub fn owned_bucket_count(&self) -> u64 {
        self.owned.load().as_ref().map_or(0, |owned| {
            u64::try_from(owned.hash_slots.hash_slots().count()).unwrap_or(0)
        })
    }

    #[must_use]
    pub fn quota_share(&self, total: u64) -> u64 {
        let scaled =
            u128::from(total) * u128::from(self.owned_bucket_count()) / u128::from(CHUNK_HASH_SLOT_COUNT);
        u64::try_from(scaled).unwrap_or(u64::MAX)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.owned
            .load()
            .as_ref()
            .map_or(true, |owned| owned.hash_slots.is_empty())
    }

    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.owned.load().is_some()
    }

    #[cfg(feature = "test-util")]
    pub fn replace_for_tests(&self, ranges: &[OwnedRange]) {
        let hash_slots = ChunkHashSlot::all()
            .filter(|hash_slot| {
                ranges
                    .iter()
                    .any(|range| hash_slot.value() >= range.start && hash_slot.value() <= range.end)
            })
            .collect();
        self.owned.store(Some(Arc::new(OwnedHashSlots {
            generation: 1,
            instance_id: 1,
            hash_slots,
            epochs: None,
        })));
    }
}

#[cfg(feature = "test-util")]
#[derive(Debug, Clone, Copy)]
pub struct OwnedRange {
    pub start: u16,
    pub end: u16,
    pub sub_range_index: u32,
}

#[must_use]
pub fn chunk_bucket(chunk_id: &ChunkId) -> u16 {
    ChunkHashSlot::for_chunk(chunk_id).value()
}

fn invalid(reason: &str) -> crowdb_paxos_kv_client::Error {
    crowdb_paxos_kv_client::Error::SysdataDecode {
        key: "/chunkdb/hash_slot_service/".into(),
        reason: reason.into(),
    }
}
