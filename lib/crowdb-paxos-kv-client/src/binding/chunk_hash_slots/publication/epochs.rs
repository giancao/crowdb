// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Epoch publication changes only group-zero metadata, never data-group fences.

use super::{append_map, assemble, invalid, replace_map, ChunkHashSlotMapClient, MapOwner};
use crate::{Error, Result};
use crowdb_protocol::chunk_hash_slot::{
    ChunkHashSlot, ChunkHashSlotAuthority, ChunkHashSlotBitmap, ChunkHashSlotMap,
};
use crowdb_protocol::key::{ChunkHashSlotMapHeadKey, TextKey};
use std::collections::HashMap;

impl ChunkHashSlotMapClient {
    /// Initialize the layout together with its per-hash-slot epochs, or accept the
    /// assignment the cluster already serves. Publishing epochs advances the
    /// service map, and the monitor moves hash slots afterwards, so an initialized
    /// cluster no longer matches the bootstrap and is not compared with it.
    ///
    /// # Errors
    /// Returns validation, availability or publication errors.
    pub async fn initialize_dynamic_layout(
        &self,
        bootstrap: &crowdb_protocol::chunk_hash_slot::ChunkHashSlotBootstrap,
    ) -> Result<()> {
        if self.read_dynamic_service_snapshot().await?.is_some() {
            return Ok(());
        }
        if let Err(error) = self.initialize_layout(bootstrap).await {
            // Another initializer published its epochs between the two reads.
            return match self.read_dynamic_service_snapshot().await {
                Ok(Some(_)) => Ok(()),
                _ => Err(error),
            };
        }
        self.initialize_service_epochs().await
    }

    /// Explicitly initialize dynamic epochs before the deployment begins serving.
    ///
    /// # Errors
    /// Returns map validation, entropy or publication errors.
    pub async fn initialize_service_epochs(&self) -> Result<()> {
        if self.read_dynamic_service_snapshot().await?.is_some() {
            return Ok(());
        }
        let service = self.read_service().await?;
        let generation = service
            .head()
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("epoch map", "generation exhausted"))?;
        let incarnation = crowdb_protocol::chunk_hash_slot::ChunkServiceIncarnation::generate()
            .map_err(|error| invalid("epoch map", &error.to_string()))?;
        let mut owners = HashMap::with_capacity(service.bindings().len());
        for binding in service.bindings() {
            let owner = ChunkHashSlotAuthority::new(binding.owner, incarnation, 1)
                .map_err(|error| invalid("epoch map", &error.to_string()))?;
            owners.insert(owner, binding.hash_slots.clone());
        }
        match self.publish_service_epochs(&assemble(generation, owners)?).await {
            Err(Error::CasFailed { .. } | Error::CasBusy)
                if self.read_dynamic_service_snapshot().await?.is_some() =>
            {
                Ok(())
            }
            result => result,
        }
    }
    /// Advance this instance's owned hash slot epochs once before a restarted process serves.
    ///
    /// # Errors
    /// Recomputes the current assignment after `CasBusy` or `CasFailed`, up to
    /// 32 attempts. Other errors, including an unreconciled `OutcomeUnknown`,
    /// stop immediately. Exhausted contention returns `CasBusy` to the caller.
    pub async fn regrant_service_epochs(&self, instance_id: u64) -> Result<()> {
        for _ in 0..32 {
            match self.regrant_service_epochs_once(instance_id).await {
                Err(Error::CasFailed { .. } | Error::CasBusy) => {}
                result => return result,
            }
        }
        Err(Error::CasBusy)
    }

    async fn regrant_service_epochs_once(&self, instance_id: u64) -> Result<()> {
        let current = self.read_service_snapshot().await?;
        let hash_slots: Vec<_> = ChunkHashSlot::all()
            .filter(|hash_slot| current.service().owner(*hash_slot) == instance_id)
            .map(|hash_slot| (hash_slot, instance_id))
            .collect();
        if hash_slots.is_empty() {
            return Ok(());
        }
        let next = current
            .authority()
            .reassign(&hash_slots)
            .map_err(|error| invalid("epoch map", &error.to_string()))?;
        self.publish_service_epochs(&next).await
    }
    /// Atomically publish complete routing and per-hash-slot epochs using the source head revision.
    /// No old-write draining or data-group network checks participate in publication.
    ///
    /// # Errors
    /// Returns `CasBusy` when same-head contention cannot yet be reconciled,
    /// `CasFailed` for a stale source, and `OutcomeUnknown` for an unconfirmed
    /// submitted outcome. Callers must reconcile the complete map before
    /// deciding whether to resubmit the same intent; this method never rebases
    /// a fixed publication or silently retries its mutation. Epoch rollback
    /// and reuse are rejected.
    pub async fn publish_service_epochs(
        &self,
        next: &ChunkHashSlotMap<ChunkHashSlotAuthority>,
    ) -> Result<()> {
        match self.publish_service_epochs_once(next).await {
            Err(error @ (Error::OutcomeUnknown | Error::CasBusy | Error::CasFailed { .. })) => {
                // A competing identical publisher can commit during preparation,
                // before this caller submits its CAS. Reconcile that boundary too.
                let current = match self.read_service_snapshot().await {
                    Ok(current) => current,
                    Err(reconcile_error) if matches!(&error, Error::OutcomeUnknown) => {
                        tracing::warn!(
                            generation = next.head().generation,
                            %reconcile_error,
                            "epoch publication outcome remains unknown; reconcile the complete map before retrying"
                        );
                        return Err(error);
                    }
                    Err(reconcile_error) => return Err(reconcile_error),
                };
                if current.authority().head() == next.head()
                    && current
                        .authority()
                        .bindings()
                        .iter()
                        .all(|binding| next.bindings().contains(binding))
                {
                    Ok(())
                } else {
                    Err(error)
                }
            }
            result => result,
        }
    }

    async fn publish_service_epochs_once(
        &self,
        next: &ChunkHashSlotMap<ChunkHashSlotAuthority>,
    ) -> Result<()> {
        let before = self
            .read_head::<u64>()
            .await?
            .ok_or_else(|| invalid("epoch map", "service map absent"))?;
        let service = self.read_service().await?;
        let old = if self.read_head::<ChunkHashSlotAuthority>().await?.is_some() {
            Some(self.read_service_snapshot().await?)
        } else {
            if !self
                .scan_prefix(&ChunkHashSlotAuthority::prefix())
                .await?
                .is_empty()
            {
                return Err(invalid("epoch map", "orphan authority bindings"));
            }
            None
        };
        if self.read_head::<u64>().await? != Some(before.clone()) || service.head() != &before.0 {
            return Err(Error::CasFailed {
                current_revision: before.1,
                observation: None,
            });
        }
        if next.head().generation
            != before
                .0
                .generation
                .checked_add(1)
                .ok_or_else(|| invalid("epoch map", "generation exhausted"))?
        {
            // Lost replies are reconciled without republishing or advancing epochs.
            if old.as_ref().is_some_and(|snapshot| {
                snapshot.authority().head() == next.head()
                    && snapshot
                        .authority()
                        .bindings()
                        .iter()
                        .all(|binding| next.bindings().contains(binding))
            }) {
                return Ok(());
            }
            if next.head().generation <= before.0.generation {
                return Err(Error::CasFailed {
                    current_revision: before.1,
                    observation: None,
                });
            }
            return Err(invalid(
                "epoch map",
                "publication must advance exactly one generation",
            ));
        }
        validate_epochs(&service, old.as_ref(), next)?;
        let mut routes: HashMap<_, ChunkHashSlotBitmap> = service
            .bindings()
            .iter()
            .map(|binding| (binding.owner, ChunkHashSlotBitmap::default()))
            .collect();
        for hash_slot in ChunkHashSlot::all() {
            routes
                .entry(next.owner(hash_slot).instance_id())
                .or_default()
                .insert(hash_slot);
        }
        let routes = assemble(next.head().generation, routes)?;
        let mut ops = Vec::with_capacity(service.bindings().len() + next.bindings().len() + 4);
        replace_map(&mut ops, &service, &routes)?;
        if let Some(old) = &old {
            replace_map(&mut ops, old.authority(), next)?;
        } else {
            append_map(&mut ops, next)?;
        }
        let path = ChunkHashSlotMapHeadKey::Service.to_path();
        self.kv
            .batch_write_cas(0, 0, &ops, path.as_bytes(), before.1)
            .await
            .map(|_| ())
    }
}

fn validate_epochs(
    service: &ChunkHashSlotMap<u64>,
    old: Option<&super::ChunkServiceSnapshot>,
    next: &ChunkHashSlotMap<ChunkHashSlotAuthority>,
) -> Result<()> {
    for hash_slot in ChunkHashSlot::all() {
        let target = next.owner(hash_slot);
        if let Some(old) = &old {
            let previous = old.authority().owner(hash_slot);
            let changed = target.instance_id() != previous.instance_id();
            if target.generation() < previous.generation()
                || ((changed || target.generation() != previous.generation())
                    && previous.generation().checked_add(1) != Some(target.generation()))
            {
                return Err(invalid(
                    "epoch map",
                    "ownership changes must advance the hash slot epoch",
                ));
            }
        } else if target.instance_id() != service.owner(hash_slot) || target.generation() != 1 {
            return Err(invalid(
                "epoch map",
                "bootstrap must retain routing with initial epoch one",
            ));
        }
    }
    Ok(())
}
