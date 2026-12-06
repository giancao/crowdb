// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Pins and reclamation mutate the same authority revision as root publication.
//!
//! A root leaves in two steps. Retiring it raises the retire floor: from then
//! on it cannot be opened, pinned or listed. Its manifest and the references
//! it holds stay until it is forgotten, which raises the reclaim floor; in
//! between the Tree clears what the root leaves behind.

use super::{
    catalog_key, catalog_pin_key, catalog_pin_prefix, decode_authority, decode_u64, KvRootCatalogStore,
};
use bytes::Bytes;
use crowdb_paxos_kv_client::{BatchOp, ReadMode};
use crowdb_tree_ffi::CtError;

/// Root history kept by this catalog. A generation beyond the newest
/// `min_retained_roots` is reclaimed once its root is older than
/// `duration_ms`; the count is a lower bound and a zero duration leaves the
/// count as the only condition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) struct RootRetention {
    pub(in super::super) min_retained_roots: u64,
    pub(in super::super) duration_ms: u64,
}

impl Default for RootRetention {
    fn default() -> Self {
        Self {
            min_retained_roots: 3,
            duration_ms: 3_600_000,
        }
    }
}

impl RootRetention {
    /// Whether the root stored as `manifest` has outlived the duration. A
    /// generation without a manifest retains nothing. A manifest whose commit
    /// time cannot be read, or lies in the future, has not expired.
    fn expired(self, manifest: Option<&[u8]>, now_ms: u64) -> bool {
        if self.duration_ms == 0 {
            return true;
        }
        manifest.map_or(true, |bytes| {
            crowdb_tree_ffi::chunk::chunk_root_manifest_commit_time_ms(bytes)
                .is_some_and(|committed| now_ms.saturating_sub(committed) > self.duration_ms)
        })
    }
}

fn wall_clock_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

impl KvRootCatalogStore {
    pub(in super::super) fn with_retention(mut self, retention: RootRetention) -> Self {
        self.retention = retention;
        self
    }

    async fn retention_authority(&self) -> Result<(Vec<u8>, Bytes, u64), CtError> {
        let key = catalog_key(self.tree_id, b"authority", 0);
        let (value, revision) = self
            .get(&key)
            .await
            .map_err(|_| CtError::Unavailable)?
            .ok_or(CtError::Unavailable)?;
        decode_authority(&value).ok_or(CtError::Corruption)?;
        Ok((key, value, revision))
    }

    /// The reclaim floor and the retire floor. Generations below the first
    /// are forgotten; those from the first up to, not including, the second
    /// are retired and still stored.
    async fn floors(&self) -> Result<(u64, u64), CtError> {
        let reclaimed = match self
            .get(&catalog_key(self.tree_id, b"reclaim-floor", 0))
            .await
            .map_err(|_| CtError::Unavailable)?
        {
            Some((value, _)) => decode_u64(&value).ok_or(CtError::Corruption)?,
            None => 1,
        };
        let retired = match self
            .get(&catalog_key(self.tree_id, b"retire-floor", 0))
            .await
            .map_err(|_| CtError::Unavailable)?
        {
            Some((value, _)) => decode_u64(&value).ok_or(CtError::Corruption)?,
            None => reclaimed,
        };
        Ok((reclaimed, retired.max(reclaimed)))
    }

    /// Whether the generation was retired: its root is no longer one a
    /// reader may open.
    pub(in super::super) async fn retired(&self, generation: u64) -> Result<bool, CtError> {
        Ok(generation < self.floors().await?.1)
    }

    /// The roots that are retired and not forgotten: generations from the
    /// first value up to, not including, the second.
    pub(super) async fn retired_roots(&self, tree_id: u64) -> Result<(u64, u64), CtError> {
        if tree_id != self.tree_id {
            return Err(CtError::InvalidArgument);
        }
        self.floors().await
    }

    /// The manifest of a root that is not forgotten, retired or kept.
    pub(super) async fn load_retiring_root(
        &self,
        tree_id: u64,
        generation: u64,
    ) -> Result<Option<Vec<u8>>, CtError> {
        if tree_id != self.tree_id || generation == 0 {
            return Err(CtError::InvalidArgument);
        }
        let manifest = self
            .get(&catalog_key(self.tree_id, b"manifest", generation))
            .await
            .map_err(|_| CtError::Unavailable)?;
        Ok(manifest.map(|(bytes, _)| bytes.to_vec()))
    }

    /// Forgets the retired roots below `before`: deletes their manifests and
    /// releases the references their candidates hold. Returns the reclaim
    /// floor afterwards, lower than `before` when one batch could not carry
    /// every generation.
    pub(super) async fn forget_roots(&self, tree_id: u64, before: u64) -> Result<u64, CtError> {
        if tree_id != self.tree_id {
            return Err(CtError::InvalidArgument);
        }
        self.authority_mutation(|| async {
            let (authority_key, authority, revision) = self.retention_authority().await?;
            self.check_registered_writer().await?;
            let (epoch, _) = decode_authority(&authority).ok_or(CtError::Corruption)?;
            if epoch != self.owner_epoch {
                return Err(CtError::Unavailable.into());
            }
            let (floor, retired) = self.floors().await?;
            let limit = before.min(retired);
            if floor >= limit {
                return Ok(floor);
            }
            let mut end = floor;
            let mut ops = Vec::with_capacity(super::protection::MAX_METADATA_MUTATIONS);
            for old in floor..limit {
                let candidate = self.reclaim_candidate_ops(old).await?;
                // Reserve the floor and authority keys; never split one
                // generation's manifest and candidate mutation.
                if ops.len() + 1 + candidate.len() + 2 > super::protection::MAX_METADATA_MUTATIONS {
                    break;
                }
                ops.push(BatchOp::Delete {
                    key: Bytes::from(catalog_key(self.tree_id, b"manifest", old)),
                });
                ops.extend(candidate);
                end = old + 1;
            }
            if end == floor {
                return Ok(floor);
            }
            ops.push(BatchOp::Put {
                key: Bytes::from(catalog_key(self.tree_id, b"reclaim-floor", 0)),
                value: Bytes::copy_from_slice(&end.to_be_bytes()),
            });
            ops.push(BatchOp::Put {
                key: Bytes::from(authority_key.clone()),
                value: authority,
            });
            self.kv
                .batch_write_cas(self.store_id, self.group_id, &ops, &authority_key, revision)
                .await
                .map_err(|error| super::transaction::MutationError::from_cas(&error))?;
            Ok(end)
        })
        .await
    }

    /// The newest root the catalog holds: its generation, the epoch of the
    /// writer that committed it, and its durable coverage. `None` before the
    /// first root, or when its manifest is absent or unreadable.
    pub(in super::super) async fn newest_root(&self) -> Result<Option<(u64, u64, u64)>, CtError> {
        let Some((authority, _)) = self
            .get(&catalog_key(self.tree_id, b"authority", 0))
            .await
            .map_err(|_| CtError::Unavailable)?
        else {
            return Ok(None);
        };
        let (_, generation) = decode_authority(&authority).ok_or(CtError::Corruption)?;
        if generation == 0 {
            return Ok(None);
        }
        let manifest = self
            .get(&catalog_key(self.tree_id, b"manifest", generation))
            .await
            .map_err(|_| CtError::Unavailable)?;
        Ok(manifest.and_then(|(bytes, _)| {
            crowdb_tree_ffi::chunk::chunk_root_manifest_frontier(&bytes)
                .map(|(owner_epoch, coverage)| (generation, owner_epoch, coverage))
        }))
    }

    pub(super) async fn retain_generation(
        &self,
        tree_id: u64,
        high: u64,
        low: u64,
        generation: u64,
    ) -> Result<(), CtError> {
        if tree_id != self.tree_id || (high == 0 && low == 0) || generation == 0 {
            return Err(CtError::InvalidArgument);
        }
        self.authority_mutation(|| async {
            let (authority_key, authority, revision) = self.retention_authority().await?;
            if self.process.is_some() {
                self.check_process_owner()?;
            }
            if self
                .get(&catalog_key(tree_id, b"manifest", generation))
                .await
                .map_err(|_| CtError::Unavailable)?
                .is_none()
            {
                return Err(CtError::NotFound.into());
            }
            // A retired root is on its way out: nothing may start reading it.
            if self.retired(generation).await? {
                return Err(CtError::NotFound.into());
            }
            let key = catalog_pin_key(tree_id, high, low);
            if let Some((value, _)) = self.get(&key).await.map_err(|_| CtError::Unavailable)? {
                return if decode_u64(&value) == Some(generation) {
                    Ok(())
                } else {
                    Err(CtError::InvalidArgument.into())
                };
            }
            let ops = [
                BatchOp::Put {
                    key: Bytes::from(authority_key.clone()),
                    value: authority,
                },
                BatchOp::Put {
                    key: Bytes::from(key),
                    value: Bytes::copy_from_slice(&generation.to_be_bytes()),
                },
            ];
            self.kv
                .batch_write_cas(self.store_id, self.group_id, &ops, &authority_key, revision)
                .await
                .map(|_| ())
                .map_err(|error| super::transaction::MutationError::from_cas(&error))
        })
        .await
    }

    pub(in super::super) async fn release_generation(
        &self,
        tree_id: u64,
        high: u64,
        low: u64,
    ) -> Result<(), CtError> {
        if tree_id != self.tree_id || (high == 0 && low == 0) {
            return Err(CtError::InvalidArgument);
        }
        self.authority_mutation(|| async {
            let key = catalog_pin_key(tree_id, high, low);
            if self.get(&key).await.map_err(|_| CtError::Unavailable)?.is_none() {
                return Ok(());
            }
            let (authority_key, authority, revision) = self.retention_authority().await?;
            let ops = [
                BatchOp::Put {
                    key: Bytes::from(authority_key.clone()),
                    value: authority,
                },
                BatchOp::Delete {
                    key: Bytes::from(key),
                },
            ];
            self.kv
                .batch_write_cas(self.store_id, self.group_id, &ops, &authority_key, revision)
                .await
                .map(|_| ())
                .map_err(|error| super::transaction::MutationError::from_cas(&error))
        })
        .await
    }

    /// The generations whose root this catalog still holds, ascending: those
    /// above `after`, at most `limit`. A root is held from the batch that
    /// publishes its manifest with the authority until it is retired; the
    /// manifests of retired roots are still stored and are skipped here.
    /// Retirement stops below the lowest pin, so the pinned generations are
    /// among the ones listed.
    pub(super) async fn list_generations(
        &self,
        tree_id: u64,
        after: u64,
        limit: u32,
    ) -> Result<Vec<u64>, CtError> {
        if tree_id != self.tree_id || limit == 0 {
            return Err(CtError::InvalidArgument);
        }
        let authority = self
            .get(&catalog_key(self.tree_id, b"authority", 0))
            .await
            .map_err(|_| CtError::Unavailable)?;
        // No authority record: nothing was ever published for this tree.
        let Some((authority, _)) = authority else {
            return Ok(Vec::new());
        };
        let (epoch, _) = decode_authority(&authority).ok_or(CtError::Corruption)?;
        if epoch != self.owner_epoch {
            return Err(CtError::Unavailable);
        }
        // Manifest keys end in the big-endian generation, so they scan in
        // generation order.
        let after = after.max(self.floors().await?.1.saturating_sub(1));
        let cursor = catalog_key(self.tree_id, b"manifest", after);
        let prefix = &cursor[..cursor.len() - std::mem::size_of::<u64>()];
        let scanned = self
            .kv
            .scan(
                self.store_id,
                self.group_id,
                prefix,
                &cursor,
                &[],
                limit,
                ReadMode::Linearizable,
                None,
                true,
                None,
            )
            .await
            .map_err(|_| CtError::Unavailable)?;
        if scanned.timed_out {
            return Err(CtError::Unavailable);
        }
        scanned
            .items
            .iter()
            .map(|(key, _)| {
                key.get(prefix.len()..)
                    .and_then(decode_u64)
                    .ok_or(CtError::Corruption)
            })
            .collect()
    }

    pub(super) async fn reclaim_generations_async(&self, tree_id: u64, generation: u64) -> u64 {
        if tree_id != self.tree_id || generation <= 1 {
            return 0;
        }
        self.reclaim_generations_inner(generation).await.unwrap_or(0)
    }

    async fn reclaim_generations_inner(&self, generation: u64) -> Result<u64, CtError> {
        self.authority_mutation(|| async {
            let (authority_key, authority, revision) = self.retention_authority().await?;
            self.check_registered_writer().await?;
            let (epoch, current_generation) = decode_authority(&authority).ok_or(CtError::Corruption)?;
            if epoch != self.owner_epoch {
                return Err(CtError::Unavailable.into());
            }
            let prefix = catalog_pin_prefix(self.tree_id);
            // A saturated pin window conservatively retains history for this pass.
            let pins = self
                .kv
                .scan(
                    self.store_id,
                    self.group_id,
                    &prefix,
                    &[],
                    &[],
                    1024,
                    ReadMode::Linearizable,
                    None,
                    false,
                    None,
                )
                .await
                .map_err(|_| CtError::Unavailable)?;
            if pins.truncated || pins.timed_out {
                return Err(CtError::ResourceExhausted.into());
            }
            let mut generation = generation.min(current_generation);
            for (_, value) in pins.items {
                generation = generation.min(decode_u64(&value).ok_or(CtError::Corruption)?);
            }
            if generation <= 1 {
                return Ok(0);
            }
            let (_, floor) = self.floors().await?;
            // Generations `old..=current_generation` stay retained after
            // retiring below `old`; keep at least the configured count.
            let retirable = current_generation
                .saturating_add(1)
                .saturating_sub(self.retention.min_retained_roots.max(1));
            let limit = generation.min(floor.saturating_add(128)).min(retirable);
            if floor >= limit {
                return Ok(0);
            }
            let now_ms = wall_clock_ms();
            let mut end = floor;
            for old in floor..limit {
                if self.retention.duration_ms != 0 {
                    let manifest = self
                        .get(&catalog_key(self.tree_id, b"manifest", old))
                        .await
                        .map_err(|_| CtError::Unavailable)?;
                    // Retirement is a prefix: stop at the first root that stays.
                    if !self
                        .retention
                        .expired(manifest.as_ref().map(|(bytes, _)| bytes.as_ref()), now_ms)
                    {
                        break;
                    }
                }
                end = old + 1;
            }
            if end == floor {
                return Ok(0);
            }
            // Only the floor moves. The manifests and the references of the
            // retired roots stay until the Tree has cleared what they leave
            // behind and asks to forget them.
            let ops = [
                BatchOp::Put {
                    key: Bytes::from(catalog_key(self.tree_id, b"retire-floor", 0)),
                    value: Bytes::copy_from_slice(&end.to_be_bytes()),
                },
                BatchOp::Put {
                    key: Bytes::from(authority_key.clone()),
                    value: authority,
                },
            ];
            self.kv
                .batch_write_cas(self.store_id, self.group_id, &ops, &authority_key, revision)
                .await
                .map_err(|error| super::transaction::MutationError::from_cas(&error))?;
            Ok(end - floor)
        })
        .await
    }
}
