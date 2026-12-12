use crate::{
    catalog::{CatalogContext, CatalogError, StoreError},
    error::ValidationError,
    file::MultipartPhase,
    key::{CatalogScope, IcebergKey, OperationId, StorageKey, TableStorageScope},
    record::StorageRecord,
    table::{TableHead, TableLifecycle},
};
use crowdb_protocol::chunk_kv::RpcValue;

use super::{
    CandidatePhase, GcCandidate, GcLimits, GcPhase, GcRepository, GcScan, GcStalledReason, GcTask,
    GcTaskKind, TreeReclaimCursor,
};

impl GcTask {
    pub const PURGE_DELAY_MS: u64 = 20 * 60 * 1000;

    /// # Errors
    /// Rejects incoherent roots, invalid budgets and overflowing retention deadlines.
    pub fn plan(
        context: CatalogContext,
        identity: OperationId,
        head: Option<TableHead>,
        now_ms: u64,
        limits: GcLimits,
    ) -> Result<Self, ValidationError> {
        limits.validate()?;
        let kind = match &head {
            None => GcTaskKind::RetiredCatalog,
            Some(head) if head.lifecycle == TableLifecycle::Tombstone => GcTaskKind::PurgeTable,
            Some(head) if head.lifecycle == TableLifecycle::Ready => GcTaskKind::LiveTable,
            Some(_) => return Err(ValidationError::Record),
        };
        let task = Self {
            proof: super::GcProofState::default(),
            discovery_scope: 0,
            sweep_round: 0,
            deferred_ranges: false,
            context,
            identity,
            kind,
            phase: GcPhase::Discover,
            revision: 1,
            created_ms: now_ms,
            not_before_ms: now_ms
                .checked_add(if kind == GcTaskKind::PurgeTable {
                    Self::PURGE_DELAY_MS
                } else {
                    limits.minimum_retention_ms
                })
                .ok_or(ValidationError::Deadline)?,
            retry_at_ms: 0,
            attempts: 0,
            paused: false,
            fenced: false,
            stalled: GcStalledReason::None,
            quarantined_from: None,
            head,
            scan_after: Vec::new(),
            queue_read: 0,
            queue_write: 0,
            marked: 0,
            deleted: 0,
            reclaimed_bytes: 0,
        };
        task.validate()?;
        Ok(task)
    }

    fn advance_discovery_scope(&mut self) -> Result<(), ValidationError> {
        self.scan_after.clear();
        if self.discovery_scope < self.last_discovery_scope() {
            self.discovery_scope += 1;
        } else {
            self.discovery_scope = 0;
            self.phase = if self.phase == GcPhase::Rescan {
                self.deferred_ranges = false;
                self.sweep_round = self
                    .sweep_round
                    .checked_add(1)
                    .ok_or(ValidationError::GenerationExhausted)?;
                if self.kind == GcTaskKind::RetiredCatalog {
                    GcPhase::PreSweepSystem
                } else {
                    GcPhase::Sweep
                }
            } else if self.kind == GcTaskKind::RetiredCatalog {
                GcPhase::RootsSystem
            } else {
                GcPhase::Roots
            };
        }
        Ok(())
    }
}

impl GcRepository {
    /// Adds at most one bounded page of file candidates without authorizing deletion.
    /// # Errors
    /// Rejects malformed files, changed task progress and failed durable writes.
    pub async fn discover_files(
        &self,
        task: &GcTask,
        limits: GcLimits,
        now_ms: u64,
    ) -> Result<GcTask, CatalogError> {
        limits.validate()?;
        task.validate()?;
        if !matches!(task.phase, GcPhase::Discover | GcPhase::Rescan) || task.paused {
            return Err(CatalogError::Busy);
        }
        let native = task.discovery_scope == task.last_discovery_scope();
        self.validate_catalog(task.context.catalog).await?;
        // Slots preceding the multipart lanes have no native data. Keep the
        // persisted lane numbers so a task can resume its live scan cursor.
        let first = task.last_discovery_scope() - 2;
        let scope = task.discovery_scope.max(first);
        let scan = GcScan {
            native,
            catalog: task.context.catalog,
            scope: match task.last_discovery_scope() - scope {
                2 => Some(CatalogScope::MultipartPart),
                1 => Some(CatalogScope::MultipartSession),
                _ => None,
            },
            prefix: if native {
                task.head
                    .as_ref()
                    .map(|head| head.storage_location().storage_path())
                    .map_or_else(Vec::new, |table| table.to_string().into_bytes())
            } else {
                Vec::new()
            },
            after: task.scan_after.clone(),
            items: usize::from(limits.page_items),
            bytes: (crate::record::MAX_RECORD_BYTES + crate::key::MAX_KEY_BYTES)
                .min(limits.step_bytes as usize),
        };
        let page = self.store.scan_gc(scan.clone()).await?;
        scan.validate_page(&page)?;
        let mut next = task.progress()?;
        next.discovery_scope = scope;
        for item in &page.items {
            match self.discover_item(task, item, limits, now_ms).await {
                Ok(()) => next.scan_after.clone_from(&item.key),
                Err(CatalogError::Store(StoreError::Budget)) if next.scan_after != task.scan_after => {
                    // The unfinished item may have a durable claim; revisit it next window.
                    self.update(task, &next).await?;
                    return Ok(next);
                }
                Err(error) => return Err(error),
            }
        }
        if page.items.is_empty() {
            next.advance_discovery_scope()?;
        }
        self.update(task, &next).await?;
        Ok(next)
    }

    async fn discover_item(
        &self,
        task: &GcTask,
        item: &RpcValue,
        limits: GcLimits,
        now_ms: u64,
    ) -> Result<(), CatalogError> {
        let key = StorageKey::decode(&item.key)?;
        if let Some(candidate) = self
            .discovery_candidate(task, &key, &item.value, limits, now_ms)
            .await?
        {
            self.claim_candidate(&candidate).await?;
        }
        Ok(())
    }

    async fn discovery_candidate(
        &self,
        task: &GcTask,
        key: &StorageKey,
        bytes: &[u8],
        limits: GcLimits,
        now_ms: u64,
    ) -> Result<Option<GcCandidate>, CatalogError> {
        let mut deleted_ms = None;
        let (file, part) = match key {
            StorageKey::NativeTable(key) if key.scope != TableStorageScope::File => return Ok(None),
            StorageKey::NativeTable(_) => {
                let Some((file, deleted)) = self.discovery_file(task, key, bytes).await? else {
                    return Ok(None);
                };
                deleted_ms = deleted;
                (file, None)
            }
            StorageKey::CatalogOrSystem(IcebergKey::Catalog {
                scope: CatalogScope::MultipartPart,
                ..
            }) => {
                let StorageRecord::MultipartPart(part) = StorageRecord::decode(key, bytes)? else {
                    return Err(ValidationError::Record.into());
                };
                if !self.part_is_abandoned(task, &part, now_ms).await? {
                    return Ok(None);
                }
                (GcCandidate::part_file(&part)?, Some(*part))
            }
            StorageKey::CatalogOrSystem(IcebergKey::Catalog {
                scope: CatalogScope::MultipartSession,
                ..
            }) => {
                StorageRecord::decode(key, bytes)?;
                return Ok(None);
            }
            StorageKey::CatalogOrSystem(_) => return Err(ValidationError::Record.into()),
        };
        if task
            .head
            .as_ref()
            .is_some_and(|head| head.storage_location() != file.location.table())
        {
            return Ok(None);
        }
        let candidate = GcCandidate {
            completed_round: 0,
            task: task.identity,
            generation: task.head.as_ref().map_or(0, |head| head.generation),
            first_seen_ms: now_ms.max(task.created_ms),
            not_before_ms: if task.kind == GcTaskKind::PurgeTable {
                task.not_before_ms.max(now_ms)
            } else if let Some(deleted_ms) = deleted_ms {
                deleted_ms
                    .checked_add(GcTask::PURGE_DELAY_MS)
                    .ok_or(ValidationError::Deadline)?
                    .max(now_ms)
            } else if task.kind == GcTaskKind::MultipartCleanup {
                now_ms
                    .checked_add(GcTask::PURGE_DELAY_MS)
                    .ok_or(ValidationError::Deadline)?
            } else {
                now_ms
                    .max(task.created_ms)
                    .checked_add(limits.minimum_retention_ms)
                    .ok_or(ValidationError::Deadline)?
            },
            revision: 1,
            phase: CandidatePhase::Retained,
            cursor: TreeReclaimCursor::new(&file)?,
            file,
            part,
        };
        Ok(Some(candidate))
    }

    async fn discovery_file(
        &self,
        task: &GcTask,
        key: &StorageKey,
        bytes: &[u8],
    ) -> Result<Option<(crate::file::FileRecord, Option<u64>)>, CatalogError> {
        match StorageRecord::decode(key, bytes)? {
            StorageRecord::File(file) if task.kind != GcTaskKind::MultipartCleanup => Ok(Some((*file, None))),
            StorageRecord::File(file)
                if GcCandidate::is_initial_metadata(&file) && self.initial_table_absent(&file).await? =>
            {
                Ok(Some((*file, None)))
            }
            StorageRecord::DeletedFile(record) => Ok(Some((record.file, Some(record.deleted_ms)))),
            StorageRecord::File(_) => Ok(None),
            _ => Err(ValidationError::Record.into()),
        }
    }

    async fn initial_table_absent(&self, file: &crate::file::FileRecord) -> Result<bool, CatalogError> {
        let key = crate::table::storage_head_key(file.location.table());
        let Some(value) = self.store.get(&key.encode()?).await? else {
            return Ok(true);
        };
        match StorageRecord::decode(&key, &value.bytes)? {
            StorageRecord::RetiredTable(_) => Ok(true),
            StorageRecord::TableHead(_) => Ok(false),
            _ => Err(ValidationError::Record.into()),
        }
    }

    pub(super) async fn part_is_abandoned(
        &self,
        task: &GcTask,
        part: &crate::file::MultipartPart,
        now_ms: u64,
    ) -> Result<bool, CatalogError> {
        let key = IcebergKey::Catalog {
            catalog: task.context.catalog,
            scope: CatalogScope::MultipartSession,
            suffix: part.upload.as_bytes().to_vec(),
        };
        let Some(value) = self.store.get(&key.encode()?).await? else {
            return Ok(false);
        };
        let StorageRecord::MultipartSession(session) = StorageRecord::decode(&key, &value.bytes)? else {
            return Err(ValidationError::Record.into());
        };
        part.validate_for(&session)?;
        self.session_is_abandoned(task, &session, now_ms).await
    }

    pub(super) async fn part_is_selected(
        &self,
        task: &GcTask,
        part: &crate::file::MultipartPart,
    ) -> Result<bool, CatalogError> {
        let key = IcebergKey::Catalog {
            catalog: task.context.catalog,
            scope: CatalogScope::MultipartSession,
            suffix: part.upload.as_bytes().to_vec(),
        };
        let value = self
            .store
            .get(&key.encode()?)
            .await?
            .ok_or(ValidationError::Record)?;
        let StorageRecord::MultipartSession(session) = StorageRecord::decode(&key, &value.bytes)? else {
            return Err(ValidationError::Record.into());
        };
        if session.phase != MultipartPhase::Published {
            return Ok(false);
        }
        let completion = session.completion.as_ref().ok_or(ValidationError::Record)?;
        let bytes = crate::operation::PayloadStore::new(self.store.clone())
            .get(&completion.selection)
            .await?;
        let selection = crate::file::MultipartSelection::decode(&bytes)?;
        Ok(selection.parts().iter().any(|selected| {
            selected.number == part.number
                && selected.revision == part.revision
                && selected.digest == part.selection_digest()
        }))
    }

    pub(super) async fn session_is_abandoned(
        &self,
        task: &GcTask,
        session: &crate::file::MultipartSession,
        now_ms: u64,
    ) -> Result<bool, CatalogError> {
        let terminal = matches!(
            session.phase,
            MultipartPhase::Published | MultipartPhase::Aborted | MultipartPhase::Conflicted
        );
        let authority_key = IcebergKey::Catalog {
            catalog: task.context.catalog,
            scope: CatalogScope::Authority,
            suffix: Vec::new(),
        };
        let value = self
            .store
            .get(&authority_key.encode()?)
            .await?
            .ok_or(ValidationError::Record)?;
        let StorageRecord::Authority(authority) = StorageRecord::decode(&authority_key, &value.bytes)? else {
            return Err(ValidationError::Record.into());
        };
        let deadline = session
            .expires_ms
            .checked_add(authority.admission_bounds.request_ms)
            .and_then(|time| time.checked_add(authority.admission_bounds.clock_skew_ms))
            .ok_or(ValidationError::Deadline)?;
        Ok(terminal && session.context == task.context && now_ms >= deadline)
    }
}
