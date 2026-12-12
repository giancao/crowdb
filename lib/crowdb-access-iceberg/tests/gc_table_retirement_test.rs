#[path = "common/file_blocks.rs"]
mod blocks;
#[path = "common/store.rs"]
mod common;
#[path = "common/manifest_entry.rs"]
#[allow(dead_code)]
mod fixture;
#[path = "common/gc_blocks.rs"]
mod gc_blocks;
#[path = "common/gc_store.rs"]
mod gc_store;
#[path = "common/manifest_list.rs"]
#[allow(dead_code)]
mod list_fixture;
#[path = "common/table_metadata.rs"]
#[allow(dead_code)]
mod metadata;
#[path = "common/namespace_store.rs"]
mod namespace_store;
#[path = "common/namespace.rs"]
#[allow(dead_code)]
mod namespaces;
#[path = "common/parquet_metadata.rs"]
#[allow(dead_code)]
mod parquet;
#[path = "common/gc_table_retirement.rs"]
mod retirement;
#[path = "common/snapshot_files.rs"]
#[allow(dead_code)]
mod snapshot;
#[path = "common/table_staging.rs"]
#[allow(dead_code)]
mod staging;

use crowdb_access_iceberg::{
    catalog::{CatalogError, CatalogStore},
    commit::CommitPublicationError,
    gc::{GcPhase, GcWorker},
    record::StorageRecord,
    table::name_key,
};
use retirement::TestRetiredTable;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn retired_catalog_never_reopens_an_initial_head_slot_without_a_creation_ledger() {
    for head_won in [false, true] {
        let test = TestRetiredTable::new().await;
        let pending = test.pause_first_head().await;
        assert!(test.head().is_none());
        if head_won {
            test.creator().commit_staged(&test.request).await.unwrap();
            assert!(matches!(test.head(), Some(StorageRecord::TableHead(_))));
        }
        let records = test.records();
        // records() decodes every key, including any unexpected operation slot.
        let metadata: Vec<_> = records
            .iter()
            .filter_map(|record| match record {
                StorageRecord::File(file) => Some(file.file),
                _ => None,
            })
            .collect();
        assert_eq!(metadata.len(), if head_won { 2 } else { 1 });
        if head_won {
            assert_ne!(metadata[0], metadata[1]);
        }
        let task = test.retire_catalog().await;
        let task = test.finish(task).await;
        assert_eq!(task.deleted, metadata.len() as u64);
        assert!(test.blocks.blocks.values.load().is_empty());
        assert!(!test.records().iter().any(|record| matches!(
            record,
            StorageRecord::TableHead(_) | StorageRecord::TableMapping(_)
        )));
        // Check the remote slot itself before allowing the delayed publisher to continue.
        let retired = test.head();
        test.staged.namespace.store.table_head_release.notify_one();
        let result = pending.await.unwrap();
        assert!(
            matches!(retired, Some(StorageRecord::RetiredTable(_))),
            "head_won={head_won}, late result={result:?}, slot={retired:?}, late_slot={:?}",
            test.head()
        );
        assert!(matches!(
            result,
            Err(CommitPublicationError::Catalog(CatalogError::Conflict))
        ));
        assert_eq!(test.head(), retired);
        assert_eq!(
            test.blocks.deletes.load(Ordering::SeqCst),
            test.blocks.blocks.writes.load(Ordering::SeqCst)
        );
    }
}

#[tokio::test]
async fn unknown_head_or_mapping_retirement_stops_cleanup_and_survives_worker_restart() {
    for (with_mapping, head_won) in [(false, true), (true, true), (true, false)] {
        let test = TestRetiredTable::new().await;
        let pending = if head_won {
            test.creator().commit_staged(&test.request).await.unwrap();
            None
        } else {
            Some(test.pause_first_head().await)
        };
        if !with_mapping {
            test.remove_mapping().await;
        }
        let task = test.retire_catalog().await;
        let phase = if with_mapping {
            GcPhase::CleanupCatalog
        } else {
            GcPhase::CleanupNative
        };
        let task = test.to_phase(task, phase).await;
        let store = &test.staged.namespace.store;
        let task_bytes = store
            .get(&task.key().encode().unwrap())
            .await
            .unwrap()
            .unwrap()
            .bytes;
        let mapping = name_key(
            test.request.context.catalog,
            test.staged.parent.namespace,
            "events",
        )
        .unwrap()
        .encode()
        .unwrap();
        let mapping_bytes = store.get(&mapping).await.unwrap().map(|value| value.bytes);
        store.retirement_reply_loss.store(true, Ordering::SeqCst);
        let reads = store.reads.load(Ordering::SeqCst);
        let result = GcWorker::new(test.repository(), test.blocks.clone(), retirement::limits())
            .unwrap()
            .step(&task, retirement::NOW)
            .await;
        assert!(result.is_err());
        // CleanupCatalog also checks the parent namespace's final slot before removing its name.
        // CleanupNative does not scan that name. These reads all precede the lost table-retirement reply.
        assert_eq!(
            store.reads.load(Ordering::SeqCst) - reads,
            if with_mapping { 7 } else { 4 }
        );
        assert_eq!(
            store
                .get(&task.key().encode().unwrap())
                .await
                .unwrap()
                .unwrap()
                .bytes,
            task_bytes
        );
        assert_eq!(
            store.get(&mapping).await.unwrap().map(|value| value.bytes),
            mapping_bytes
        );
        assert!(matches!(test.head(), Some(StorageRecord::RetiredTable(_))));
        let task = test.finish(task).await;
        assert_eq!(task.phase, GcPhase::Complete);
        assert!(test.blocks.blocks.values.load().is_empty());
        assert!(matches!(test.head(), Some(StorageRecord::RetiredTable(_))));
        if let Some(pending) = pending {
            test.staged.namespace.store.table_head_release.notify_one();
            assert!(matches!(
                pending.await.unwrap(),
                Err(CommitPublicationError::Catalog(CatalogError::Conflict))
            ));
        }
    }
}
