#[path = "common/file_blocks.rs"]
mod blocks;
#[path = "common/store.rs"]
mod common;
#[path = "common/table_creation.rs"]
#[allow(dead_code)]
mod creation;
#[path = "common/namespace.rs"]
#[allow(dead_code)]
mod fixture;
#[path = "common/namespace_store.rs"]
mod namespace_store;

use creation::TestCreation;
use crowdb_access_iceberg::{
    catalog::CatalogStore,
    key::{OperationId, StorageKey, TableStorageKey, TableStorageScope},
    namespace::{NamespaceDropper, NamespaceRepository},
    operation::RequestIdentity,
    record::StorageRecord,
    table::{
        TableHead, TableLifecycle, TableLifecycleAction, TableLifecycleRequest, TableLifecycles,
        TableRepository,
    },
};
use std::sync::atomic::Ordering;

async fn setup(mode: u8) -> (TestCreation, TableLifecycleRequest) {
    let test = TestCreation::new().await;
    assert_eq!(test.creator().create(&test.request).await.unwrap().status, 200);
    let action = if mode < 2 {
        TableLifecycleAction::Drop {
            purge_requested: mode == 1,
        }
    } else {
        let namespace = if mode == 2 {
            test.parent.identifier.clone()
        } else {
            let target = test.fixture.authority(None, &["destination"]);
            test.fixture.publish(&target).await;
            target.identifier
        };
        TableLifecycleAction::Rename {
            namespace,
            name: "renamed".into(),
        }
    };
    let request = TableLifecycleRequest {
        context: test.fixture.context,
        identity: RequestIdentity {
            operation: OperationId::random(),
            issued_ms: 100,
        },
        principal: "writer".into(),
        namespace: test.parent.identifier.clone(),
        name: "events".into(),
        action,
    };
    (test, request)
}

async fn assert_finished(test: &TestCreation, request: &TableLifecycleRequest, before: &TableHead) {
    let tables = TableRepository::new(test.fixture.store.clone());
    assert!(tables
        .select(request.context, test.parent.namespace, "events")
        .await
        .unwrap()
        .is_none());
    let key = crowdb_access_iceberg::table::storage_head_key(before.storage_location());
    let value = test
        .fixture
        .store
        .get(&key.encode().unwrap())
        .await
        .unwrap()
        .unwrap();
    let StorageRecord::TableHead(head) = StorageRecord::decode(&key, &value.bytes).unwrap() else {
        panic!()
    };
    assert_eq!(head.metadata_location, before.metadata_location);
    assert_eq!(head.metadata_digest, before.metadata_digest);
    assert_eq!(head.table_uuid, before.table_uuid);
    assert_eq!(head.generation, before.generation);
    assert_eq!(head.operation_fence, before.operation_fence + 1);
    match &request.action {
        TableLifecycleAction::Drop { purge_requested } => {
            assert_eq!(head.lifecycle, TableLifecycle::Tombstone);
            let tasks: Vec<_> = test
                .fixture
                .store
                .values
                .load()
                .iter()
                .filter_map(|(key, value)| {
                    let key = StorageKey::decode(key).unwrap();
                    match StorageRecord::decode(&key, &value.bytes).unwrap() {
                        StorageRecord::TablePurgeTask(task) => Some(task),
                        _ => None,
                    }
                })
                .collect();
            assert_eq!(tasks.len(), usize::from(*purge_requested));
            if *purge_requested {
                assert_eq!(&tasks[0].head, head.as_ref());
            }
        }
        TableLifecycleAction::Rename { namespace, name } => {
            assert_eq!(head.lifecycle, TableLifecycle::Ready);
            assert!(head.pending_operation.is_none());
            assert_eq!(head.name_epoch, before.name_epoch + 1);
            let parent = NamespaceRepository::new(test.fixture.store.clone())
                .load(request.context, namespace)
                .await
                .unwrap()
                .unwrap();
            let selected = tables
                .select(request.context, parent.namespace, name)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(selected.head.table, before.table);
        }
    }
}

#[tokio::test]
async fn lifecycle_recovery_survives_every_durable_lost_response_without_file_io() {
    for mode in 0..2 {
        let (baseline, request) = setup(mode).await;
        let before = baseline.fixture.store.writes.load(Ordering::SeqCst);
        TableLifecycles::new(baseline.fixture.store.clone())
            .execute(&request)
            .await
            .unwrap();
        let count = baseline.fixture.store.writes.load(Ordering::SeqCst) - before;
        assert_eq!(count, if mode == 1 { 3 } else { 2 });
        for offset in 1..=count {
            let (test, request) = setup(mode).await;
            let before = TableRepository::new(test.fixture.store.clone())
                .select(request.context, test.parent.namespace, "events")
                .await
                .unwrap()
                .unwrap()
                .head;
            let writes = test.fixture.store.writes.load(Ordering::SeqCst);
            let block_reads = test.blocks.reads.load(Ordering::SeqCst);
            let block_writes = test.blocks.writes.load(Ordering::SeqCst);
            let files: Vec<_> = test
                .fixture
                .store
                .values
                .load()
                .iter()
                .filter(|(key, _)| {
                    matches!(
                        StorageKey::decode(key).unwrap(),
                        StorageKey::NativeTable(TableStorageKey {
                            scope: TableStorageScope::File,
                            ..
                        })
                    )
                })
                .map(|(key, value)| (key.clone(), value.clone()))
                .collect();
            test.fixture
                .store
                .fail_after
                .store(writes + offset, Ordering::SeqCst);
            assert!(
                TableLifecycles::new(test.fixture.store.clone())
                    .execute(&request)
                    .await
                    .is_err(),
                "mode={mode} offset={offset}"
            );
            test.fixture.store.fail_after.store(0, Ordering::SeqCst);
            let recovered = TableLifecycles::new(test.fixture.store.clone())
                .execute(&request)
                .await
                .unwrap();
            assert_eq!(
                recovered.status,
                if mode == 1 && offset == 1 { 204 } else { 404 },
                "mode={mode} offset={offset}"
            );
            assert_finished(&test, &request, &before).await;
            assert_eq!(test.blocks.reads.load(Ordering::SeqCst), block_reads);
            assert_eq!(test.blocks.writes.load(Ordering::SeqCst), block_writes);
            for (key, value) in files {
                assert_eq!(test.fixture.store.get(&key).await.unwrap().unwrap(), value);
            }
        }
    }
}

#[tokio::test]
async fn old_named_delete_targets_the_current_recreated_source() {
    for mode in 0..2 {
        let (test, request) = setup(mode).await;
        let manager = TableLifecycles::new(test.fixture.store.clone());
        assert_eq!(manager.execute(&request).await.unwrap().status, 204);
        let mut recreated = test.request.clone();
        recreated.identity.operation = OperationId::random();
        assert_eq!(test.creator().create(&recreated).await.unwrap().status, 200);
        assert!(TableRepository::new(test.fixture.store.clone())
            .select(request.context, test.parent.namespace, "events")
            .await
            .unwrap()
            .is_some());
        assert_eq!(manager.execute(&request).await.unwrap().status, 204);
        assert!(TableRepository::new(test.fixture.store.clone())
            .select(request.context, test.parent.namespace, "events")
            .await
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn named_delete_has_no_purge_or_principal_response_ledger() {
    let (test, request) = setup(1).await;
    let manager = TableLifecycles::new(test.fixture.store.clone());
    manager.execute(&request).await.unwrap();
    let mut changed = request.clone();
    changed.action = TableLifecycleAction::Drop {
        purge_requested: false,
    };
    assert_eq!(manager.execute(&changed).await.unwrap().status, 404);
    changed.principal = "other".into();
    assert_eq!(manager.execute(&changed).await.unwrap().status, 404);
}

#[tokio::test]
async fn namespace_can_drop_after_table_drop_or_cross_namespace_move() {
    for mode in [0, 1] {
        let (test, request) = setup(mode).await;
        TableLifecycles::new(test.fixture.store.clone())
            .execute(&request)
            .await
            .unwrap();
        let result = NamespaceDropper::new(test.fixture.store.clone())
            .drop_namespace(&test.drop_request())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.status, 204);
    }
}
