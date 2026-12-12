// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

//! Catalog scans paginate over independently stored payloads.

use crowdb_access_iceberg::catalog::{CatalogContext, CatalogRepository, RoutedCatalogStore};
use crowdb_access_iceberg::key::{IcebergKey, OperationId};
use crowdb_access_iceberg::operation::PayloadStore;
use crowdb_chunk_kv_client::MultiScanRequest;
use crowdb_protocol::chunk_kv::ScanDirection;

use super::TestNativeStorage;

pub(super) async fn catalog_keys(
    store: &RoutedCatalogStore,
    context: CatalogContext,
) -> std::collections::BTreeSet<Vec<u8>> {
    let range = IcebergKey::catalog_range(context.catalog);
    let mut request = MultiScanRequest {
        start: Some(range.start.clone()),
        end: Some(range.end.clone()),
        direction: ScanDirection::Forward,
        max_items: 20,
        max_bytes: 1024 * 1024,
        continuation: None,
    };
    let mut keys = std::collections::BTreeSet::new();
    loop {
        let page = store.scan(request.clone()).await.unwrap();
        for item in page.items {
            assert!(range.contains(&item.key));
            assert!(keys.insert(item.key));
        }
        assert!(
            keys.len() <= 10_000,
            "fixture catalog exceeded its inventory bound"
        );
        request.continuation = page.continuation;
        if request.continuation.is_none() {
            return keys;
        }
    }
}

pub async fn verify_catalog_scan(stack: &TestNativeStorage, repository: &CatalogRepository) {
    let store = stack.store().await;
    let context = repository.status().await.unwrap().0.context;
    let payloads = PayloadStore::new(store.clone());
    for byte in 0..3 {
        let value = vec![byte; 8];
        let reference = payloads
            .put(context.catalog, OperationId::random(), &value)
            .await
            .unwrap();
        assert_eq!(payloads.get(&reference).await.unwrap(), value);
    }
    let range = IcebergKey::catalog_range(context.catalog);
    let mut scan = MultiScanRequest {
        start: Some(range.start.clone()),
        end: Some(range.end.clone()),
        direction: ScanDirection::Forward,
        max_items: 1,
        max_bytes: 64 * 1024,
        continuation: None,
    };
    let mut count = 0;
    loop {
        let page = store.scan(scan.clone()).await.unwrap();
        assert!(page.items.len() <= 1);
        for item in &page.items {
            assert!(range.contains(&item.key));
        }
        count += page.items.len();
        scan.continuation = page.continuation;
        if scan.continuation.is_none() {
            break;
        }
        assert!(count <= 4);
    }
    assert_eq!(count, 4);
    scan.start = None;
    assert!(store.scan(scan).await.is_err());
}
