// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use std::sync::Arc;
use std::time::Duration;

use crowdb_access_iceberg::catalog::{CatalogContext, RoutedCatalogStore};
use crowdb_access_iceberg::namespace::{NamespaceIdentifier, NamespaceRepository};

pub async fn verify(store: Arc<RoutedCatalogStore>, context: CatalogContext) {
    let name = "background-recovered";
    let interrupted = super::creation::prepare_named(store.clone(), context, name).await;
    let parent = NamespaceIdentifier::new(vec![name.into()]).unwrap();
    let reader = NamespaceRepository::new(store.clone());
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let current = reader.load(context, &parent).await.unwrap().unwrap();
            if current.creating_child.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    super::creation::verify(store, &interrupted).await;
}
