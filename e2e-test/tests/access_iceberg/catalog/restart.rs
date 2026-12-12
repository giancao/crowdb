// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::TestNativeStorage;
use crowdb_access_iceberg::catalog::CatalogContext;
use crowdb_access_iceberg::key::OperationId;
use crowdb_access_iceberg::operation::PayloadStore;

pub async fn verify_recovery(stack: &mut TestNativeStorage, context: CatalogContext) {
    let store = stack.store().await;
    let property_request = super::property::prepare(store.clone(), context).await;
    let creation_request = super::creation::prepare(store.clone(), context).await;
    let drop_request = super::dropping::prepare(store.clone(), context).await;
    let body = vec![23; 70 * 1024];
    let payload = PayloadStore::new(store)
        .put(context.catalog, OperationId::random(), &body)
        .await
        .unwrap();
    stack.restart_catalog().await;
    let recovered_store = stack.store().await;
    super::property::verify(recovered_store.clone(), &property_request).await;
    super::creation::verify(recovered_store.clone(), &creation_request).await;
    super::dropping::verify(recovered_store.clone(), &drop_request).await;
    assert_eq!(
        PayloadStore::new(recovered_store).get(&payload).await.unwrap(),
        body
    );
}
