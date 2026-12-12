// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#[path = "common/dataset.rs"]
mod dataset;
#[path = "../../../lib/crowdb-access-dataset/tests/common/publication.rs"]
mod publication;

use crowdb_access_dataset::{DatasetAuthority, DatasetIdentity, NamespacePath, OperationId};
use dataset::{TestDatasetHttp, TestStore};
use reqwest::Client;
use std::sync::Arc;

async fn assert_manifest_status(
    client: &Client,
    origin: &str,
    snapshot: crowdb_access_dataset::SnapshotId,
    expected: u16,
) {
    let path = format!(
        "{origin}/api/dataset/v1/namespaces/dataset-ns/datasets/legacy/snapshots/{snapshot}/manifest"
    );
    let response = client.get(path).bearer_auth("secret").send().await.unwrap();
    let actual = response.status().as_u16();
    assert_eq!(actual, expected, "{}", response.text().await.unwrap());
}

#[tokio::test]
async fn json_manifest_reads_admit_only_complete_live_resources() {
    let store = Arc::new(TestStore::default());
    let authority = DatasetAuthority::new(store.clone());
    let identity = DatasetIdentity::new(NamespacePath::root(), "legacy").unwrap();
    authority.create_dataset(identity.clone()).await.unwrap();
    let snapshot = authority
        .prepare_snapshot_with_operation(
            &identity,
            None,
            publication::publication_manifest(1),
            OperationId::random(),
        )
        .await
        .unwrap();
    let test = TestDatasetHttp::start(store).await;
    let client = Client::new();
    assert_manifest_status(&client, &test.origin, snapshot, 404).await;
    authority
        .complete_snapshot_candidate(&identity, snapshot)
        .await
        .unwrap();
    assert_eq!(authority.latest(&identity).await.unwrap(), None);
    assert_manifest_status(&client, &test.origin, snapshot, 200).await;
    authority.begin_reclaim(&identity, snapshot).await.unwrap();
    assert_manifest_status(&client, &test.origin, snapshot, 409).await;
    drop(client);
    test.stop().await;
}

#[tokio::test]
async fn retired_bincode_routes_return_not_found() {
    let test = TestDatasetHttp::start(Arc::new(TestStore::default())).await;
    let client = Client::new();
    for (method, route) in [
        (reqwest::Method::GET, "open"),
        (reqwest::Method::POST, "publish"),
        (reqwest::Method::POST, "manifest"),
        (reqwest::Method::POST, "scan"),
    ] {
        let response = client
            .request(method, format!("{}/v1/dataset/{route}", test.origin))
            .bearer_auth("secret")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND, "{route}");
    }
    drop(client);
    test.stop().await;
}
