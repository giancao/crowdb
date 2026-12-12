// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

mod streaming;
mod upload_faults;

use base64::{engine::general_purpose::STANDARD, Engine};
use crowdb_sdk_dataset::{
    wire::BatchEvent, DatasetClient, FieldDefinition, FieldValue, Manifest, Publication, ReadPlan, Sample,
    Selection,
};

fn endpoint() -> String {
    format!("http://{}:7503", crate::common::management::addresses(13)[12])
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .unwrap()
}

#[tokio::test]
#[ignore = "requires the owned release Dataset fixture"]
async fn listener_authenticates_and_serves_create_open() {
    let client = client();
    let dataset = format!("{}/api/dataset/v1/namespaces/dataset-ns/datasets/e2e", endpoint());
    let denied = client.get(&dataset).send().await.unwrap();
    assert_eq!(denied.status(), reqwest::StatusCode::UNAUTHORIZED);
    let created = client.put(&dataset).bearer_auth("token").send().await.unwrap();
    assert_eq!(created.status(), reqwest::StatusCode::OK);
    let created: serde_json::Value = created.json().await.unwrap();
    assert_eq!(created["name"], "e2e");
    assert!(created["id"].as_str().is_some_and(|id| !id.is_empty()));
    let opened = client.get(&dataset).bearer_auth("token").send().await.unwrap();
    assert_eq!(opened.status(), reqwest::StatusCode::OK);
    assert_eq!(opened.json::<serde_json::Value>().await.unwrap(), created);
}

#[tokio::test]
#[ignore = "requires the owned release Dataset fixture"]
async fn publish_persist_restart_and_scan_round_trip() {
    let client = DatasetClient::new(&endpoint(), "e2e", Some("token".into())).unwrap();
    client.create().await.unwrap();
    let sample_id = STANDARD.encode(b"sample-1");
    let publication = Publication {
        operation: uuid::Uuid::new_v4().simple().to_string(),
        parent: None,
        manifest: Manifest {
            schema: vec![FieldDefinition {
                name: "value".into(),
                required: true,
            }],
            samples: vec![Sample {
                id: sample_id.clone(),
                fields: [(
                    "value".into(),
                    FieldValue::Inline {
                        data: STANDARD.encode(b"payload"),
                    },
                )]
                .into(),
            }],
        },
    };
    let published = client.publish(&publication).await.unwrap();
    crate::common::control::node("kill", 12).await;
    crate::common::control::node("kill", 11).await;
    crate::common::control::node("start", 11).await;
    crate::common::control::node("start", 12).await;
    let persisted = client.manifest(&published.id).await.unwrap();
    assert_eq!(
        serde_json::to_value(persisted).unwrap(),
        serde_json::to_value(&publication.manifest).unwrap()
    );
    let binding = client
        .bind_read(&ReadPlan {
            snapshot: published.id.clone(),
            selection: Selection::Prefix {
                value: STANDARD.encode(b"sample"),
            },
            fields: vec!["value".into()],
            batch_size: 1,
            partition: crowdb_sdk_dataset::WorkerPartition::default(),
            shuffle: None,
        })
        .await
        .unwrap();
    assert_eq!(binding.snapshot, published.id);
    let mut batch = client.next_batch(&binding.cursor).await.unwrap();
    let Some(BatchEvent::Header(header)) = batch.next_event().await.unwrap() else {
        panic!("expected Dataset batch header");
    };
    assert_eq!(header.snapshot, published.id);
    assert_eq!(header.sample_ids, [sample_id]);
    assert_eq!(header.fields.len(), 1);
    assert_eq!(header.fields[0].field, "value");
    assert_eq!(header.fields[0].length, 7);
    assert!(header.end);
    assert!(header.next.is_none());
    let mut payload = Vec::new();
    loop {
        match batch.next_event().await.unwrap() {
            Some(BatchEvent::Data(bytes)) => payload.extend_from_slice(&bytes),
            Some(BatchEvent::FieldEnd) => break,
            other => panic!("unexpected Dataset field event {other:?}"),
        }
    }
    assert_eq!(payload, b"payload");
    assert!(matches!(batch.next_event().await.unwrap(), Some(BatchEvent::End)));
    assert!(batch.next_event().await.unwrap().is_none());
}
