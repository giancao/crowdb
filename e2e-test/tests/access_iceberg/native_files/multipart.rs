// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_access_iceberg::catalog::CatalogContext;
use crowdb_access_iceberg::file::{
    FileIdentity, MultipartLimits, MultipartMutation, MultipartPart, MultipartPhase, MultipartRecovery,
    MultipartRepository, MultipartSelection, MultipartSession, TableLocation,
};
use crowdb_access_iceberg::key::{FileId, OperationId};
use crowdb_chunk_client::ChunkIoWriter;

use super::{chunks, TestNativeStorage};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned release native-file storage"]
async fn native_file_multipart_progress_and_bytes_survive_catalog_storage_restart() {
    let mut stack = TestNativeStorage::new();
    let context = super::seed_root(&stack).await;
    Box::pin(verify_restart(&mut stack, context, super::owner(context).table)).await;
}

fn initial_session(context: CatalogContext, table: TableLocation) -> MultipartSession {
    MultipartSession {
        context,
        upload: OperationId::random(),
        owner: FileIdentity {
            table,
            file: FileId::random(),
        },
        location: table.file("multipart/native.bin").unwrap(),
        principal: [1; 32],
        revision: 1,
        created_ms: 100,
        expires_ms: 10_100,
        limits: MultipartLimits {
            max_parts: 10,
            max_part_bytes: 100,
            max_file_bytes: 1000,
            max_staged_bytes: 1000,
            ttl_ms: 10_000,
        },
        phase: MultipartPhase::Open,

        completion: None,
        published: None,
    }
}

pub async fn verify_restart(stack: &mut TestNativeStorage, context: CatalogContext, table: TableLocation) {
    let client = chunks(stack).await;
    let initial = initial_session(context, table);
    let repository = MultipartRepository::new(stack.store().await);
    repository.begin(&initial, 100).await.unwrap();
    let owner = FileIdentity {
        table,
        file: FileId::random(),
    };
    let data = b"durable multipart bytes";
    let mut writer = client
        .prepare_small_write_for_key(data.len(), owner.file.as_bytes())
        .await
        .unwrap();
    writer.on_data(bytes::Bytes::from_static(data)).await.unwrap();
    let locations = writer.finish_durable().await.unwrap();
    let part = MultipartPart {
        upload: initial.upload,
        number: 1,
        revision: 1,
        modified_ms: 101,
        owner,
        stream: crowdb_access_iceberg::file::MultipartStreamPart {
            length: data.len() as u64,
            bytes: bincode::serialize(&locations).unwrap(),
            etag: format!("{:x}", <md5::Md5 as md5::Digest>::digest(data)),
        },
    };
    let saved = repository
        .put_stream_part(&initial, &part, 101)
        .await
        .unwrap()
        .unwrap();
    let current = repository.load(context, initial.upload).await.unwrap().unwrap();
    assert_eq!(current, initial);
    let selection = MultipartSelection::with_stream_parts(&[saved]).unwrap();
    let recovery = MultipartRecovery::new(stack.store().await);
    let MultipartMutation::Applied { session: frozen, .. } = repository
        .freeze_completion(&current, &selection, 103)
        .await
        .unwrap()
    else {
        panic!("freeze must accept this selected part generation");
    };
    let page = recovery.recover_page(context, None, 104).await.unwrap();
    assert!(page.failures.is_empty(), "{:?}", page.failures);
    assert_eq!((page.progressed, page.retained), (0, 1));

    assert_eq!(
        client
            .read_range(&locations, 0, data.len() as u64)
            .await
            .unwrap()
            .concat(),
        data
    );
    let current = repository.load(context, initial.upload).await.unwrap().unwrap();
    assert_eq!(current, frozen);
    assert_eq!(current.completion.as_ref().unwrap().progress.completed_bytes, 0);
    client.shutdown_small_writes().await.unwrap();
    drop(recovery);
    drop(repository);
    drop(client);
    stack.restart_catalog().await;
    verify_retried(stack, &initial, &frozen, &selection).await;
}

async fn verify_retried(
    stack: &TestNativeStorage,
    initial: &MultipartSession,
    frozen: &MultipartSession,
    selection: &MultipartSelection,
) {
    let client = chunks(stack).await;
    let repository = MultipartRepository::new(stack.store().await);
    let recovered = repository
        .load(initial.context, initial.upload)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&recovered, frozen);
    let progress = &recovered.completion.as_ref().unwrap().progress;
    assert_eq!((progress.next_part, progress.completed_bytes), (0, 0));
    let recovery = MultipartRecovery::new(stack.store().await);
    for _ in 0..3 {
        let page = recovery.recover_page(initial.context, None, 105).await.unwrap();
        assert!(page.failures.is_empty(), "{:?}", page.failures);
        assert_eq!((page.progressed, page.retained), (0, 1));
    }
    let page = recovery.recover_page(initial.context, None, 105).await.unwrap();
    assert_eq!((page.progressed, page.retained), (0, 1));

    let current = repository
        .load(initial.context, initial.upload)
        .await
        .unwrap()
        .unwrap();
    let update = repository
        .prepare_stream_publication(&current, selection, 106)
        .await
        .unwrap();
    let MultipartMutation::Applied {
        session: publishing, ..
    } = update
    else {
        panic!("publishing state")
    };
    let record = repository
        .publish(&publishing)
        .await
        .unwrap()
        .into_value()
        .unwrap();
    let locations = record.content.locations(record.length).unwrap().unwrap();
    assert_eq!(
        client
            .read_range(&locations, 0, record.length)
            .await
            .unwrap()
            .concat(),
        b"durable multipart bytes"
    );
    let published = repository
        .load(initial.context, initial.upload)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published.published, Some(record.file));
    client.shutdown_small_writes().await.unwrap();
}
