use super::*;

struct TestWriteIntent {
    disk: Arc<RecordingDiskWriter>,
    failed: bool,
    calls: AtomicUsize,
    length: AtomicU64,
}

struct CountingIntent(AtomicUsize);

#[async_trait]
impl crowdb_chunk_client::SmallWriteIntent for CountingIntent {
    async fn before_write(&self, _location: &crowdb_protocol::chunkdb::rpc::Location) -> Result<()> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[async_trait]
impl crowdb_chunk_client::SmallWriteIntent for TestWriteIntent {
    async fn before_write(&self, location: &crowdb_protocol::chunkdb::rpc::Location) -> Result<()> {
        assert_eq!(self.disk.calls(), 0);
        assert!(location.chunk_id.is_some());
        assert_eq!(location.logical_length, 16);
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.length.store(location.length, Ordering::Relaxed);
        if self.failed {
            Err(IoError::WriteFailed("intent persistence failed".into()))
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
async fn exact_location_intent_precedes_disk_writes_and_matches_the_returned_frame() {
    let policy = policy();
    let copies = policy.mirror_copies;
    let (client, _, disk) = client(policy);
    let intent = Arc::new(TestWriteIntent {
        disk: disk.clone(),
        failed: false,
        calls: AtomicUsize::new(0),
        length: AtomicU64::new(0),
    });
    let mut writer = client.prepare_small_write(16).await.unwrap();
    writer
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    let locations = writer.finish_durable_with_intent(intent.clone()).await.unwrap();
    assert_eq!(intent.calls.load(Ordering::Relaxed), 1);
    assert_eq!(intent.length.load(Ordering::Relaxed), locations[0].length);
    assert_eq!(
        disk.syncs.load(Ordering::Relaxed),
        usize::try_from(copies).unwrap()
    );
    client.shutdown_small_writes().await.unwrap();
}

#[tokio::test]
async fn failed_intent_never_writes_object_bytes_or_returns_a_location() {
    let (client, _, disk) = client(policy());
    let intent = Arc::new(TestWriteIntent {
        disk: disk.clone(),
        failed: true,
        calls: AtomicUsize::new(0),
        length: AtomicU64::new(0),
    });
    let mut writer = client.prepare_small_write(16).await.unwrap();
    writer
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    assert!(writer.finish_durable_with_intent(intent.clone()).await.is_err());
    assert_eq!(intent.calls.load(Ordering::Relaxed), 1);
    assert_eq!(disk.calls(), 0);
    if let Err(error) = client.shutdown_small_writes().await {
        assert!(matches!(error, IoError::WriteFailed(message) if message == "intent persistence failed"));
    }
}

#[tokio::test]
async fn durable_intent_is_not_relocated_after_mirror_repair_exhaustion() {
    let (client, _, disk) = client(policy());
    disk.fail.store(true, Ordering::Relaxed);
    let intent = Arc::new(CountingIntent(AtomicUsize::new(0)));
    let mut writer = client.prepare_small_write(16).await.unwrap();
    writer
        .on_data(Bytes::from_static(b"0123456789abcdef"))
        .await
        .unwrap();
    assert!(matches!(
        writer.finish_durable_with_intent(intent.clone()).await,
        Err(IoError::WriteFailed(_))
    ));
    assert_eq!(intent.0.load(Ordering::Relaxed), 1);
    assert_eq!(client.small_write_metrics().exhausted_repairs, 1);
    let _ = client.shutdown_small_writes().await;
}

#[tokio::test(start_paused = true)]
async fn durable_batches_return_after_all_mirrors_sync_without_publishing_a_cursor() {
    let (client, allocator, disk) = client(policy());
    allocator.fail_advances.store(true, Ordering::Relaxed);
    let mut end = 0;
    for byte in [1, 2, 3] {
        let mut writer = client.prepare_small_write(16).await.unwrap();
        writer.on_data(Bytes::from(vec![byte; 16])).await.unwrap();
        let location = writer.finish_durable().await.unwrap().remove(0);
        assert_eq!(location.offset, end);
        end += location.length + u64::from(location.padding_length);
        let chunk = allocator
            .query_chunk(QueryChunkRequest {
                chunk_id: location.chunk_id,
            })
            .await
            .unwrap()
            .chunk
            .unwrap();
        assert_eq!(chunk.state, ChunkState::Active as i32);
        assert_eq!(chunk.acknowledged_cursor, 0);
        assert_eq!(disk.syncs.load(Ordering::Relaxed), usize::from(byte) * 3);
        assert!(writer.finish_durable().await.is_err());
    }
    client.shutdown_small_writes().await.unwrap();
    assert_eq!(allocator.snapshot().2, 0);
}

#[tokio::test(start_paused = true)]
async fn cancelling_the_caller_after_dispatch_keeps_its_intent_and_written_range() {
    let (client, allocator, disk) = client(policy());
    let intent = Arc::new(TestWriteIntent {
        disk: disk.clone(),
        failed: false,
        calls: AtomicUsize::new(0),
        length: AtomicU64::new(0),
    });
    let first = Bytes::from_static(b"0123456789abcdef");
    let mut writer = client.prepare_small_write(first.len()).await.unwrap();
    writer.on_data(first.clone()).await.unwrap();
    disk.delay_ms.store(100, Ordering::Relaxed);
    let submitted = intent.clone();
    let caller = tokio::spawn(async move { writer.finish_durable_with_intent(submitted).await });
    tokio::time::timeout(Duration::from_secs(1), async {
        while disk.calls() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    assert!(disk.writes.lock().unwrap().is_empty());
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());

    let mut next = client.prepare_small_write(4).await.unwrap();
    next.on_data(Bytes::from_static(b"next")).await.unwrap();
    let next = next.finish_durable().await.unwrap().remove(0);
    let id = next.chunk_id.unwrap();
    assert_eq!(next.offset, 4096);
    assert_eq!(intent.calls.load(Ordering::Relaxed), 1);
    assert_eq!(intent.length.load(Ordering::Relaxed), frame_bytes(first.len()));
    assert_eq!(disk.syncs.load(Ordering::Relaxed), 6);
    {
        let images = disk.writes.lock().unwrap();
        assert_eq!(images.len(), 6);
        for (_, _, data) in &images[..3] {
            assert_eq!(parse_frame(data, id).unwrap().payload, first.as_ref());
        }
        for (_, _, data) in &images[3..] {
            assert_eq!(parse_frame(data, id).unwrap().payload, b"next");
        }
    }
    client.shutdown_small_writes().await.unwrap();
    assert_eq!(allocator.snapshot(), (1, 0, 0, 1, 0));
}
