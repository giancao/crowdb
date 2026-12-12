// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_common::local_disk::{
    open_local_disk, DiskEvent, InstanceId, LocalDiskRange, LocalStore, LocalVolume,
};
use crowdb_paxos_kv::paxos::roles::PxBallot;
use crowdb_paxos_kv::wal::{
    local_volume::{LocalWalSet, SharedVolume},
    replay::replay_group,
    segment_meta::load_segment_meta,
    IoBackend, WALRecord, WalConfig, WalEngine,
};
use std::{
    fs, io,
    path::Path,
    sync::{Arc, Mutex},
};

pub(super) const SIZE: u64 = 4 * 1024 * 1024;
pub(super) fn medium(path: &Path) -> io::Result<LocalDiskRange> {
    bounded_medium(path, SIZE)
}

fn bounded_medium(path: &Path, size: u64) -> io::Result<LocalDiskRange> {
    Ok(open_local_disk(path, std::slice::from_ref(&(4096..size - 4096)), 4096, true)?.remove(0))
}

// A closed writer can briefly retain an exclusive volume until its pipeline exits.
async fn cold_medium(path: &Path, size: u64) -> io::Result<LocalDiskRange> {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            match bounded_medium(path, size) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => tokio::task::yield_now().await,
                result => break result,
            }
        }
    })
    .await
    .map_err(io::Error::other)?
}

fn count_io(disk: &LocalDiskRange) -> impl Fn(&str) {
    // Count physical writes and completed barriers for each distinct operation.
    let counts = Arc::new(Mutex::new((0usize, 0usize, 0usize)));
    let measured = counts.clone();
    disk.set_io_hook_for_tests(Some(Arc::new(move |event| {
        let mut count = measured.lock().unwrap();
        match event {
            DiskEvent::BeforeWrite(_, n) => {
                count.0 += 1;
                count.1 += n;
            }
            DiskEvent::AfterSync => count.2 += 1,
            DiskEvent::BeforeSync => {}
        }
        Ok(())
    })));
    move |name| {
        let (writes, bytes, barriers) = std::mem::take(&mut *counts.lock().unwrap());
        eprintln!("{name}: {writes} writes, {bytes} bytes, {barriers} barriers");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_pool_seals_cold_reopens_and_syncs_each_normal_batch_once() -> io::Result<()> {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-local-set");
    let mut paths = Vec::new();
    let mut disks = Vec::<(_, SharedVolume)>::new();
    let mut media = Vec::new();
    for i in 1..=2 {
        let path = temp.path().join(format!("disk{i}"));
        fs::File::create(&path)?.set_len(SIZE)?;
        let m = medium(&path)?;
        let v = LocalVolume::format(m.clone(), [i; 16], 16384)?;
        paths.push(path);
        disks.push((temp.path().join(format!("pipeline{i}")), Arc::new(Mutex::new(v))));
        media.push(m);
    }
    let id = InstanceId {
        store: 19,
        group: 17,
        replica: 3,
        creation: [77; 16],
    };
    let cfg = WalConfig {
        wal_disks: disks.iter().map(|(p, _)| p.clone()).collect(),
        wal_segment_size: 8192,
        ..Default::default()
    };
    let set = LocalWalSet::create(id, &disks, 8192)?;
    assert!(LocalWalSet::open(id, &disks[..1], 8192).is_err());
    let mut swapped = disks.clone();
    swapped.reverse();
    assert!(LocalWalSet::open(id, &swapped, 8192).is_err());
    drop(swapped);
    let backend = Arc::new(IoBackend::LocalVolumes(set));
    let wal = WalEngine::create(backend.clone(), cfg.clone(), 17).await?;
    for slot in 1..=8 {
        wal.append(&WALRecord::from_promised(17, 9, slot, PxBallot::new(0, 3)))
            .await?;
    }
    let events = Arc::new(Mutex::new(Vec::new()));
    for m in &media {
        let events = events.clone();
        m.set_io_hook_for_tests(Some(Arc::new(move |event| {
            events.lock().unwrap().push(event);
            Ok(())
        })));
    }
    wal.append(&WALRecord::from_promised(17, 9, 9, PxBallot::new(0, 3)))
        .await?;
    for m in &media {
        m.set_io_hook_for_tests(None);
    }
    assert!(matches!(
        &events.lock().unwrap()[..],
        [
            DiskEvent::BeforeWrite(_, 4096),
            DiskEvent::BeforeSync,
            DiskEvent::AfterSync
        ]
    ));
    wal.seal_all().await?;
    let mut sealed = 0;
    let mut count = 0;
    for (dir, v) in &disks {
        let meta = load_segment_meta(&backend, &dir.join("group17"), 17).await?;
        sealed += meta.live().count();
        for row in meta.live() {
            count += row.record_count;
            assert!(row.seal_length > 0 && row.seal_length < 8192);
            assert!(row.min_slot >= 1 && row.max_slot <= 9);
            let volume = v.lock().unwrap();
            let info = volume.binding(LocalStore::Wal, id, row.segment_id)?.info();
            assert_eq!(row.epoch.unwrap().bits().to_le_bytes(), info.identity);
        }
    }
    assert_eq!(count, 9);
    assert!(sealed > 0);
    wal.append(&WALRecord::from_promised(17, 10, 10, PxBallot::new(0, 3)))
        .await?;
    wal.flush_all().await?;
    drop(wal);
    drop(backend);
    drop(media);
    drop(disks);
    let mut cold_disks = Vec::new();
    for (disk, path) in cfg.wal_disks.iter().zip(paths) {
        let range = cold_medium(&path, SIZE).await?;
        cold_disks.push((disk.clone(), Arc::new(Mutex::new(LocalVolume::open(range)?))));
    }
    let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::open(id, &cold_disks, 8192)?));
    let replay = replay_group(&backend, &cfg.wal_disks, 17).await?;
    let mut slots: Vec<_> = replay.records.iter().map(|r| r.slot).collect();
    slots.sort_unstable();
    assert_eq!(slots, (1..=10).collect::<Vec<_>>());
    assert!(replay.pending_entries.iter().any(|e| e.unsealed));
    assert!(!cfg.wal_disks.iter().any(|p| p.exists()));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tree_checkpoints_and_reopens_on_blocks_returned_by_wal_gc() -> Result<(), Box<dyn std::error::Error>>
{
    let dir = crowdb_test_harness::test_dirs::tempdir_in_test_data("shared-local-tree-wal-gc");
    let path = dir.path().join("image");
    fs::File::create(&path)?.set_len(SIZE)?;
    shared_tree_cycle(dir.path(), &path, &path).await
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires an exclusively owned disposable Linux loop device and image"]
async fn loop_device_wal_gc_tree_checkpoint_and_file_image_reopen() -> Result<(), Box<dyn std::error::Error>>
{
    use std::os::unix::fs::FileTypeExt;
    let image = fs::canonicalize(std::env::var_os("CROWDB_TEST_POOL_IMAGE").unwrap())?;
    let device = fs::canonicalize(std::env::var_os("CROWDB_TEST_POOL_LOOP").unwrap())?;
    let name = device.file_name().unwrap().to_str().unwrap();
    let num = name.strip_prefix("loop").unwrap();
    assert!(!num.is_empty() && num.bytes().all(|b| b.is_ascii_digit()));
    assert_eq!(device.parent(), Some(Path::new("/dev")));
    assert!(device.metadata()?.file_type().is_block_device());
    let source = fs::read_to_string(Path::new("/sys/class/block").join(name).join("loop/backing_file"))?;
    assert_eq!(fs::canonicalize(source.trim_end())?, image);
    assert_eq!(image.metadata()?.len(), SIZE);
    let before = fs::read(&image)?;
    shared_tree_cycle(image.parent().unwrap(), &device, &image).await?;
    let after = fs::read(&image)?;
    assert_eq!(&before[..4096], &after[..4096]);
    assert_eq!(&before[before.len() - 4096..], &after[after.len() - 4096..]);
    Ok(())
}

async fn shared_tree_cycle(
    dir: &Path,
    path: &Path,
    reopen_path: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::wal::gc::run_gc_with_watermark;
    use crowdb_tree_ffi::{AsyncCrowdbtree, Config, Crowdbtree, PageStore};
    let disk = medium(path)?;
    let v = Arc::new(Mutex::new(LocalVolume::format(disk.clone(), [18; 16], 16384)?));
    let record = count_io(&disk);
    let id = InstanceId {
        store: 1,
        group: 7,
        replica: 27,
        creation: [27; 16],
    };
    let paths = vec![(dir.join("wal"), v.clone())];
    let config = WalConfig {
        wal_disks: vec![paths[0].0.clone()],
        wal_segment_size: 16384,
        wal_min_retention_secs: 0,
        ..Default::default()
    };
    let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::create(id, &paths, 16384)?));
    let wal = WalEngine::create(backend.clone(), config.clone(), 7).await?;
    record("create WAL");
    for slot in 1..=6 {
        wal.append(&WALRecord::from_promised(7, slot, slot, PxBallot::new(0, 27)))
            .await?;
        record("allocate segment and append");
        wal.seal_all().await?;
        record("seal");
    }
    let pre_gc: Vec<_> = v
        .lock()
        .unwrap()
        .bindings(LocalStore::Wal, id)?
        .map(|(_, b)| b.extent.first)
        .collect();
    assert_eq!(pre_gc.len(), 6);
    let reader = v.lock().unwrap().binding(LocalStore::Wal, id, 2)?;
    assert_eq!(run_gc_with_watermark(&wal, 7).await?, 4);
    assert_eq!(
        v.lock()
            .unwrap()
            .bindings(LocalStore::Wal, id)?
            .map(|(key, _)| key)
            .collect::<Vec<_>>(),
        [2, 6]
    );
    drop(reader);
    assert_eq!(run_gc_with_watermark(&wal, 7).await?, 1);
    record("GC five WAL segments over two passes");
    let mut cfg = Config {
        page_store: Some(Arc::new(PageStore::open_local_volume(v.clone(), id, true)?)),
        ..Default::default()
    };
    cfg.tuning.min_retained_roots = 2;
    cfg.tuning.root_retention_duration_ms = 0;
    let tree = Arc::new(Crowdbtree::open_async(&cfg).await?);
    assert_eq!(tree.durable_coverage(), 0);
    record("create empty Tree");
    for slot in 1..=3 {
        tree.apply_put(slot, b"key", &vec![u8::try_from(slot)?; 20_001])?;
        AsyncCrowdbtree::from_handle(tree.clone())
            .flush_with_persistent()
            .await?;
        record("Tree checkpoint");
    }
    let used: Vec<_> = v
        .lock()
        .unwrap()
        .bindings(LocalStore::Tree, id)?
        .map(|(_, info)| info.extent.first)
        .collect();
    assert!(used.iter().any(|b| pre_gc.contains(b)));
    assert_eq!(tree.oldest_retained_coverage(), Some(2));
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .map_err(|(e, _)| e)?
        .wait()
        .await?;
    drop((cfg, wal, backend, paths, v));
    disk.set_io_hook_for_tests(None);
    drop(disk);
    let range = cold_medium(reopen_path, SIZE).await?;
    let v = Arc::new(Mutex::new(LocalVolume::open(range)?));
    let cfg = Config {
        page_store: Some(Arc::new(PageStore::open_local_volume(v.clone(), id, false)?)),
        ..Default::default()
    };
    let tree = Crowdbtree::open_async(&cfg).await?;
    assert_eq!(tree.get(b"key")?, Some((3, vec![3; 20_001])));
    assert_eq!(tree.oldest_retained_coverage(), Some(2));
    let paths = vec![(config.wal_disks[0].clone(), v)];
    let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::open(id, &paths, 16384)?));
    let replay = replay_group(&backend, &config.wal_disks, 7).await?;
    assert_eq!(replay.records.iter().map(|r| r.slot).collect::<Vec<_>>(), vec![6]);
    assert_eq!(replay.max_segment_id, 6);
    tree.begin_close().map_err(|(e, _)| e)?.wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fixed_interval_rotates_before_overflow_and_places_an_oversized_record_contiguously(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::paxos::roles::PxLogEntry;
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("shared-wal-capacity");
    let path = tmp.path().join("device");
    fs::File::create(&path)?.set_len(SIZE)?;
    let v = Arc::new(Mutex::new(LocalVolume::format(medium(&path)?, [1; 16], 4096)?));
    let id = InstanceId {
        store: 1,
        group: 8,
        replica: 2,
        creation: [5; 16],
    };
    let paths = vec![(tmp.path().join("wal"), v.clone())];
    let wal_cfg = WalConfig {
        wal_disks: vec![paths[0].0.clone()],
        wal_segment_size: 8192,
        ..Default::default()
    };
    let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::create(id, &paths, 8192)?));
    let mut unsafe_cfg = wal_cfg.clone();
    unsafe_cfg.wal_skip_fsync = true;
    assert!(WalEngine::create(backend.clone(), unsafe_cfg, 8).await.is_err());
    let wal = WalEngine::create(backend.clone(), wal_cfg.clone(), 8).await?;
    let mut records = Vec::new();
    for (slot, n) in [(9, 5000), (3, 5000), (7, 21000)] {
        let bytes = (0..n)
            .map(|i| u8::try_from((i * 23 + i / 17) % 256).unwrap())
            .collect::<Vec<_>>();
        let entry = PxLogEntry {
            term: 11,
            slot,
            ballot: PxBallot::new(1, 2),
            payload: bytes.into(),
        };
        let record = WALRecord::from_accepted(8, &entry);
        wal.append(&record).await?;
        records.push(record);
    }
    wal.seal_all().await?;
    let seals = load_segment_meta(&backend, &paths[0].0.join("group8"), 8).await?;
    let rows = seals.live().collect::<Vec<_>>();
    assert_eq!(
        rows.iter()
            .map(|r| (r.min_slot, r.max_slot, r.record_count))
            .collect::<Vec<_>>(),
        [(9, 9, 1), (3, 3, 1), (7, 7, 1)]
    );
    let large = v
        .lock()
        .unwrap()
        .binding(LocalStore::Wal, id, rows[2].segment_id)?;
    assert!(rows[2].seal_length > 8192 && large.capacity() >= rows[2].seal_length);
    assert_eq!(large.info().extent.blocks, rows[2].seal_length.div_ceil(4096));
    let replay = replay_group(&backend, &wal_cfg.wal_disks, 8).await?;
    for r in records {
        assert!(replay.records.contains(&r));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_power_cut_while_appending_loses_only_the_unacknowledged_active_suffix(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::paxos::roles::PxLogEntry;
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("shared-wal-inflight-media");
    let path = tmp.path().join("device");
    fs::File::create(&path)?.set_len(SIZE)?;
    let m = medium(&path)?;
    let disk = Arc::new(Mutex::new(LocalVolume::format(m.clone(), [19; 16], 16384)?));
    let id = InstanceId {
        store: 1,
        group: 4,
        replica: 1,
        creation: [8; 16],
    };
    let dir = tmp.path().join("wal");
    let sets = [(dir.clone(), disk.clone())];
    let cfg = WalConfig {
        wal_disks: vec![dir.clone()],
        wal_segment_size: 65536,
        ..Default::default()
    };
    let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::create(id, &sets, 65536)?));
    let wal = WalEngine::create(backend, cfg.clone(), id.group).await?;
    let first = WALRecord::from_promised(id.group, 3, 1, PxBallot::new(0, 2));
    wal.append(&first).await?;
    let before = fs::read(&path)?;
    let writes = Arc::new(Mutex::new(Vec::new()));
    let seen = writes.clone();
    m.set_io_hook_for_tests(Some(Arc::new(move |e| {
        if let DiskEvent::BeforeWrite(off, n) = e {
            seen.lock().unwrap().push((off, n));
        }
        Ok(())
    })));
    let large = WALRecord::from_accepted(
        id.group,
        &PxLogEntry {
            term: 4,
            slot: 2,
            ballot: PxBallot::new(0, 2),
            payload: vec![0xb4; 12480].into(),
        },
    );
    wal.append(&large).await?;
    m.set_io_hook_for_tests(None);
    let after = fs::read(&path)?;
    let writes = writes.lock().unwrap().clone();
    assert_eq!(writes.len(), 1);
    let (off, n) = writes[0];
    assert!(n >= 3 * 4096);
    // The OS may persist any prefix of these sectors before returning from sync.
    // A torn sector also leaves the earlier record and its CRC byte-identical.
    let first_byte = usize::try_from(off + 4096)?;
    for (cut, length) in [0, 4096, 4096 + 209, 8192, n].into_iter().enumerate() {
        let mut image = before.clone();
        image[first_byte..first_byte + length].copy_from_slice(&after[first_byte..first_byte + length]);
        let p = tmp.path().join(format!("crash-{cut}"));
        fs::write(&p, image)?;
        let v = Arc::new(Mutex::new(LocalVolume::open(medium(&p)?)?));
        let disks = [(dir.clone(), v)];
        let replay = replay_group(
            &Arc::new(IoBackend::LocalVolumes(LocalWalSet::open(id, &disks, 65536)?)),
            &cfg.wal_disks,
            id.group,
        )
        .await?;
        let mut expected = vec![first.clone()];
        if length == n {
            expected.push(large.clone());
        }
        assert_eq!(replay.records, expected, "cut after {length} bytes");
        assert!(replay.pending_entries.iter().any(|e| e.unsealed));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_full_shared_interval_can_gc_and_accept_wal_again_while_preserving_the_tree(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::wal::gc::run_gc_with_watermark;
    use crowdb_tree_ffi::{AsyncCrowdbtree, Config, Crowdbtree, PageStore};
    let tmp = crowdb_test_harness::test_dirs::tempdir_in_test_data("real-full-wal-tree");
    let path = tmp.path().join("disk");
    let size = 1024 * 1024;
    fs::File::create(&path)?.set_len(size)?;
    let m = bounded_medium(&path, size)?;
    let v = Arc::new(Mutex::new(LocalVolume::format(m, [33; 16], 16384)?));
    let id = InstanceId {
        store: 1,
        group: 3,
        replica: 2,
        creation: [1; 16],
    };
    let tree_cfg = Config {
        page_store: Some(Arc::new(PageStore::open_local_volume(v.clone(), id, true)?)),
        ..Default::default()
    };
    let tree = Arc::new(Crowdbtree::open_async(&tree_cfg).await?);
    tree.apply_put(1, b"stable", b"root at capacity")?;
    AsyncCrowdbtree::from_handle(tree.clone())
        .flush_with_persistent()
        .await?;
    let paths = [(tmp.path().join("wal"), v.clone())];
    let cfg = WalConfig {
        wal_disks: vec![paths[0].0.clone()],
        wal_segment_size: 16384,
        wal_min_retention_secs: 0,
        ..Default::default()
    };
    let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::create(id, &paths, 16384)?));
    let wal = WalEngine::create(backend.clone(), cfg.clone(), id.group).await?;
    let mut full = None;
    for slot in 1..=100 {
        let r = WALRecord::from_promised(id.group, slot, slot, PxBallot::new(0, 2));
        let write = async {
            wal.append(&r).await?;
            wal.seal_all().await
        };
        // Both frontends allocate on this interval close to capacity.
        if slot % 4 == 0 {
            tree.apply_put(slot, b"changing", &vec![u8::try_from(slot)?; 17000])?;
            let api = AsyncCrowdbtree::from_handle(tree.clone());
            let (w, checkpoint) = tokio::join!(write, api.flush_with_persistent());
            if let Err(e) = checkpoint {
                assert_eq!(e, crowdb_tree_ffi::CtError::ResourceExhausted);
            }
            if let Err(e) = w {
                full = Some((slot, e));
                break;
            }
        } else if let Err(e) = write.await {
            full = Some((slot, e));
            break;
        }
    }
    let (slot, e) = full.expect("finite pool must stop allocating");
    assert_eq!(e.kind(), crowdb_common::local_disk::no_space().kind(), "{e}");
    assert!(slot > 4);
    let count = run_gc_with_watermark(&wal, u64::MAX).await?;
    assert!(count > 1, "WAL blocked its own GC after ENOSPC");
    let next = WALRecord::from_promised(id.group, slot + 1, slot + 1, PxBallot::new(0, 2));
    wal.append(&next).await?;
    wal.seal_all().await?;
    assert!(replay_group(&backend, &cfg.wal_disks, id.group)
        .await?
        .records
        .contains(&next));
    assert_eq!(tree.get(b"stable")?, Some((1, b"root at capacity".to_vec())));
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .map_err(|(e, _)| e)?
        .wait()
        .await?;
    drop((tree_cfg, wal, backend, paths, v));
    let m = cold_medium(&path, size).await?;
    let v = Arc::new(Mutex::new(LocalVolume::open(m)?));
    let cold = Crowdbtree::open_async(&Config {
        page_store: Some(Arc::new(PageStore::open_local_volume(v, id, false)?)),
        ..Default::default()
    })
    .await?;
    assert_eq!(cold.get(b"stable")?, Some((1, b"root at capacity".to_vec())));
    cold.begin_close().map_err(|(e, _)| e)?.wait().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_wal_after_flush_leaves_active_segment_unsealed() -> io::Result<()> {
    let temp = crowdb_test_harness::test_dirs::tempdir_in_test_data("wal-local-drop-unsealed");
    for iter in 0..20u64 {
        let path = temp.path().join(format!("disk-{iter}"));
        fs::File::create(&path)?.set_len(SIZE)?;
        let m = medium(&path)?;
        let v = LocalVolume::format(m.clone(), [u8::try_from(iter + 1).unwrap(); 16], 16384)?;
        let disk_dir = temp.path().join(format!("pipeline-{iter}"));
        let disks = vec![(disk_dir.clone(), Arc::new(Mutex::new(v)))];
        let id = InstanceId {
            store: 19,
            group: 17,
            replica: 3,
            creation: [u8::try_from(iter + 100).unwrap(); 16],
        };
        let cfg = WalConfig {
            wal_disks: vec![disk_dir],
            wal_segment_size: 8192,
            ..Default::default()
        };
        let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::create(id, &disks, 8192)?));
        let wal = WalEngine::create(backend.clone(), cfg.clone(), 17).await?;
        wal.append(&WALRecord::from_promised(17, 1, 1, PxBallot::new(0, 3)))
            .await?;
        wal.flush_all().await?;
        drop(wal);
        drop(backend);
        drop(m);
        drop(disks);
        let range = cold_medium(&path, SIZE).await?;
        let cold_disks = vec![(
            cfg.wal_disks[0].clone(),
            Arc::new(Mutex::new(LocalVolume::open(range)?)),
        )];
        let backend = Arc::new(IoBackend::LocalVolumes(LocalWalSet::open(id, &cold_disks, 8192)?));
        let replay = replay_group(&backend, &cfg.wal_disks, 17).await?;
        assert_eq!(replay.records.len(), 1);
        assert!(
            replay.pending_entries.iter().any(|e| e.unsealed),
            "iteration {iter}: dropping WAL after flush unexpectedly sealed active segment"
        );
    }
    Ok(())
}
