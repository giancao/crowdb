// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::local_volume_test::{medium, SIZE};
use crowdb_common::local_disk::{DiskEvent, InstanceId, LocalStore::Tree, LocalVolume};
use crowdb_protocol::frame::FRAME_HEADER_BYTES;
use crowdb_test_harness::test_dirs::tempdir_in_test_data;
use crowdb_tree_ffi::{AsyncCrowdbtree, Config, Crowdbtree, PageStore};
use std::{
    fs,
    sync::{Arc, Mutex},
};

fn id() -> InstanceId {
    InstanceId {
        store: 5,
        group: 8,
        replica: 3,
        creation: [3; 16],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_published_empty_tree_has_two_valid_commits_at_every_creation_barrier(
) -> Result<(), Box<dyn std::error::Error>> {
    let temp = tempdir_in_test_data("local-empty-before-publish");
    let path = temp.path().join("device");
    fs::File::create(&path)?.set_len(SIZE)?;
    let m = medium(&path)?;
    let volume = Arc::new(Mutex::new(LocalVolume::format(m.clone(), [17; 16], 16384)?));
    let cuts = Arc::new(Mutex::new(vec![fs::read(&path)?]));
    let capture = cuts.clone();
    m.set_io_hook_for_tests(Some(Arc::new(move |event| {
        if event == DiskEvent::AfterSync {
            capture.lock().unwrap().push(fs::read(&path)?);
        }
        Ok(())
    })));
    drop(PageStore::open_local_volume(volume, id(), true)?);
    m.set_io_hook_for_tests(None);
    let cuts = std::mem::take(&mut *cuts.lock().unwrap());
    let mut stages = [0, 0];
    for (i, cut) in cuts.iter().enumerate() {
        let path = temp.path().join(format!("cut{i}"));
        fs::write(&path, cut)?;
        let v = Arc::new(Mutex::new(LocalVolume::open(medium(&path)?)?));
        if v.lock().unwrap().instances(Tree).count() == 0 {
            stages[0] += 1;
            assert!(PageStore::open_local_volume(v, id(), false).is_err());
            continue;
        }
        stages[1] += 1;
        let cfg = Config {
            page_store: Some(Arc::new(PageStore::open_local_volume(v, id(), false)?)),
            ..Default::default()
        };
        let tree = Crowdbtree::open_async(&cfg).await?;
        assert_eq!(tree.durable_coverage(), 0);
        tree.begin_close().map_err(|(e, _)| e)?.wait().await?;
    }
    assert!(stages.iter().all(|n| *n > 0));
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreadable_old_tree_catalog_protects_blocks_and_lost_slots_cannot_reinitialize(
) -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempdir_in_test_data("local-tree-bad-history");
    let path = tmp.path().join("disk");
    fs::File::create(&path)?.set_len(SIZE)?;
    let volume = Arc::new(Mutex::new(LocalVolume::format(medium(&path)?, [41; 16], 16384)?));
    let open = |create| -> std::io::Result<Config> {
        Ok(Config {
            page_store: Some(Arc::new(PageStore::open_local_volume(
                volume.clone(),
                id(),
                create,
            )?)),
            ..Default::default()
        })
    };
    let tree = Arc::new(Crowdbtree::open_async(&open(true)?).await?);
    for slot in 1..=3 {
        tree.apply_put(slot, b"key", &[u8::try_from(slot)?; 97])?;
        AsyncCrowdbtree::from_handle(tree.clone())
            .flush_with_persistent()
            .await?;
    }
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .map_err(|(e, _)| e)?
        .wait()
        .await?;
    let header = volume.lock().unwrap().binding(Tree, id(), 0)?;
    let mut commits = Vec::new();
    for off in [0, 4096] {
        let mut record = [0; 4096];
        header.read_at(off, &mut record)?;
        let word = |j| {
            u64::from_le_bytes(
                record[FRAME_HEADER_BYTES + j..FRAME_HEADER_BYTES + j + 8]
                    .try_into()
                    .unwrap(),
            )
        };
        commits.push((word(8usize), word(16usize)));
    }
    commits.sort_unstable();
    assert!(commits[0].0 > 1 && commits[1].0 > commits[0].0);
    let old_catalog = commits[0].1;
    assert_ne!(old_catalog, commits[1].1);
    let damaged = volume.lock().unwrap().binding(Tree, id(), old_catalog / 16384)?;
    damaged.write_at(old_catalog % 16384, &[0; 4096])?;
    damaged.sync()?;
    let blocks = || -> std::io::Result<Vec<_>> { Ok(volume.lock().unwrap().bindings(Tree, id())?.collect()) };
    let before = blocks()?;
    let tree = Arc::new(Crowdbtree::open_async(&open(false)?).await?);
    assert_eq!(tree.get(b"key")?, Some((3, vec![3; 97])));
    tree.apply_put(4, b"key", b"try checkpoint")?;
    assert!(AsyncCrowdbtree::from_handle(tree.clone())
        .flush_with_persistent()
        .await
        .is_err());
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .map_err(|(e, _)| e)?
        .wait()
        .await?;
    assert_eq!(before, blocks()?);
    header.write_at(0, &[0; 8192])?;
    header.sync()?;
    assert!(open(false).is_err());
    assert!(open(true).is_err());
    assert_eq!(before, blocks()?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tree_gc_returns_an_unpublished_block_to_wal_only_after_its_reader_drains(
) -> Result<(), Box<dyn std::error::Error>> {
    use crowdb_paxos_kv::{
        paxos::roles::PxBallot,
        wal::{local_volume::LocalWalSet, IoBackend, WALRecord, WalConfig, WalEngine},
    };
    let tmp = tempdir_in_test_data("local-tree-gc-to-wal");
    let path = tmp.path().join("disk");
    fs::File::create(&path)?.set_len(SIZE)?;
    let volume = Arc::new(Mutex::new(LocalVolume::format(medium(&path)?, [81; 16], 16384)?));
    let store = PageStore::open_local_volume(volume.clone(), id(), true)?;
    let paths = vec![(tmp.path().join("wal"), volume.clone())];
    let cfg = WalConfig {
        wal_disks: vec![paths[0].0.clone()],
        wal_segment_size: 16384,
        ..Default::default()
    };
    let wal = WalEngine::create(
        Arc::new(IoBackend::LocalVolumes(LocalWalSet::create(id(), &paths, 16384)?)),
        cfg,
        id().group,
    )
    .await?;
    // Several physical blocks survive a crash before a Tree root references them.
    // Hold every read handle across the first GC pass.
    let mut readers = (30..38)
        .map(|key| {
            volume
                .lock()
                .unwrap()
                .allocate(Tree, id(), key, 1, id().creation, 123)
        })
        .collect::<std::io::Result<Vec<_>>>()?;
    let mut retired = std::collections::BTreeSet::new();
    for reader in &readers {
        reader.write_at(0, &[0x55; 4096])?;
        reader.sync()?;
        retired.insert(reader.info().extent.first);
    }
    let config = Config {
        page_store: Some(Arc::new(store)),
        ..Default::default()
    };
    let tree = Arc::new(Crowdbtree::open_async(&config).await?);
    checkpoint(&tree, 1).await?;
    let mut mark = [0; 4096];
    for (key, reader) in (30..38).zip(&readers) {
        reader.read_at(0, &mut mark)?;
        assert_eq!(mark, [0x55; 4096]);
        assert_eq!(
            volume
                .lock()
                .unwrap()
                .binding(Tree, id(), key)?
                .info()
                .extent
                .first,
            reader.info().extent.first
        );
    }
    readers.truncate(1);
    collect_unpinned(&tree, &volume, 31..38).await?;
    readers[0].read_at(0, &mut mark)?;
    assert_eq!(mark, [0x55; 4096]);
    assert!(volume.lock().unwrap().binding(Tree, id(), 30).is_ok());
    drop(readers);
    collect_unpinned(&tree, &volume, 30..31).await?;
    let reused = || -> std::io::Result<bool> {
        Ok(volume
            .lock()
            .unwrap()
            .bindings(crowdb_common::local_disk::LocalStore::Wal, id())?
            .any(|(_, b)| retired.contains(&b.extent.first)))
    };
    for slot in 1..=32 {
        wal.append(&WALRecord::from_promised(
            id().group,
            1,
            slot,
            PxBallot::new(0, 3),
        ))
        .await?;
        wal.seal_all().await?;
        if reused()? {
            break;
        }
    }
    assert!(reused()?);
    assert!(tree.get(b"key")?.is_some());
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .map_err(|(e, _)| e)?
        .wait()
        .await?;
    Ok(())
}

async fn collect_unpinned(
    tree: &Arc<Crowdbtree>,
    volume: &Mutex<LocalVolume>,
    keys: std::ops::Range<u64>,
) -> Result<(), Box<dyn std::error::Error>> {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let handle = AsyncCrowdbtree::from_handle(tree.clone());
        while keys
            .clone()
            .any(|key| volume.lock().unwrap().binding(Tree, id(), key).is_ok())
        {
            match handle.compact_sparse_blocks().await.and_then(|r| r.status) {
                Ok(()) | Err(crowdb_tree_ffi::CtError::Unavailable) => tokio::task::yield_now().await,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    })
    .await??;
    Ok(())
}

async fn checkpoint(tree: &Arc<Crowdbtree>, slot: u64) -> Result<(), Box<dyn std::error::Error>> {
    tree.apply_put(slot, b"key", &[u8::try_from(slot)?])?;
    AsyncCrowdbtree::from_handle(tree.clone())
        .flush_with_persistent()
        .await?;
    Ok(())
}
