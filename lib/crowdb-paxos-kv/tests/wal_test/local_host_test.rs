// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use super::local_volume_test::{medium, SIZE};
use crowdb_common::local_disk::{LocalStore::Wal, LocalVolume};
use crowdb_paxos_kv::{
    common::config::LocalIntervalConfig,
    wal::local_host::{format_empty_intervals, LocalHost},
};
use crowdb_test_harness::test_dirs::tempdir_in_test_data;
use crowdb_tree_ffi::{AsyncCrowdbtree, Config, Crowdbtree};
use std::{fs, sync::Arc};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_replacements_survive_purging_the_original_wal_that_created_the_tree(
) -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempdir_in_test_data("local-host-retirement");
    let mut disks = Vec::new();
    for i in 1..=2 {
        let path = tmp.path().join(format!("disk{i}"));
        fs::File::create(&path)?.set_len(SIZE)?;
        disks.push(LocalIntervalConfig {
            path,
            start: 4096,
            end: SIZE - 4096,
            alignment: 4096,
            block_bytes: 16384,
            uuid: [i; 16],
        });
    }
    format_empty_intervals(&disks)?;
    let open = || LocalHost::open(&disks, tmp.path());
    let host = open()?;
    let (wal, tree) = host.group(1, 2, 7, 16384, true)?;
    let tree = Arc::new(
        Crowdbtree::open_async(&Config {
            page_store: Some(tree),
            ..Default::default()
        })
        .await?,
    );
    tree.apply_put(1, b"key", b"healthy Tree from replica seven")?;
    AsyncCrowdbtree::from_handle(tree.clone())
        .flush_with_persistent()
        .await?;
    Arc::try_unwrap(tree)
        .unwrap()
        .begin_close()
        .map_err(|(e, _)| e)?
        .wait()
        .await?;
    drop(wal);
    drop(host.group(21, 2, 7, 16384, true)?);
    assert!(host.archive(1, 2, 7)?);
    drop(host);
    let old = LocalVolume::open(medium(&disks[0].path)?)?
        .instances(Wal)
        .find(|(id, a)| id.store == 1 && *a)
        .unwrap()
        .0;
    let host = open()?;
    assert!(host.group(1, 2, 7, 16384, true).is_err());
    drop(host.group(1, 2, 8, 16384, true)?);
    assert!(host.archive(1, 2, 8)?);
    host.purge_archived_wal(old)?;
    drop(host);
    let swapped = vec![disks[1].clone(), disks[0].clone()];
    assert!(LocalHost::open(&swapped, tmp.path()).is_err());
    assert!(LocalHost::open(&disks[..1], tmp.path()).is_err());
    let host = open()?;
    assert!(host.archived(1, 2, 8)?);
    let (_wal, tree) = host.group(1, 2, 9, 16384, true)?;
    let tree = Crowdbtree::open_async(&Config {
        page_store: Some(tree),
        ..Default::default()
    })
    .await?;
    assert_eq!(
        tree.get(b"key")?,
        Some((1, b"healthy Tree from replica seven".to_vec()))
    );
    tree.begin_close().map_err(|(e, _)| e)?.wait().await?;
    drop(host.group(21, 2, 7, 16384, false)?);
    assert_eq!(host.groups()?, [(1, 2), (21, 2)]);
    Ok(())
}

#[test]
fn a_partial_two_disk_create_is_refused_and_a_partial_archive_never_resurrects_the_owner(
) -> Result<(), Box<dyn std::error::Error>> {
    let tmp = tempdir_in_test_data("local-host-half-published");
    let mut specs = Vec::new();
    for i in 1..=2 {
        let path = tmp.path().join(format!("disk-{i}"));
        fs::File::create(&path)?.set_len(SIZE)?;
        specs.push(LocalIntervalConfig {
            path,
            start: 4096,
            end: SIZE - 4096,
            alignment: 4096,
            block_bytes: 16384,
            uuid: [i; 16],
        });
    }
    format_empty_intervals(&specs)?;
    let empty = fs::read(&specs[1].path)?;
    let open = || LocalHost::open(&specs, tmp.path());
    let host = open()?;
    drop(host.group(3, 9, 7, 16384, true)?);
    drop(host);
    let live = fs::read(&specs[1].path)?;
    fs::write(&specs[1].path, &empty)?;
    let host = open()?;
    assert_eq!(host.groups()?, [(3, 9)]);
    for create in [false, true] {
        assert!(host.group(3, 9, 7, 16384, create).is_err());
        assert!(host.group(3, 9, 8, 16384, create).is_err());
    }
    drop(host);
    fs::write(&specs[1].path, &live)?;
    let host = open()?;
    assert!(host.archive(3, 9, 7)?);
    drop(host);
    // Simulate loss of power between the archive commits on disks 0 and 1.
    fs::write(&specs[1].path, &live)?;
    let host = open()?;
    assert!(host.groups()?.is_empty());
    assert!(host.archived(3, 9, 7)?);
    assert!(host.group(3, 9, 7, 16384, false).is_err());
    assert!(host.group(3, 9, 8, 16384, true).is_err());
    assert!(host.archive(3, 9, 7)?);
    drop(host.group(3, 9, 8, 16384, true)?);
    drop(host);
    assert_eq!(open()?.groups()?, [(3, 9)]);
    Ok(())
}
