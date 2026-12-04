// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#![cfg(unix)]

use crowdb_common::local_disk::{
    open_local_disk, DiskEvent, InstanceId, LocalDiskRange,
    LocalStore::{Tree, Wal},
    LocalVolume,
};
use crowdb_test_harness::test_dirs::tempdir_in_test_data;
use std::{
    fs,
    io::{ErrorKind, Result},
    path::Path,
    sync::{Arc, Mutex},
};

const UNIT: u64 = 4096;
fn medium(path: &Path) -> LocalDiskRange {
    let range = UNIT..path.metadata().unwrap().len() - UNIT;
    open_local_disk(
        path,
        std::slice::from_ref(&range),
        u32::try_from(UNIT).unwrap(),
        true,
    )
    .unwrap()
    .pop()
    .unwrap()
}
fn image(path: &Path, units: u64) -> LocalDiskRange {
    fs::write(path, vec![0xfd; usize::try_from(units * UNIT).unwrap()]).unwrap();
    medium(path)
}
fn id(replica: u64) -> InstanceId {
    InstanceId {
        store: 1,
        group: 0,
        replica,
        creation: [u8::try_from(replica).unwrap(); 16],
    }
}

#[test]
fn archived_incarnations_and_other_groups_survive_explicit_cleanup_and_reuse() -> Result<()> {
    let t = tempdir_in_test_data("local-volume-archive");
    let file = t.path().join("image");
    let m = image(&file, 512);
    let mut v = LocalVolume::format(m.clone(), [101; 16], 4 * UNIT)?;
    let mut first = 0;
    for r in 7..=9 {
        let i = id(r);
        v.create_instance(Wal, i, &[u8::try_from(r).unwrap(); 16])?;
        let block = v.allocate(Wal, i, 18, 2, [u8::try_from(r).unwrap(); 16], 100 * r)?;
        block.write_at(0, &[u8::try_from(r).unwrap(); 4096])?;
        block.sync()?;
        if r == 7 {
            first = block.info().extent.first;
        }
        assert_eq!(v.archive(Wal, i).unwrap_err().kind(), ErrorKind::WouldBlock);
        drop(block);
        if r < 9 {
            v.archive(Wal, i)?;
        }
        drop(v);
        v = LocalVolume::open(m.clone())?;
    }
    assert_eq!(
        v.instances(Wal).collect::<Vec<_>>(),
        [(id(7), true), (id(8), true), (id(9), false)]
    );
    v.purge_archive(Wal, id(7))?;
    let tree = InstanceId { store: 24, ..id(9) };
    v.create_instance(Tree, tree, b"root authority")?;
    let block = v.allocate(Tree, tree, u64::MAX, 2, [0x43; 16], 500)?;
    assert_eq!(block.info().extent.first, first);
    let rev = block.info().revision;
    drop(block);
    v.release(Tree, tree, u64::MAX, rev)?;
    let block = v.allocate(Tree, tree, u64::MAX, 2, [0x44; 16], 501)?;
    assert_eq!(
        v.release(Tree, tree, u64::MAX, rev).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    block.write_at(0, &[0x52; 4096])?;
    block.sync()?;
    drop(v);
    assert_eq!(
        LocalVolume::open(m.clone()).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    drop(block);
    let v = LocalVolume::open(m)?;
    assert_eq!(v.bindings(Wal, id(8))?.next().unwrap().1.identity, [8; 16]);
    let mut read = [0; 4096];
    v.binding(Wal, id(9), 18)?.read_at(0, &mut read)?;
    assert_eq!(read, [9; 4096]);
    v.binding(Tree, tree, u64::MAX)?.read_at(0, &mut read)?;
    assert_eq!(read, [0x52; 4096]);
    let bytes = fs::read(file)?;
    assert_eq!(&bytes[..4096], &[0xfd; 4096]);
    assert_eq!(&bytes[bytes.len() - 4096..], &[0xfd; 4096]);
    Ok(())
}

#[test]
fn full_disk_keeps_enough_metadata_to_repeatedly_unbind_a_radix_path() -> Result<()> {
    let t = tempdir_in_test_data("local-volume-full");
    let file = t.path().join("image");
    let m = image(&file, 170);
    let mut v = LocalVolume::format(m.clone(), [101; 16], UNIT)?;
    v.create_instance(Wal, id(1), b"")?;
    v.create_instance(Tree, id(1), b"")?;
    let mut keys = Vec::new();
    // The first key must have a sibling at each of its 16 radix digits.
    // Remove it first, while ordinary allocations are already refused.
    let deep = std::iter::once(0).chain((0..16).map(|n| 1_u64 << (4 * n)));
    let remaining_keys = (1..1000_u64).map(|n| n.wrapping_mul(0x9e37_79b9_7f4a_7c15));
    for key in deep.chain(remaining_keys) {
        match v.allocate(Wal, id(1), key, 1, [4; 16], 1) {
            Ok(handle) => keys.push((key, handle.info().revision)),
            Err(e) if crowdb_common::local_disk::allocation_refused(&e) => break,
            Err(e) => return Err(e),
        }
    }
    assert!(keys.len() > 30 && keys.len() < 1000);
    for (n, (key, r)) in keys.iter().enumerate() {
        v.release(Wal, id(1), *key, *r)?;
        if n % 5 == 0 {
            drop(v);
            v = LocalVolume::open(m.clone())?;
        }
    }
    assert_eq!(v.bindings(Wal, id(1))?.count(), 0);
    let tree = v.allocate(Tree, id(1), 42, 8, [8; 16], 999)?;
    assert_eq!(tree.capacity(), 8 * UNIT);
    Ok(())
}

#[test]
fn each_durable_boundary_of_bind_and_remove_recovers_a_single_safe_owner() -> Result<()> {
    let t = tempdir_in_test_data("local-volume-powercut");
    let file = t.path().join("image");
    let m = image(&file, 130);
    let mut v = LocalVolume::format(m.clone(), [10; 16], 2 * UNIT)?;
    v.create_instance(Wal, id(4), b"wal")?;
    v.create_instance(Tree, id(4), b"tree")?;
    let images = Arc::new(Mutex::new(vec![fs::read(&file)?]));
    let snapshots = images.clone();
    let path = file.clone();
    m.set_io_hook_for_tests(Some(Arc::new(move |event| {
        if event == DiskEvent::AfterSync {
            snapshots.lock().unwrap().push(fs::read(&path)?);
        }
        Ok(())
    })));
    let wal = v.allocate(Wal, id(4), 10, 1, [42; 16], 11)?;
    let r = wal.info().revision;
    wal.write_at(0, &[0xaa; 4096])?;
    wal.sync()?;
    drop(wal);
    v.release(Wal, id(4), 10, r)?;
    let tree = v.allocate(Tree, id(4), 0, 1, [43; 16], 12)?;
    tree.write_at(0, &[0xbb; 4096])?;
    tree.sync()?;
    drop(tree);
    m.set_io_hook_for_tests(None);
    let snapshots = images.lock().unwrap();
    assert!(snapshots.len() > 15);
    for (phase, snapshot) in snapshots.iter().enumerate() {
        let crash = t.path().join(format!("crash-{phase}"));
        fs::write(&crash, snapshot)?;
        let m = medium(&crash);
        let mut reopened = LocalVolume::open(m.clone())?;
        let wal = reopened.binding(Wal, id(4), 10).ok();
        let tree = reopened.binding(Tree, id(4), 0).ok();
        assert!(wal.is_none() || tree.is_none(), "phase {phase} has both owners");
        let mut bytes = [0; 4096];
        for (live, mark) in [(wal.as_ref(), 0xaa), (tree.as_ref(), 0xbb)] {
            if let Some(b) = live {
                b.read_at(0, &mut bytes)?;
                assert!(
                    bytes == [0; 4096] || bytes == [mark; 4096],
                    "phase {phase} exposed stale bytes"
                );
            }
        }
        let probe = reopened.allocate(Tree, id(4), 11, 1, [44; 16], 13)?;
        assert!([wal, tree]
            .into_iter()
            .flatten()
            .all(|b| b.info().extent != probe.info().extent));
    }
    Ok(())
}

#[test]
fn seal_stream_crash_or_failed_barrier_keeps_one_complete_revision() -> Result<()> {
    let tmp = tempdir_in_test_data("local-seal-stream");
    let path = tmp.path().join("interval");
    let m = image(&path, 130);
    let mut v = LocalVolume::format(m.clone(), [21; 16], 8192)?;
    v.create_instance(Wal, id(1), b"group")?;
    let first = vec![0xa5; 6000];
    v.write_metadata_stream(Wal, id(1), 0, false, &first)?;
    let second = vec![0x8f; 9000];
    let joined = [first.clone(), second.clone()].concat();
    let cuts = Arc::new(Mutex::new(Vec::new()));
    let target = path.clone();
    let copies = cuts.clone();
    m.set_io_hook_for_tests(Some(Arc::new(move |event| {
        if event == DiskEvent::BeforeSync {
            copies.lock().unwrap().push(fs::read(&target)?);
        }
        Ok(())
    })));
    v.write_metadata_stream(Wal, id(1), first.len() as u64, false, &second)?;
    assert!(v.write_metadata_stream(Wal, id(1), 0, false, b"stale").is_err());
    v.write_metadata_stream(Wal, id(1), joined.len() as u64, true, b"compact")?;
    m.set_io_hook_for_tests(None);
    for (n, bytes) in cuts.lock().unwrap().iter().enumerate() {
        let clone = tmp.path().join("crash");
        fs::write(&clone, bytes)?;
        let v = LocalVolume::open(medium(&clone))?;
        let data = v.metadata_stream(Wal, id(1))?;
        assert!(
            data == first || data == joined || data == b"compact",
            "mixed stream after cut {n}"
        );
    }
    let durable = fs::read(&path)?;
    for sync in [false, true] {
        let file = tmp.path().join("fail");
        fs::write(&file, &durable)?;
        let drive = medium(&file);
        let mut fail = LocalVolume::open(drive.clone())?;
        drive.set_io_hook_for_tests(Some(Arc::new(move |e| {
            if (sync && e == DiskEvent::BeforeSync) || (!sync && matches!(e, DiskEvent::BeforeWrite(..))) {
                Err(std::io::Error::other("injected disk failure"))
            } else {
                Ok(())
            }
        })));
        assert!(fail
            .write_metadata_stream(Wal, id(1), 7, false, b"unconfirmed")
            .is_err());
        drop(fail);
        drop(drive);
        fs::write(&file, &durable)?; // lose the writes after the last acknowledged barrier
        let reopened = LocalVolume::open(medium(&file))?;
        assert_eq!(reopened.metadata_stream(Wal, id(1))?, b"compact");
    }
    Ok(())
}

#[test]
fn geometry_slot_repair_requires_the_expected_uuid_and_a_verified_graph() -> Result<()> {
    let t = tempdir_in_test_data("local-geometry-recovery");
    let file = t.path().join("disk");
    let m = image(&file, 130);
    let mut v = LocalVolume::format(m.clone(), [33; 16], 8192)?;
    v.create_instance(Wal, id(1), b"incarnation")?;
    drop(v);
    for off in [0, 4096] {
        m.write_at(off, &[0; 4096])?;
        m.sync()?;
        let damaged = fs::read(&file)?;
        assert!(LocalVolume::open_expected(m.clone(), [11; 16], 8192).is_err());
        assert_eq!(fs::read(&file)?, damaged);
        let reopened = LocalVolume::open_expected(m.clone(), [33; 16], 8192)?;
        assert_eq!(reopened.state(Wal, id(1))?.1, b"incarnation");
        drop(reopened);
        let mut fixed = [0; 4096];
        m.read_at(off, &mut fixed)?;
        assert!(fixed.iter().any(|&b| b != 0));
    }
    Ok(())
}
