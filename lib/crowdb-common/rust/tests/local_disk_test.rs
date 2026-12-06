// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#![cfg(unix)]

use std::fs;
use std::io::ErrorKind;
use std::ops::Range;
use std::slice;

use crowdb_common::local_disk::open_local_disk;
use crowdb_test_harness::test_dirs::tempdir_in_test_data;

const PAGE: usize = 4096;
const UNIT: u64 = 4096;
const ALIGN: u32 = 4096;

#[test]
fn disjoint_intervals_share_one_claim_and_preserve_the_image_guards() {
    let temp = tempdir_in_test_data("local-disk");
    let path = temp.path().join("image");
    let initial = vec![0xea; PAGE * 8];
    fs::write(&path, &initial).unwrap();
    let ranges = [4 * UNIT..6 * UNIT, UNIT..3 * UNIT];
    let owned = open_local_disk(&path, &ranges, ALIGN, true).unwrap();
    assert_eq!(fs::read(&path).unwrap(), initial);
    assert_eq!(owned[0].capacity(), 2 * UNIT);
    assert_eq!(owned[0].alignment(), ALIGN);
    let left = owned[1].clone();
    owned[0].write_at(UNIT, &[0x73; PAGE]).unwrap();
    left.write_at(0, &[0x42; PAGE]).unwrap();
    left.sync().unwrap();
    for (offset, len) in [(1, PAGE), (0, 1), (2 * UNIT, PAGE), (u64::MAX - UNIT + 1, PAGE)] {
        assert_eq!(
            left.write_at(offset, &vec![0; len]).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
    drop(owned);
    for writable in [true, false] {
        assert_eq!(
            open_local_disk(&path, &ranges, ALIGN, writable)
                .err()
                .unwrap()
                .kind(),
            ErrorKind::WouldBlock
        );
    }
    drop(left);
    let inspection = open_local_disk(&path, &ranges, ALIGN, false).unwrap();
    let second = open_local_disk(&path, &ranges, ALIGN, false).unwrap();
    let mut page = [0; PAGE];
    inspection[1].read_at(0, &mut page).unwrap();
    assert_eq!(page, [0x42; PAGE]);
    second[0].read_at(UNIT, &mut page).unwrap();
    assert_eq!(page, [0x73; PAGE]);
    assert!(second[0].write_at(0, &page).is_err());
    let mut expected = initial;
    expected[PAGE..2 * PAGE].fill(0x42);
    expected[5 * PAGE..6 * PAGE].fill(0x73);
    assert_eq!(fs::read(path).unwrap(), expected);
}

#[test]
fn opening_checks_the_existing_medium_and_refuses_short_reads() {
    let temp = tempdir_in_test_data("local-disk-geometry");
    let path = temp.path().join("image");
    let whole = 0..4 * UNIT;
    let single = slice::from_ref(&whole);
    assert!(open_local_disk(&path, single, ALIGN, true).is_err());
    assert!(!path.exists());
    fs::write(&path, [0xfa; PAGE * 4]).unwrap();
    for invalid in [0..0, 1..UNIT, 0..5 * UNIT, 2 * UNIT..2 * UNIT + 1] {
        assert!(open_local_disk(&path, slice::from_ref(&invalid), ALIGN, true).is_err());
    }
    let overlap: [Range<u64>; 2] = [2 * UNIT..4 * UNIT, 0..3 * UNIT];
    assert!(open_local_disk(&path, &overlap, ALIGN, true).is_err());
    assert!(open_local_disk(&path, single, 3072, true).is_err());
    let reader = open_local_disk(&path, single, ALIGN, false).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(UNIT + 1)
        .unwrap();
    assert_eq!(
        reader[0].read_at(UNIT, &mut [0; PAGE]).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
}

#[test]
fn bitmap_reopen_preserves_contiguous_claims_and_delays_reuse_until_release() {
    use crowdb_common::local_disk::{BlockExtent, LocalBlockPool};
    let temp = tempdir_in_test_data("local-disk-bitmap");
    let path = temp.path().join("image");
    let range = UNIT..65 * UNIT;
    let ranges = slice::from_ref(&range);
    fs::write(&path, vec![0x55; PAGE * 66]).unwrap();
    let medium = open_local_disk(&path, ranges, ALIGN, true)
        .unwrap()
        .pop()
        .unwrap();
    let mut pool = LocalBlockPool::format(medium.clone(), [0x41; 16], UNIT).unwrap();
    assert_eq!(
        LocalBlockPool::open(medium.clone()).err().unwrap().kind(),
        ErrorKind::WouldBlock
    );
    let a = pool.allocate(3).unwrap();
    let b = pool.allocate(pool.block_count() - 3).unwrap();
    assert_eq!(a, BlockExtent { first: 0, blocks: 3 });
    assert_eq!(b.first, 3);
    let address = pool.byte_offset(a).unwrap();
    medium.write_at(address, &[0x42; PAGE]).unwrap();
    medium.sync().unwrap();
    assert_eq!(pool.allocate(1).unwrap_err().kind(), ErrorKind::StorageFull);
    drop((pool, medium));
    let medium = open_local_disk(&path, ranges, ALIGN, true)
        .unwrap()
        .pop()
        .unwrap();
    let mut pool = LocalBlockPool::open(medium.clone()).unwrap();
    let mut page = [0; PAGE];
    medium.read_at(pool.byte_offset(a).unwrap(), &mut page).unwrap();
    assert_eq!(page, [0x42; PAGE]);
    assert_eq!(pool.allocate(1).unwrap_err().kind(), ErrorKind::StorageFull);
    pool.release(a).unwrap();
    assert!(pool.release(a).is_err());
    assert!(pool.release(BlockExtent { first: 1, blocks: 3 }).is_err());
    drop(pool);
    let mut pool = LocalBlockPool::open(medium.clone()).unwrap();
    assert_eq!(pool.allocate(3).unwrap(), a);
    assert!(pool.byte_offset(b).is_ok());
    let bytes = fs::read(path).unwrap();
    assert_eq!(&bytes[..PAGE], &[0x55; PAGE]);
    assert_eq!(&bytes[65 * PAGE..], &[0x55; PAGE]);
}

#[test]
fn damaged_or_mixed_metadata_cannot_authorize_space_reuse() {
    use crowdb_common::local_disk::LocalBlockPool;
    let temp = tempdir_in_test_data("local-disk-bitmap-damage");
    let path = temp.path().join("image");
    fs::write(&path, vec![0; 32 * PAGE]).unwrap();
    let bounds = 0..32 * UNIT;
    let medium = open_local_disk(&path, slice::from_ref(&bounds), ALIGN, true)
        .unwrap()
        .pop()
        .unwrap();
    let mut pool = LocalBlockPool::format(medium.clone(), [1; 16], UNIT).unwrap();
    pool.allocate(2).unwrap();
    drop(pool);
    let original = fs::read(&path).unwrap();
    drop(LocalBlockPool::format(medium.clone(), [2; 16], UNIT).unwrap());
    let other = fs::read(&path).unwrap();
    for index in 0..8 {
        let offset = index * PAGE;
        for substitute in [&[0xee; PAGE][..], &other[offset..offset + PAGE]] {
            let mut damaged = original.clone();
            damaged[offset..offset + PAGE].copy_from_slice(substitute);
            fs::write(&path, &damaged).unwrap();
            assert_eq!(
                LocalBlockPool::open(medium.clone()).err().unwrap().kind(),
                ErrorKind::InvalidData,
                "wrong metadata slot {index} was accepted"
            );
            assert_eq!(fs::read(&path).unwrap(), damaged);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "requires a disposable Linux loop device and its backing image"]
fn linux_loop_and_its_file_image_open_the_same_bitmap_and_data() {
    use crowdb_common::local_disk::LocalBlockPool;
    use std::os::unix::fs::FileTypeExt;
    use std::path::{Path, PathBuf};

    let image = fs::canonicalize(std::env::var_os("CROWDB_TEST_POOL_IMAGE").unwrap()).unwrap();
    let device = fs::canonicalize(std::env::var_os("CROWDB_TEST_POOL_LOOP").unwrap()).unwrap();
    let name = device.file_name().unwrap().to_str().unwrap();
    let number = name.strip_prefix("loop").unwrap();
    assert!(!number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit()));
    assert_eq!(device.parent(), Some(Path::new("/dev")));
    assert!(device.metadata().unwrap().file_type().is_block_device());
    let backing = fs::read_to_string(
        PathBuf::from("/sys/class/block")
            .join(name)
            .join("loop/backing_file"),
    )
    .unwrap();
    assert_eq!(fs::canonicalize(backing.trim_end()).unwrap(), image);
    let bounds = 2 * 1024 * 1024..12 * 1024 * 1024;
    let ranges = slice::from_ref(&bounds);
    let start = usize::try_from(bounds.start).unwrap();
    let end = usize::try_from(bounds.end).unwrap();
    let before = fs::read(&image).unwrap();
    assert_eq!(before.len(), 16 * 1024 * 1024);
    assert!(before[start..end].iter().all(|byte| *byte == 0));
    let medium = open_local_disk(&device, ranges, ALIGN, true)
        .unwrap()
        .pop()
        .unwrap();
    let mut pool = LocalBlockPool::format(medium.clone(), [0x82; 16], 64 * 1024).unwrap();
    let wal = pool.allocate(2).unwrap();
    let address = pool.byte_offset(wal).unwrap();
    medium.write_at(address, &[0x18; PAGE]).unwrap();
    medium.sync().unwrap();
    drop((pool, medium));
    let medium = open_local_disk(&image, ranges, ALIGN, true)
        .unwrap()
        .pop()
        .unwrap();
    let mut pool = LocalBlockPool::open(medium.clone()).unwrap();
    let mut bytes = [0; PAGE];
    medium
        .read_at(pool.byte_offset(wal).unwrap(), &mut bytes)
        .unwrap();
    assert_eq!(bytes, [0x18; PAGE]);
    pool.release(wal).unwrap();
    let tree = pool.allocate(2).unwrap();
    assert_eq!(pool.byte_offset(tree).unwrap(), address);
    medium.write_at(address, &[0x29; PAGE]).unwrap();
    medium.sync().unwrap();
    drop((pool, medium));
    let medium = open_local_disk(&device, ranges, ALIGN, true)
        .unwrap()
        .pop()
        .unwrap();
    let pool = LocalBlockPool::open(medium.clone()).unwrap();
    medium
        .read_at(pool.byte_offset(tree).unwrap(), &mut bytes)
        .unwrap();
    assert_eq!(bytes, [0x29; PAGE]);
    let after = fs::read(image).unwrap();
    assert_eq!(before[..start], after[..start]);
    assert_eq!(before[end..], after[end..]);
}
