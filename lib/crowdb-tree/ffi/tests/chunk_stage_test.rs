// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

use crowdb_tree_ffi::chunk::stage::{validate_stage_transition, StageId, StagePack, StageRecord, StageState};
use crowdb_tree_ffi::CtError;

fn reserved() -> StageRecord {
    StageRecord {
        tree_id: 42,
        id: StageId {
            owner_epoch: 7,
            operation_high: 8,
            operation_low: 9,
        },
        revision: 1,
        chunk_high: 2_u64 << 56,
        chunk_low: 123,
        capacity: 4096,
        offset: 0,
        purpose: 2,
        state: StageState::Reserved,
        manifest_generation: 0,
        packs: vec![],
    }
}
#[test]
fn versioned_stage_wire_preserves_identity_and_rejects_corruption() {
    let mut record = reserved();
    record.state = StageState::Writing;
    record.revision = 2;
    record.packs.push(StagePack {
        offset: 0,
        length: 4096,
        checksum: 0x12345678,
    });
    let bytes = record.encode().unwrap();
    assert_eq!(&bytes[..8], &[b'C', b'T', b'S', b'G', 2, 0, 0, 0]);
    assert_eq!(bytes.len(), 124);
    assert_eq!(StageRecord::decode(&bytes), Ok(record));
    for offset in [8, 40, 64, 72, 92, 96, 104, 120] {
        let mut corrupt = bytes.clone();
        corrupt[offset] ^= 1;
        assert_eq!(StageRecord::decode(&corrupt), Err(CtError::Corruption));
    }
    let mut version = bytes.clone();
    version[4] = 3;
    assert_eq!(StageRecord::decode(&version), Err(CtError::NotSupported));
    assert_eq!(
        StageRecord::decode(&bytes[..bytes.len() - 1]),
        Err(CtError::Corruption)
    );
}
#[test]
fn transitions_keep_provisional_identity_and_never_treat_unknown_write_as_reclaimed() {
    let first = reserved();
    assert!(validate_stage_transition(None, Some(&first)).is_ok());
    let mut next = first.clone();
    next.revision = 2;
    next.state = StageState::Writing;
    assert!(validate_stage_transition(Some(&first), Some(&next)).is_ok());
    assert_eq!(
        validate_stage_transition(Some(&next), None),
        Err(CtError::InvalidArgument)
    );
    let mut changed = next.clone();
    changed.chunk_low += 1;
    assert_eq!(
        validate_stage_transition(Some(&first), Some(&changed)),
        Err(CtError::InvalidArgument)
    );
    let mut complete = next.clone();
    complete.revision = 3;
    complete.state = StageState::Reloadable;
    assert_eq!(
        validate_stage_transition(Some(&next), Some(&complete)),
        Err(CtError::InvalidArgument)
    );
    complete.packs.push(StagePack {
        offset: 0,
        length: 4096,
        checksum: 0,
    });
    assert!(validate_stage_transition(Some(&next), Some(&complete)).is_ok());
    complete.packs.push(StagePack {
        offset: 1,
        length: 1,
        checksum: 0,
    });
    assert_eq!(complete.validate(), Err(CtError::InvalidArgument));
}

/// A stage member starts on a 4 KiB bitmap unit and owns whole units, so two
/// members never share one and the last one fits its units in the chunk. The
/// host applies the rule the engine applies when it reads the record back.
#[test]
fn members_start_on_bitmap_units_and_do_not_share_one() {
    let pack = |offset, length| StagePack {
        offset,
        length,
        checksum: 0,
    };
    let mut record = reserved();
    record.state = StageState::Writing;
    record.capacity = 3 * 4096;
    record.packs = vec![pack(0, 64), pack(4096, 5000)];
    assert!(record.validate().is_ok());

    // A start inside a unit.
    record.packs = vec![pack(0, 64), pack(4000, 64)];
    assert_eq!(record.validate(), Err(CtError::InvalidArgument));
    // A third member on a unit the second one still owns.
    record.packs = vec![pack(0, 64), pack(4096, 5000), pack(2 * 4096, 64)];
    assert_eq!(record.validate(), Err(CtError::InvalidArgument));
    // A capacity that does not hold the whole units of the last member.
    record.capacity = 4096 + 5000;
    record.packs = vec![pack(0, 64), pack(4096, 5000)];
    assert_eq!(record.validate(), Err(CtError::InvalidArgument));

    // A page member is its own frames; an index member is wrapped in a frame,
    // so one whose content nearly fills a unit takes two.
    record.capacity = 3 * 4096;
    record.packs = vec![pack(0, 4090), pack(4096, 64)];
    assert!(record.validate().is_ok());
    record.purpose = 3;
    record.chunk_high = 3_u64 << 56;
    assert_eq!(record.validate(), Err(CtError::InvalidArgument));
    record.packs = vec![pack(0, 4090), pack(2 * 4096, 64)];
    assert!(record.validate().is_ok());
}

/// Several stages write one chunk one after another; each owns its own range.
#[test]
fn a_stage_owns_a_range_of_its_chunk_and_its_members_stay_inside() {
    let pack = |offset, length| StagePack {
        offset,
        length,
        checksum: 0,
    };
    let mut record = reserved();
    record.state = StageState::Writing;
    record.offset = 2 * 4096;
    record.capacity = 3 * 4096;
    record.packs = vec![pack(2 * 4096, 4096), pack(3 * 4096, 5000)];
    assert!(record.validate().is_ok());
    let decoded = StageRecord::decode(&record.encode().unwrap()).unwrap();
    assert_eq!(decoded, record);
    assert_eq!(decoded.offset, 2 * 4096);

    // A member before the range, and one that reaches past its end.
    let mut before = record.clone();
    before.packs[0].offset = 4096;
    assert_eq!(before.validate(), Err(CtError::InvalidArgument));
    let mut past = record.clone();
    past.capacity = 2 * 4096;
    assert_eq!(past.validate(), Err(CtError::InvalidArgument));
    // The range itself starts on a bitmap unit.
    let mut unaligned = record.clone();
    unaligned.offset += 1;
    assert_eq!(unaligned.validate(), Err(CtError::InvalidArgument));

    // The range is fixed when the stage is created.
    let mut first = reserved();
    first.offset = 2 * 4096;
    let mut moved = first.clone();
    moved.revision += 1;
    moved.state = StageState::Writing;
    assert!(validate_stage_transition(Some(&first), Some(&moved)).is_ok());
    moved.offset = 3 * 4096;
    assert_eq!(
        validate_stage_transition(Some(&first), Some(&moved)),
        Err(CtError::InvalidArgument)
    );
}
