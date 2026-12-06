// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "page_store/chunk/chunk_root_catalog.h"
#include "page_store/chunk/chunk_stage.h"

#include <gtest/gtest.h>

namespace crowdb::tree::detail
{
namespace
{
ChunkStageRecord reserved()
{
    return {
        .tree_id             = 42,
        .id                  = {.owner_epoch = 7, .operation_high = 8, .operation_low = 9},
        .revision            = 1,
        .chunk_high          = uint64_t{2}
                           << 56,
        .chunk_low           = 123,
        .capacity            = 4096,
        .manifest_generation = 0,
        .purpose             = 2,
        .state               = ChunkStageState::Reserved,
        .packs               = {}
    };
}

TEST(ChunkStage, CodecChecksEveryBoundBeforeAllocatingPackRecords)
{
    auto record     = reserved();
    record.revision = 2;
    record.state    = ChunkStageState::Writing;
    record.packs.push_back({.offset = 0, .length = 4096, .checksum = 0x12345678});
    std::vector<uint8_t> encoded;
    ASSERT_TRUE(encode_stage_record(record, &encoded).ok());
    ASSERT_EQ(encoded.size(), 124U);
    EXPECT_EQ(std::string(encoded.begin(), encoded.begin() + 4), "CTSG");
    ChunkStageRecord decoded;
    ASSERT_TRUE(decode_stage_record(encoded, &decoded).ok());
    EXPECT_EQ(decoded, record);
    for (size_t offset : {8, 40, 64, 72, 92, 96, 104, 120}) {
        auto corrupt = encoded;
        corrupt[offset] ^= 1;
        EXPECT_EQ(decode_stage_record(corrupt, &decoded).code(), Code::kCorruption);
    }
    encoded[4] = 3;
    EXPECT_EQ(decode_stage_record(encoded, &decoded).code(), Code::kNotSupported);
}

TEST(ChunkStage, ProvisionalIdentityAndReferencesNeverChangeDuringTransition)
{
    const auto first   = reserved();
    auto       writing = first;
    writing.revision   = 2;
    writing.state      = ChunkStageState::Writing;
    EXPECT_TRUE(validate_stage_transition({}, first).ok());
    EXPECT_TRUE(validate_stage_transition(first, writing).ok());
    EXPECT_FALSE(validate_stage_transition(writing, {}).ok());
    auto changed = writing;
    ++changed.chunk_low;
    EXPECT_FALSE(validate_stage_transition(first, changed).ok());
    auto ready     = writing;
    ready.revision = 3;
    ready.state    = ChunkStageState::Reloadable;
    EXPECT_FALSE(validate_stage_transition(writing, ready).ok());
    ready.packs.push_back({.offset = 0, .length = 4096, .checksum = 0});
    EXPECT_TRUE(validate_stage_transition(writing, ready).ok());
    ready.packs.push_back({.offset = 1, .length = 1, .checksum = 0});
    EXPECT_FALSE(validate_stage_record(ready).ok());
}

TEST(ChunkStage, MembersStartOnBitmapUnitsAndDoNotShareOne)
{
    auto record     = reserved();
    record.revision = 3;
    record.state    = ChunkStageState::Reloadable;
    record.capacity = 3 * 4096;
    // A member of one byte owns the whole first unit; the next starts on the second.
    record.packs.push_back({.offset = 0, .length = 1, .checksum = 0});
    record.packs.push_back({.offset = 4096, .length = 4097, .checksum = 0});
    EXPECT_TRUE(validate_stage_record(record).ok());

    auto unaligned            = record;
    unaligned.packs[1].offset = 4000;
    EXPECT_FALSE(validate_stage_record(unaligned).ok());

    // The second member needs two units, so a third cannot start on the third unit.
    auto shared = record;
    shared.packs.push_back({.offset = 8192, .length = 1, .checksum = 0});
    EXPECT_FALSE(validate_stage_record(shared).ok());

    // The last member's units must fit in the chunk, not only its bytes.
    auto beyond     = record;
    beyond.capacity = 4096 + 4097;
    EXPECT_FALSE(validate_stage_record(beyond).ok());
}

// Several stages write one chunk one after another; each owns its own range.
TEST(ChunkStage, AStageOwnsARangeOfItsChunkAndItsMembersStayInside)
{
    auto record     = reserved();
    record.revision = 3;
    record.state    = ChunkStageState::Reloadable;
    record.offset   = 2 * 4096;
    record.capacity = 3 * 4096;
    record.packs.push_back({.offset = 2 * 4096, .length = 4096, .checksum = 1});
    record.packs.push_back({.offset = 3 * 4096, .length = 5000, .checksum = 2});
    ASSERT_TRUE(validate_stage_record(record).ok());
    std::vector<uint8_t> encoded;
    ASSERT_TRUE(encode_stage_record(record, &encoded).ok());
    ChunkStageRecord decoded;
    ASSERT_TRUE(decode_stage_record(encoded, &decoded).ok());
    EXPECT_EQ(decoded, record);
    EXPECT_EQ(decoded.offset, 2U * 4096U);

    // A member before the range, and one that reaches past its end.
    auto before            = record;
    before.packs[0].offset = 4096;
    EXPECT_FALSE(validate_stage_record(before).ok());
    auto past     = record;
    past.capacity = 2 * 4096;
    EXPECT_FALSE(validate_stage_record(past).ok());
    // The range itself starts on a bitmap unit.
    auto unaligned   = record;
    unaligned.offset = (2 * 4096) + 1;
    EXPECT_FALSE(validate_stage_record(unaligned).ok());

    // The range is fixed when the stage is created.
    auto reserved_at   = reserved();
    reserved_at.offset = 2 * 4096;
    auto moved         = reserved_at;
    moved.revision     = 2;
    moved.state        = ChunkStageState::Writing;
    EXPECT_TRUE(validate_stage_transition(reserved_at, moved).ok());
    moved.offset = 3 * 4096;
    EXPECT_FALSE(validate_stage_transition(reserved_at, moved).ok());
}

TEST(ChunkStage, OldCatalogKeepsIndependentStagingUnavailable)
{
    RootCatalog catalog;
    EXPECT_FALSE(catalog.stage_schema_supported());
    const auto                      first = reserved();
    std::optional<ChunkStageRecord> loaded;
    EXPECT_EQ(catalog.load_stage(42, first.id, &loaded).code(), Code::kNotSupported);
    EXPECT_EQ(catalog.compare_stage(42, 7, {}, first).code(), Code::kNotSupported);
}
} // namespace
} // namespace crowdb::tree::detail
