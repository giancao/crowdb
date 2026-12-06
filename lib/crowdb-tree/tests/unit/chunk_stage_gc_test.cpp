// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_page_chunk_store_stage.h"
#include "page_store/chunk/chunk_stage_gc.h"

namespace crowdb::tree::detail
{
namespace
{
ChunkStageRecord retired_stage()
{
    return {
        .tree_id             = 17,
        .id                  = {.owner_epoch = 1, .operation_high = 10, .operation_low = 20},
        .revision            = 2,
        .chunk_high          = uint64_t{2}
                           << 56,
        .chunk_low           = 1,
        .capacity            = 4096,
        .manifest_generation = 0,
        .purpose             = 2,
        .state               = ChunkStageState::Retired,
        .packs               = {}
    };
}
} // namespace

TEST(ChunkStageGc, AnUnknownRangeDeletionKeepsTheDeletingStageUntilARetryConfirmsIt)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    catalog->record = retired_stage();
    TestFixedTransport transport(catalog);
    transport.unknown_delete = true;
    const auto id            = retired_stage().id;
    auto       result        = reclaim_retired_stage(*catalog, transport, 17, 1, id);
    EXPECT_FALSE(result.status.ok());
    EXPECT_FALSE(result.stage_removed);
    EXPECT_FALSE(result.deletion_acknowledged);
    EXPECT_TRUE(transport.physically_deleted);
    if (!catalog->record.has_value()) {
        FAIL() << "unknown range deletion dropped stage";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Deleting);
    transport.unknown_delete = false;
    result                   = reclaim_retired_stage(*catalog, transport, 17, 1, id);
    EXPECT_TRUE(result.status.ok());
    EXPECT_TRUE(result.deletion_acknowledged);
    EXPECT_TRUE(result.stage_removed);
    EXPECT_FALSE(catalog->record.has_value());
    EXPECT_EQ(transport.range_deletions, 2U);
    EXPECT_EQ(transport.deletions, 0U);
}

// A stage that stopped before it recorded a pack still owns the range it
// reserved; whatever it got to write there is marked deleted.
TEST(ChunkStageGc, AStageWithoutPacksMarksTheRangeItReserved)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    auto record     = retired_stage();
    record.offset   = 2 * 4096;
    record.capacity = 3 * 4096;
    catalog->record = record;
    TestFixedTransport transport(catalog);
    const auto         result = reclaim_retired_stage(*catalog, transport, 17, 1, record.id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_EQ(transport.range_deletions, 1U);
    const std::vector<ChunkByteRange> ranges{
        {.offset = 2 * 4096, .length = 3 * 4096}
    };
    EXPECT_EQ(transport.last_ranges, ranges);
    EXPECT_EQ(transport.drains, 0U);
    EXPECT_EQ(transport.deletions, 0U);
}

// A retired stage whose packs lie at units 0, 1 and 3..4 of its range.
ChunkStageRecord retired_stage_with_packs()
{
    auto record     = retired_stage();
    record.capacity = 5 * 4096;
    record.packs    = {
        {.offset = 0,        .length = 4096, .checksum = 1},
        {.offset = 4096,     .length = 100,  .checksum = 2},
        {.offset = 3 * 4096, .length = 8192, .checksum = 3}
    };
    return record;
}

TEST(ChunkStageGc, AStageIsReclaimedByMarkingItsRangeDeleted)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    catalog->record = retired_stage_with_packs();
    TestFixedTransport transport(catalog);
    const auto         result = reclaim_retired_stage(*catalog, transport, 17, 1, retired_stage().id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.deletion_acknowledged);
    EXPECT_TRUE(result.stage_removed);
    EXPECT_FALSE(catalog->record.has_value());
    // One request, one range: everything the stage owns, the gap between
    // its packs included.
    EXPECT_EQ(transport.range_deletions, 1U);
    const std::vector<ChunkByteRange> ranges{
        {.offset = 0, .length = 5 * 4096}
    };
    EXPECT_EQ(transport.last_ranges, ranges);
    EXPECT_EQ(transport.drains, 0U);
    EXPECT_EQ(transport.deletions, 0U);
}

TEST(ChunkStageGc, AChunkThatKeepsOtherStagesIsNotDeleted)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    catalog->record = retired_stage_with_packs();
    TestFixedTransport transport(catalog);
    transport.ranges_leave_chunk = true;
    const auto result            = reclaim_retired_stage(*catalog, transport, 17, 1, retired_stage().id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_FALSE(result.deletion_acknowledged);
    EXPECT_TRUE(result.stage_removed);
    EXPECT_EQ(transport.range_deletions, 1U);
    EXPECT_EQ(transport.drains, 0U);
    EXPECT_EQ(transport.deletions, 0U);
}

namespace
{
constexpr uint64_t kUnit = kChunkBitmapUnitBytes;

// ChunkDB's rule for a range: only what lies below the chunk's cursor is
// marked.
class TestCursorTransport final : public ChunkTransport
{
  public:
    MemoryChunkTransport        memory;
    size_t                      range_deletions = 0;
    std::vector<ChunkByteRange> last_ranges;

    bool fixed_staging_supported() const noexcept override
    {
        return true;
    }

    Status inspect_fixed_allocation(ChunkId /*unused*/, uint64_t /*unused*/,
                                    ChunkAllocationIdentity * /*unused*/) const override
    {
        return Status::not_found();
    }

    Status delete_chunk_ranges(ChunkId id, std::span<const ChunkByteRange> ranges, bool *chunk_deleted) override
    {
        ++range_deletions;
        last_ranges.assign(ranges.begin(), ranges.end());
        return memory.delete_chunk_ranges(id, ranges, chunk_deleted);
    }

    Status query_chunk(ChunkId id, ChunkLayout *out) const override
    {
        return memory.query_chunk(id, out);
    }

    // A chunk with four written units and its cursor at `confirmed` units.
    ChunkId chunk(uint64_t confirmed)
    {
        ChunkId id;
        EXPECT_TRUE(memory.allocate_mirror_chunk(64 * kUnit, 1, &id, PagePurpose::kBtreePage).ok());
        const std::vector<uint8_t> data(4 * kUnit, 0xAB);
        EXPECT_TRUE(memory.write_mirror(id, 0, 0, data.data(), data.size()).ok());
        EXPECT_TRUE(memory.advance_write(id, 0, confirmed * kUnit).ok());
        return id;
    }
};

// A retired stage that owns units 2 and 3 of `chunk`.
ChunkStageRecord retired_tail(ChunkId chunk)
{
    auto record       = retired_stage();
    record.chunk_high = chunk.high;
    record.chunk_low  = chunk.low;
    record.offset     = 2 * kUnit;
    record.capacity   = 2 * kUnit;
    return record;
}
} // namespace

TEST(ChunkStageGc, ARangeAboveTheCursorOfAnOpenChunkWaitsForTheCursor)
{
    TestCursorTransport transport;
    const auto          chunk   = transport.chunk(2);
    auto                catalog = std::make_shared<TestStageCatalog>();
    catalog->record             = retired_tail(chunk);
    const auto id               = catalog->record->id;
    auto       result           = reclaim_retired_stage(*catalog, transport, 17, 1, id);
    // Not a failure: the round goes on, and the stage is met again.
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_FALSE(result.stage_removed);
    ASSERT_TRUE(catalog->record);
    EXPECT_EQ(catalog->record->state, ChunkStageState::Deleting);
    EXPECT_EQ(transport.memory.live_units(chunk), 2U);
    // The writer confirms what it wrote; the next round marks the range.
    ASSERT_TRUE(transport.memory.advance_write(chunk, 2 * kUnit, 4 * kUnit).ok());
    result = reclaim_retired_stage(*catalog, transport, 17, 1, id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_FALSE(result.deletion_acknowledged);
    EXPECT_EQ(transport.memory.live_units(chunk), 2U);
    EXPECT_FALSE(transport.memory.deleted(chunk));
}

TEST(ChunkStageGc, ARangeAboveTheSealOfItsChunkIsDropped)
{
    TestCursorTransport transport;
    const auto          chunk = transport.chunk(2);
    ASSERT_TRUE(transport.memory.seal_chunk(chunk, 1, 2 * kUnit).ok());
    auto catalog      = std::make_shared<TestStageCatalog>();
    catalog->record   = retired_tail(chunk);
    const auto result = reclaim_retired_stage(*catalog, transport, 17, 1, catalog->record->id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    // The sealed chunk holds nothing of the stage: one refused request, no second one.
    EXPECT_EQ(transport.range_deletions, 1U);
    EXPECT_EQ(transport.memory.live_units(chunk), 2U);
}

TEST(ChunkStageGc, ARangeTheSealCutsIsMarkedUpToTheSeal)
{
    TestCursorTransport transport;
    const auto          chunk = transport.chunk(3);
    ASSERT_TRUE(transport.memory.seal_chunk(chunk, 1, 3 * kUnit).ok());
    auto catalog      = std::make_shared<TestStageCatalog>();
    catalog->record   = retired_tail(chunk);
    const auto result = reclaim_retired_stage(*catalog, transport, 17, 1, catalog->record->id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_EQ(transport.range_deletions, 2U);
    const std::vector<ChunkByteRange> ranges{
        {.offset = 2 * kUnit, .length = kUnit}
    };
    EXPECT_EQ(transport.last_ranges, ranges);
    EXPECT_EQ(transport.memory.live_units(chunk), 2U);
}

TEST(ChunkStageGc, AFailedRangeDeletionKeepsTheDeletingStageForTheNextPass)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    catalog->record = retired_stage_with_packs();
    TestFixedTransport transport(catalog);
    transport.fail_range_delete = true;
    const auto id               = retired_stage().id;
    auto       result           = reclaim_retired_stage(*catalog, transport, 17, 1, id);
    EXPECT_EQ(result.status.code(), Code::kUnavailable);
    EXPECT_FALSE(result.deletion_acknowledged);
    EXPECT_FALSE(result.stage_removed);
    // The failure is not answered by deleting the chunk.
    EXPECT_EQ(transport.drains, 0U);
    EXPECT_EQ(transport.deletions, 0U);
    ASSERT_TRUE(catalog->record);
    EXPECT_EQ(catalog->record->state, ChunkStageState::Deleting);
    transport.fail_range_delete = false;
    result                      = reclaim_retired_stage(*catalog, transport, 17, 1, id);
    EXPECT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_EQ(transport.range_deletions, 2U);
    EXPECT_EQ(transport.deletions, 0U);
}

TEST(ChunkStageGc, LiveStageAndFutureEpochCannotAuthorizeDelete)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    auto record     = retired_stage();
    record.state    = ChunkStageState::Reserved;
    record.revision = 1;
    catalog->record = record;
    TestFixedTransport transport(catalog);
    EXPECT_FALSE(reclaim_retired_stage(*catalog, transport, 17, 1, record.id).status.ok());
    catalog->record = retired_stage();
    EXPECT_FALSE(reclaim_retired_stage(*catalog, transport, 17, 0, record.id).status.ok());
    EXPECT_EQ(transport.deletions, 0U);
    EXPECT_TRUE(catalog->record.has_value());
}

TEST(ChunkStageGc, ChangedPhysicalEpochCannotDeleteUsingTheOldStage)
{
    auto catalog    = std::make_shared<TestStageCatalog>();
    catalog->record = retired_stage();
    TestFixedTransport transport(catalog);
    transport.physical_epoch = 2;
    const auto result        = reclaim_retired_stage(*catalog, transport, 17, 2, retired_stage().id);
    EXPECT_EQ(result.status.code(), Code::kUnavailable);
    EXPECT_FALSE(result.deletion_acknowledged);
    EXPECT_FALSE(result.stage_removed);
    EXPECT_EQ(transport.drains, 0U);
    EXPECT_EQ(transport.deletions, 0U);
    ASSERT_TRUE(catalog->record);
    EXPECT_EQ(catalog->record->state, ChunkStageState::Deleting);
}
} // namespace crowdb::tree::detail
