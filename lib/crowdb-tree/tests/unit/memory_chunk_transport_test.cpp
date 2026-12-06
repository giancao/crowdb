// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "page_store/chunk/chunk_transport.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

namespace crowdb::tree::detail
{
namespace
{
constexpr uint64_t kUnit = kChunkBitmapUnitBytes;

// A chunk with `units` written and acknowledged units.
ChunkId written_chunk(MemoryChunkTransport &transport, uint64_t units)
{
    ChunkId id;
    EXPECT_TRUE(transport.allocate_mirror_chunk(64 * kUnit, 7, &id, PagePurpose::kBtreePage).ok());
    const std::vector<uint8_t> data(units * kUnit, 0xAB);
    EXPECT_TRUE(transport.write_mirror(id, 0, 0, data.data(), data.size()).ok());
    EXPECT_TRUE(transport.advance_write(id, 0, units * kUnit).ok());
    return id;
}

Status retire(MemoryChunkTransport &transport, ChunkId id, const std::vector<ChunkByteRange> &ranges)
{
    return transport.delete_chunk_ranges(id, ranges, nullptr);
}

TEST(MemoryChunkTransport, AnOpenChunkGrowsAndItsWriterReadsWhatItRecordedAsWritten)
{
    MemoryChunkTransport transport;
    ChunkId              id;
    ASSERT_TRUE(transport.allocate_mirror_chunk(kUnit, 7, &id, PagePurpose::kBtreePage).ok());
    const std::vector<uint8_t> data(2 * kUnit, 0xCD);
    // The second unit does not fit until the chunk grows.
    EXPECT_FALSE(transport.write_mirror(id, 0, 0, data.data(), data.size()).ok());
    ASSERT_TRUE(transport.append_strips(id, 1).ok());
    ASSERT_TRUE(transport.write_mirror(id, 0, 0, data.data(), data.size()).ok());
    // Written, but neither recorded nor acknowledged: not readable yet.
    uint8_t byte = 0;
    EXPECT_EQ(transport.read_mirror(id, 0, kUnit, &byte, 1).code(), Code::kUnavailable);
    ASSERT_TRUE(transport.record_written(id, 2 * kUnit).ok());
    ASSERT_TRUE(transport.read_mirror(id, 0, kUnit, &byte, 1).ok());
    EXPECT_EQ(byte, 0xCD);
    EXPECT_EQ(transport.record_written(id, 3 * kUnit).code(), Code::kInvalidArgument);
    // One advance brings the cursor up; a sealed chunk neither grows nor is written.
    ASSERT_TRUE(transport.advance_write(id, 0, 2 * kUnit).ok());
    ASSERT_TRUE(transport.seal_chunk(id, 7, 2 * kUnit).ok());
    EXPECT_EQ(transport.append_strips(id, 1).code(), Code::kUnavailable);
    EXPECT_EQ(transport.record_written(id, 2 * kUnit).code(), Code::kUnavailable);
}

TEST(MemoryChunkTransport, OneInvalidRangeFailsTheWholeDeletionBeforeAnyUnitChanges)
{
    MemoryChunkTransport transport;
    const auto           id = written_chunk(transport, 4);
    const ChunkByteRange good{.offset = 0, .length = kUnit};
    EXPECT_EQ(retire(transport, id,
                     {
                         good, {.offset = kUnit, .length = 0}
    })
                  .code(),
              Code::kInvalidArgument);
    EXPECT_EQ(retire(transport, id,
                     {
                         good, {.offset = 100, .length = kUnit}
    })
                  .code(),
              Code::kInvalidArgument);
    // A range that reaches past the acknowledged cursor is not written yet.
    EXPECT_EQ(retire(transport, id,
                     {
                         good, {.offset = 4 * kUnit, .length = 1}
    })
                  .code(),
              Code::kUnavailable);
    EXPECT_EQ(retire(transport, id, {}).code(), Code::kInvalidArgument);
    EXPECT_EQ(
        retire(transport, id, std::vector<ChunkByteRange>(kMaxChunkRangesPerDelete + 1, {.offset = 0, .length = kUnit}))
            .code(),
        Code::kInvalidArgument);
    EXPECT_EQ(transport.live_units(id), 4U);
}

TEST(MemoryChunkTransport, RangeDeletionClearsWholeUnitsAndASealReclaimsAChunkEmptiedWhileOpen)
{
    MemoryChunkTransport transport;
    const auto           id = written_chunk(transport, 4);
    // Unit 0, and a 5000-byte range at unit 2 that owns units 2 and 3; the
    // repeat and the overlap change nothing further.
    ASSERT_TRUE(
        retire(transport, id,
               {
                   {.offset = 0,         .length = kUnit},
                   {.offset = 2 * kUnit, .length = 5000 },
                   {.offset = 0,         .length = 1    }
    })
            .ok());
    EXPECT_EQ(transport.live_units(id), 1U);
    ASSERT_TRUE(retire(transport, id,
                       {
                           {.offset = 3 * kUnit, .length = kUnit}
    })
                    .ok());
    EXPECT_EQ(transport.live_units(id), 1U);

    // An open chunk keeps its space however empty it is.
    ASSERT_TRUE(retire(transport, id,
                       {
                           {.offset = kUnit, .length = kUnit}
    })
                    .ok());
    EXPECT_EQ(transport.live_units(id), 0U);
    EXPECT_FALSE(transport.deleted(id));
    ChunkLayout layout;
    EXPECT_TRUE(transport.query_chunk(id, &layout).ok());

    ASSERT_TRUE(transport.seal_chunk(id, 7, 4 * kUnit).ok());
    EXPECT_TRUE(transport.deleted(id));
    EXPECT_EQ(transport.query_chunk(id, &layout).code(), Code::kUnavailable);
    uint8_t byte = 0;
    EXPECT_EQ(transport.read_mirror(id, 0, 0, &byte, 1).code(), Code::kUnavailable);
}

TEST(MemoryChunkTransport, ASealedChunkIsDeletedByTheRangeThatClearsItsLastUnit)
{
    MemoryChunkTransport transport;
    const auto           id = written_chunk(transport, 3);
    ASSERT_TRUE(transport.seal_chunk(id, 7, 3 * kUnit).ok());
    ASSERT_TRUE(retire(transport, id,
                       {
                           {.offset = 0, .length = 2 * kUnit}
    })
                    .ok());
    EXPECT_FALSE(transport.deleted(id));
    uint8_t byte = 0;
    EXPECT_TRUE(transport.read_mirror(id, 0, 2 * kUnit, &byte, 1).ok());
    EXPECT_EQ(byte, 0xAB);

    // The call tells whether it left the chunk without a strip.
    bool                              gone = true;
    const std::vector<ChunkByteRange> repeat{
        {.offset = 0, .length = kUnit}
    };
    ASSERT_TRUE(transport.delete_chunk_ranges(id, repeat, &gone).ok());
    EXPECT_FALSE(gone);
    const std::vector<ChunkByteRange> last{
        {.offset = 2 * kUnit, .length = 1}
    };
    ASSERT_TRUE(transport.delete_chunk_ranges(id, last, &gone).ok());
    EXPECT_TRUE(gone);
    EXPECT_TRUE(transport.deleted(id));
    // A deleted chunk and one that never existed hold nothing left to mark.
    EXPECT_TRUE(retire(transport, id,
                       {
                           {.offset = 0, .length = kUnit}
    })
                    .ok());
    EXPECT_TRUE(retire(transport, ChunkId(0x0200'0000'0000'0000ULL, 999),
                       {
                           {.offset = 0, .length = kUnit}
    })
                    .ok());
}
} // namespace
} // namespace crowdb::tree::detail
