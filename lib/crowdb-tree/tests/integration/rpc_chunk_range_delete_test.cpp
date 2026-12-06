// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "common/test_chunk_route_service.h"
#include "page_store/chunk/rpc_chunk_transport.h"

#include <gtest/gtest.h>

#include <cstdint>

namespace crowdb::tree::detail
{
namespace
{
constexpr uint64_t kUnit = kChunkBitmapUnitBytes;

struct TestRangeDeleteStack
{
    TestChunkRouteFixture              fixture;
    std::shared_ptr<RpcChunkTransport> transport;
    ChunkId                            id{0x0200'0000'0000'0042ULL, 100};
    // What the last range deletion said about the chunk.
    bool deleted = false;

    TestRangeDeleteStack()
    {
        const ct_chunk_rpc_disk_route  disk{.disk_id_high = 9, .disk_id_low = 10, .route = fixture.routes[0]};
        ct_chunk_rpc_transport_options options{};
        options.disk_routes      = &disk;
        options.disk_route_count = 1;
        options.chunkdb_resolver = fixture.resolver();
        transport                = std::make_shared<RpcChunkTransport>(options);
    }

    TestChunkRouteService &service()
    {
        return fixture.services[0];
    }

    // A chunk this transport allocated and wrote `bytes` of.
    Status write(uint64_t bytes)
    {
        auto status = await_chunk_rpc<&RpcChunkTransport::submit_allocate_fixed_chunk>(
            *transport, id, 4U * 1024U * 1024U, 17, PagePurpose::kBtreePage);
        return status.ok() ? transport->record_written(id, bytes) : status;
    }

    Status retire(std::span<const ChunkByteRange> ranges)
    {
        return await_chunk_rpc<&RpcChunkTransport::submit_delete_chunk_ranges>(
            *transport, id, ranges, ChunkRangeDeletion{.chunk_deleted = &deleted});
    }
};

TEST(RpcChunkRangeDelete, RangesTravelInOneRequestAndTheReplyBecomesTheCachedRecord)
{
    TestRangeDeleteStack stack;
    ASSERT_TRUE(stack.write(16 * kUnit).ok());
    const auto queries = stack.service().queries.load();

    const std::array<ChunkByteRange, 3> ranges{
        {{.offset = 0, .length = kUnit},
         {.offset = 8 * kUnit, .length = 100},
         {.offset = 2 * kUnit, .length = 2 * kUnit}}
    };
    const auto status = stack.retire(ranges);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_FALSE(stack.deleted);
    EXPECT_EQ(stack.service().range_deletes.load(), 1U);
    {
        const std::scoped_lock                           lock(stack.service().range_mutex);
        const std::vector<std::pair<uint32_t, uint32_t>> sent{
            {0,         kUnit    },
            {8 * kUnit, 100      },
            {2 * kUnit, 2 * kUnit}
        };
        EXPECT_EQ(stack.service().ranges, sent);
    }

    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_append_strips>(*stack.transport, stack.id, kUnit).ok());
    EXPECT_EQ(stack.service().append_modify_ts.load(), 4U);
    EXPECT_EQ(stack.service().queries.load(), queries);
}

TEST(RpcChunkRangeDelete, ADeletedOrMissingChunkIsSuccessAndLeavesNoCachedRecord)
{
    for (const auto reply : {TestRangeReply::Deleted, TestRangeReply::NotFound}) {
        TestRangeDeleteStack stack;
        ASSERT_TRUE(stack.write(4 * kUnit).ok());
        stack.service().range_reply = reply;
        const std::array<ChunkByteRange, 1> ranges{{{.offset = 0, .length = 4 * kUnit}}};
        const auto                          status = stack.retire(ranges);
        EXPECT_TRUE(status.ok()) << status.to_string();
        EXPECT_TRUE(stack.deleted);
        EXPECT_EQ(stack.transport->record_written(stack.id, 8 * kUnit).code(), Code::kUnavailable);
    }
}

TEST(RpcChunkRangeDelete, ARecordOfAnotherChunkIsCorruption)
{
    TestRangeDeleteStack stack;
    ASSERT_TRUE(stack.write(4 * kUnit).ok());
    stack.service().range_reply = TestRangeReply::OtherChunk;
    const std::array<ChunkByteRange, 1> ranges{{{.offset = 0, .length = kUnit}}};
    EXPECT_EQ(stack.retire(ranges).code(), Code::kCorruption);
}

TEST(RpcChunkRangeDelete, RangesChunkDbCannotTakeNeverLeaveTheTransport)
{
    TestRangeDeleteStack stack;
    ASSERT_TRUE(stack.write(4 * kUnit).ok());
    const std::vector<ChunkByteRange> none;
    const std::vector<ChunkByteRange> empty{
        {.offset = 0, .length = 0}
    };
    const std::vector<ChunkByteRange> wide_offset{
        {.offset = uint64_t{UINT32_MAX} + 1, .length = kUnit}
    };
    const std::vector<ChunkByteRange> wide_length{
        {.offset = 0, .length = uint64_t{UINT32_MAX} + 1}
    };
    const std::vector<ChunkByteRange> too_many(kMaxChunkRangesPerDelete + 1, {.offset = 0, .length = kUnit});
    for (const auto *ranges : {&none, &empty, &wide_offset, &wide_length, &too_many}) {
        EXPECT_EQ(stack.retire(*ranges).code(), Code::kInvalidArgument);
    }
    EXPECT_EQ(stack.service().range_deletes.load(), 0U);
}
} // namespace
} // namespace crowdb::tree::detail
