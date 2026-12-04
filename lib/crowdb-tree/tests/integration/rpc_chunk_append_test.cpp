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
constexpr uint64_t kStrip = uint64_t{TestChunkRouteService::kStripKb} * 1024;

// A chunk this transport allocated: one strip, record version 3.
struct TestAppendStack
{
    TestChunkRouteFixture              fixture;
    std::shared_ptr<RpcChunkTransport> transport;
    ChunkId                            id{0x0200'0000'0000'0042ULL, 100};

    TestAppendStack()
    {
        const ct_chunk_rpc_disk_route  disk{.disk_id_high = 9, .disk_id_low = 10, .route = fixture.routes[0]};
        ct_chunk_rpc_transport_options options{};
        options.disk_routes      = &disk;
        options.disk_route_count = 1;
        options.chunkdb_resolver = fixture.resolver();
        transport                = std::make_shared<RpcChunkTransport>(options);
        EXPECT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_allocate_fixed_chunk>(*transport, id, 4096, 17,
                                                                                     PagePurpose::kBtreePage)
                        .ok());
    }

    TestChunkRouteService &service()
    {
        return fixture.services[0];
    }

    Status append(uint64_t bytes)
    {
        return await_chunk_rpc<&RpcChunkTransport::submit_append_strips>(*transport, id, bytes);
    }

    Status advance(uint64_t expected, uint64_t cursor)
    {
        return await_chunk_rpc<&RpcChunkTransport::submit_advance_write>(*transport, id, expected, cursor);
    }
};

TEST(RpcChunkAppend, NewStripsRepeatTheChunkGeometryAndTheGrownRecordIsCached)
{
    TestAppendStack stack;
    const auto      queries = stack.service().queries.load();
    // One byte more than a strip holds needs two strips of the same size.
    const auto status = stack.append(kStrip + 1);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(stack.service().appends.load(), 1U);
    EXPECT_EQ(stack.service().append_modify_ts.load(), 3U);
    EXPECT_EQ(stack.service().append_strip_count.load(), 2U);
    // A strip of this chunk is one allocation unit.
    EXPECT_EQ(stack.service().append_strip_size.load(), 1U);

    // The writer goes on from the record the append returned: the advance
    // carries its version and reaches into the new strips without a query.
    ASSERT_TRUE(stack.advance(0, kStrip + 4096).ok());
    EXPECT_EQ(stack.service().advance_modify_ts.load(), 4U);
    EXPECT_EQ(stack.service().queries.load(), queries);
}

TEST(RpcChunkAppend, AnAppendFromAStaleRecordRetriesWithTheOneChunkDbReturned)
{
    TestAppendStack stack;
    stack.service().stale_appends.store(1);
    const auto status = stack.append(1);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(stack.service().appends.load(), 2U);
    // The second request names the version the first reply carried.
    EXPECT_EQ(stack.service().append_modify_ts.load(), 4U);
    EXPECT_EQ(stack.service().strip_count.load(), 2U);
}

TEST(RpcChunkAppend, AnAppendThatKeepsMeetingANewerRecordGivesUp)
{
    TestAppendStack stack;
    stack.service().stale_appends.store(16);
    EXPECT_EQ(stack.append(1).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().appends.load(), 3U);
    EXPECT_EQ(stack.service().strip_count.load(), 1U);
}

TEST(RpcChunkAppend, OnlyAnOpenChunkOfThisWriterGrows)
{
    TestAppendStack stack;
    EXPECT_EQ(stack.append(0).code(), Code::kInvalidArgument);
    // A chunk this transport never allocated has no writer here.
    EXPECT_EQ(await_chunk_rpc<&RpcChunkTransport::submit_append_strips>(*stack.transport,
                                                                        ChunkId(0x0200'0000'0000'0042ULL, 102), 1)
                  .code(),
              Code::kUnavailable);
    ASSERT_TRUE(stack.advance(0, 4096).ok());
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_seal_chunk>(*stack.transport, stack.id, 17, 4096).ok());
    EXPECT_EQ(stack.append(1).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().appends.load(), 0U);
}

TEST(RpcChunkAppend, ACursorAdvanceClosesTheStripsThatLieWhollyBelowIt)
{
    TestAppendStack stack;
    ASSERT_TRUE(stack.append(2 * kStrip).ok());
    constexpr uint32_t kNone = UINT32_MAX;
    // Inside the first strip nothing is closed yet.
    ASSERT_TRUE(stack.advance(0, 4096).ok());
    EXPECT_EQ(stack.service().advance_closed.load(), kNone);
    ASSERT_TRUE(stack.advance(4096, kStrip).ok());
    EXPECT_EQ(stack.service().advance_closed.load(), 0U);
    ASSERT_TRUE(stack.advance(kStrip, (2 * kStrip) + 4096).ok());
    EXPECT_EQ(stack.service().advance_closed.load(), 1U);
}
} // namespace
} // namespace crowdb::tree::detail
