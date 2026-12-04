// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "common/test_chunk_route_service.h"
#include "page_store/chunk/rpc_chunk_transport.h"

#include <gtest/gtest.h>

#include <chrono>
#include <cstdint>
#include <thread>

namespace crowdb::tree::detail
{
namespace
{
// A chunk this transport allocated: one strip, record version 3.
struct TestAdvanceStack
{
    TestChunkRouteFixture              fixture;
    std::shared_ptr<RpcChunkTransport> transport;
    ChunkId                            id{0x0200'0000'0000'0042ULL, 100};

    TestAdvanceStack()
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

    Status advance(uint64_t expected, uint64_t cursor)
    {
        return await_chunk_rpc<&RpcChunkTransport::submit_advance_write>(*transport, id, expected, cursor);
    }

    Status append(uint64_t bytes)
    {
        return await_chunk_rpc<&RpcChunkTransport::submit_append_strips>(*transport, id, bytes);
    }

    // Polls until `done` holds; a renewal reports to nobody.
    template <class Done> bool eventually(Done done)
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!done()) {
            if (std::chrono::steady_clock::now() >= deadline) {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        return true;
    }
};
} // namespace

TEST(RpcChunkAdvance, AnAdvanceFromAStaleRecordRetriesFromTheRecordChunkDbHolds)
{
    TestAdvanceStack stack;
    // A range deletion or a lease renewal moved the record on first.
    stack.service().stale_advances.store(1);
    ASSERT_TRUE(stack.advance(0, 4096).ok());
    EXPECT_EQ(stack.service().advances.load(), 2U);
    EXPECT_EQ(stack.service().queries.load(), 1U);
    // The second request carried the version the query returned.
    EXPECT_EQ(stack.service().advance_modify_ts.load(), 4U);
    EXPECT_EQ(stack.service().acknowledged.load(), 4096U);
}

TEST(RpcChunkAdvance, AnAdvanceThatKeepsMeetingANewerRecordGivesUp)
{
    TestAdvanceStack stack;
    stack.service().stale_advances.store(100);
    EXPECT_EQ(stack.advance(0, 4096).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().advances.load(), 4U);
    EXPECT_EQ(stack.service().queries.load(), 3U);
    EXPECT_EQ(stack.service().acknowledged.load(), 0U);
}

TEST(RpcChunkAdvance, ACursorThatIsAlreadyThereNeedsNoRequest)
{
    TestAdvanceStack stack;
    ASSERT_TRUE(stack.advance(0, 8192).ok());
    ASSERT_TRUE(stack.advance(0, 8192).ok());
    ASSERT_TRUE(stack.advance(0, 4096).ok());
    EXPECT_EQ(stack.service().advances.load(), 1U);
    EXPECT_EQ(stack.service().queries.load(), 0U);
}

TEST(RpcChunkAdvance, AChunkSealedAtOrAboveTheCursorCountsAsAdvanced)
{
    TestAdvanceStack stack;
    // The finalizer sealed the chunk; ChunkDB no longer takes an advance.
    stack.service().sealed.store(true);
    stack.service().acknowledged.store(8192);
    stack.service().modify_ts.fetch_add(1);
    stack.service().stale_advances.store(100);
    ASSERT_TRUE(stack.advance(0, 4096).ok());
    EXPECT_EQ(stack.service().advances.load(), 1U);
    // Above the seal there is nothing to confirm, and nothing more is asked.
    EXPECT_EQ(stack.advance(0, 12288).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().advances.load(), 1U);
}

TEST(RpcChunkAdvance, AStripMovedToOtherSegmentsEndsTheChunkForItsWriter)
{
    TestAdvanceStack stack;
    ASSERT_TRUE(stack.transport->record_written(stack.id, 4096).ok());
    // ChunkDB moved the strip: what was written since the last advance is
    // not on the new segments.
    stack.service().placement.store(1);
    stack.service().stale_advances.store(1);
    EXPECT_EQ(stack.advance(0, 4096).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().advances.load(), 1U);
    EXPECT_EQ(stack.service().acknowledged.load(), 0U);
    // The chunk takes nothing more from this writer.
    EXPECT_EQ(stack.advance(0, 4096).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().advances.load(), 1U);
    EXPECT_EQ(stack.transport->record_written(stack.id, 8192).code(), Code::kUnavailable);
    EXPECT_EQ(stack.append(1).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().appends.load(), 0U);
}

TEST(RpcChunkAdvance, ALeaseRenewalThatMeetsANewerRecordRenewsFromItAndCarriesTheCursor)
{
    TestAdvanceStack stack;
    ASSERT_TRUE(stack.transport->record_written(stack.id, 4096).ok());
    stack.service().stale_advances.store(1);
    stack.transport->renew_liveness_for_tests(stack.id);
    ASSERT_TRUE(stack.eventually([&] { return stack.service().acknowledged.load() == 4096; }));
    EXPECT_EQ(stack.service().advances.load(), 2U);
    // The chunk is still this writer's, and the cursor needs no advance.
    ASSERT_TRUE(stack.eventually([&] { return stack.advance(0, 4096).ok(); }));
    EXPECT_EQ(stack.service().advances.load(), 2U);
    EXPECT_TRUE(stack.append(1).ok());
}

TEST(RpcChunkAdvance, ALeaseRenewalThatCannotGetThroughFencesTheChunk)
{
    TestAdvanceStack stack;
    stack.service().stale_advances.store(100);
    stack.transport->renew_liveness_for_tests(stack.id);
    // Recording a write asks ChunkDB nothing, so it can be polled.
    ASSERT_TRUE(
        stack.eventually([&] { return stack.transport->record_written(stack.id, 4096).code() == Code::kUnavailable; }));
    EXPECT_EQ(stack.service().advances.load(), 4U);
    EXPECT_EQ(stack.append(1).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().appends.load(), 0U);
}
} // namespace crowdb::tree::detail
