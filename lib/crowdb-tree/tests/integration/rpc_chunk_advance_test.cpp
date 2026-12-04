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

    explicit TestAdvanceStack(uint64_t grant_ms = 900'000)
    {
        service().lease_remaining_ms.store(grant_ms);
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

    // Lets the writer's lease on the chunk run out: every renewal meets a
    // newer record until the transport gives the chunk up.
    void lose_lease()
    {
        service().stale_advances.store(100);
        transport->renew_liveness_for_tests(id);
        EXPECT_TRUE(eventually([&] { return transport->abandoned(id); }));
        service().stale_advances.store(0);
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

TEST(RpcChunkAdvance, AStripMovedToOtherSegmentsEndsTheChunkForItsWriter)
{
    TestAdvanceStack stack;
    ASSERT_TRUE(stack.transport->record_written(stack.id, 4096).ok());
    // ChunkDB moved the strip: what was written since the last advance is
    // not on the new segments.
    stack.service().placement.store(1);
    stack.service().stale_advances.store(1);
    stack.transport->renew_liveness_for_tests(stack.id);
    ASSERT_TRUE(
        stack.eventually([&] { return stack.transport->record_written(stack.id, 4096).code() == Code::kUnavailable; }));
    EXPECT_FALSE(stack.transport->abandoned(stack.id));
    EXPECT_EQ(stack.service().advances.load(), 1U);
    EXPECT_EQ(stack.service().acknowledged.load(), 0U);
    EXPECT_EQ(stack.transport->record_written(stack.id, 8192).code(), Code::kUnavailable);
    EXPECT_EQ(stack.append(1).code(), Code::kUnavailable);
    EXPECT_EQ(stack.service().appends.load(), 0U);
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_seal_chunk>(*stack.transport, stack.id, 17, 4096).ok());
    EXPECT_EQ(stack.service().sealed_bytes.load(), 4096U);
}

TEST(RpcChunkAdvance, ALeaseRenewalRetriesFromTheCurrentRecordWithoutPublishingNewBytes)
{
    TestAdvanceStack stack;
    ASSERT_TRUE(stack.transport->record_written(stack.id, 4096).ok());
    stack.service().stale_advances.store(1);
    stack.transport->renew_liveness_for_tests(stack.id);
    ASSERT_TRUE(stack.eventually([&] { return stack.service().advances.load() == 2; }));
    EXPECT_EQ(stack.service().acknowledged.load(), 0U);
    EXPECT_TRUE(stack.append(1).ok());
}

TEST(RpcChunkAdvance, ShortenedGrantsRenewWhileIdleAndStopWritesOnExpiry)
{
    TestAdvanceStack stack;
    stack.service().lease_remaining_ms.store(100);
    stack.transport->renew_liveness_for_tests(stack.id);
    ASSERT_TRUE(stack.eventually([&] { return stack.service().advances.load() >= 3; }));
    EXPECT_TRUE(stack.transport->record_written(stack.id, 4096).ok());
    // A successful reply with no remaining grant must fence the old chunk.
    stack.service().lease_remaining_ms.store(0);
    ASSERT_TRUE(stack.eventually([&] { return stack.transport->abandoned(stack.id); }));
    EXPECT_EQ(stack.transport->record_written(stack.id, 8192).code(), Code::kUnavailable);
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

TEST(RpcChunkAdvance, ARecoveredConnectionCannotRenewAnAbandonedChunk)
{
    TestAdvanceStack stack;
    stack.lose_lease();
    const auto advances = stack.service().advances.load();
    stack.transport->renew_liveness_for_tests(stack.id);
    // A query also flushes requests already submitted on this route.
    ChunkLayout layout;
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_query_chunk>(*stack.transport, stack.id, &layout).ok());
    EXPECT_EQ(stack.service().advances.load(), advances);
    EXPECT_TRUE(stack.transport->abandoned(stack.id));
    EXPECT_EQ(stack.append(1).code(), Code::kUnavailable);
}

} // namespace crowdb::tree::detail
