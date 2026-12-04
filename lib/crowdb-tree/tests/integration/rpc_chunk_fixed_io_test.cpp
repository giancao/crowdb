// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_route_service.h"
#include "diskio_generated.h"
#include "page_store/chunk/rpc_chunk_transport.h"

#include <gtest/gtest.h>

namespace crowdb::tree::detail
{
namespace
{
struct TestFixedIoService
{
    crowdb_rpc_server_t   server = nullptr;
    std::atomic<bool>     age_receipt{false};
    std::atomic<bool>     sync_receipt{false};
    std::atomic<uint64_t> timestamp{0};
    std::atomic<bool>     sync_requested{false};
    std::atomic<uint32_t> write_size{UINT32_MAX};
    std::atomic<uint64_t> ordering_offset{UINT64_MAX};
    std::atomic<uint32_t> reads{0};

    static void handle(uint64_t request_id, uint64_t /*unused*/, uint16_t message, const uint8_t *control,
                       uint32_t length, const uint8_t * /*unused*/, uint32_t /*unused*/, void *connection, void *frame,
                       void *context)
    {
        auto &self = *static_cast<TestFixedIoService *>(context);
        self.respond(request_id, message, control, length, connection);
        crowdb_rpc_frame_release(frame);
    }

    void respond(uint64_t id, uint16_t message, const uint8_t *control, uint32_t length, void *connection)
    {
        namespace dio = crowdb::diskio::proto;
        namespace rpc = crowdb::rpc::proto;
        flatbuffers::Verifier          verifier(control, length);
        flatbuffers::FlatBufferBuilder builder;
        uint16_t                       response = 0;
        uint32_t                       bytes    = 0;
        const std::array<uint8_t, 4>   data{1, 2, 3, 4};
        if (message == rpc::FBMsgType_EDiskReadRequest) {
            ASSERT_TRUE(verifier.VerifyBuffer<dio::FBDiskReadRequest>(nullptr));
            const auto *request = flatbuffers::GetRoot<dio::FBDiskReadRequest>(control);
            timestamp.store(request->read_create_time_ms());
            reads.fetch_add(1);
            bytes = request->size();
            ASSERT_LE(bytes, data.size());
            builder.Finish(
                dio::CreateFBDiskReadResponse(builder, id, 0, dio::FBDiskIoRetCode_Success, age_receipt.load()));
            response = rpc::FBMsgType_EDiskReadResponse;
        }
        else {
            ASSERT_TRUE(verifier.VerifyBuffer<dio::FBDiskWriteRequest>(nullptr));
            const auto *request = flatbuffers::GetRoot<dio::FBDiskWriteRequest>(control);
            timestamp.store(request->write_create_time_ms());
            sync_requested.store(request->sync());
            write_size.store(request->size());
            ordering_offset.store(request->ordering_zone_offset());
            builder.Finish(
                dio::CreateFBDiskWriteResponse(builder, id, 0, dio::FBDiskIoRetCode_Success, sync_receipt.load()));
            response = rpc::FBMsgType_EDiskWriteResponse;
        }
        static_cast<void>(crowdb_rpc_server_submit_response(server, connection, builder.GetBufferPointer(),
                                                            builder.GetSize(), bytes == 0 ? nullptr : data.data(),
                                                            bytes, response, id));
    }
};

class RpcChunkFixedIo : public ::testing::Test
{
  protected:
    TestChunkRouteFixture              fixture;
    TestFixedIoService                 io;
    std::unique_ptr<RpcChunkTransport> transport;
    const ChunkId                      id{0x0200'0000'0000'0042ULL, 144};

    // A transport over the same services: the writer's, or another process's.
    std::unique_ptr<RpcChunkTransport> connect()
    {
        const ct_chunk_rpc_disk_route  disk{.disk_id_high = 9, .disk_id_low = 10, .route = fixture.routes[0]};
        ct_chunk_rpc_transport_options options{};
        options.disk_routes      = &disk;
        options.disk_route_count = 1;
        options.rpc_timeout_ms   = 50;
        options.chunkdb_resolver = fixture.resolver();
        return std::make_unique<RpcChunkTransport>(options);
    }

    void SetUp() override
    {
        io.server = fixture.services[0].server;
        for (auto message :
             {crowdb::rpc::proto::FBMsgType_EDiskReadRequest, crowdb::rpc::proto::FBMsgType_EDiskWriteRequest}) {
            crowdb_rpc_server_register_handler(io.server, message, TestFixedIoService::handle, &io, nullptr);
        }
        transport = connect();
        ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_allocate_fixed_chunk>(*transport, id, 4096, 17,
                                                                                     PagePurpose::kBtreePage)
                        .ok());
    }
};
} // namespace

TEST_F(RpcChunkFixedIo, ReadRequiresNewServerReceiptAndKeepsOriginalRequestAge)
{
    const ChunkIoContext context{.created_ms = 1234};
    EXPECT_EQ(await_chunk_rpc<&RpcChunkTransport::submit_verify_fixed_read_fence>(*transport, id, 1, context).code(),
              Code::kNotSupported);
    io.age_receipt.store(true);
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_verify_fixed_read_fence>(*transport, id, 1, context).ok());
    EXPECT_EQ(io.timestamp.load(), context.created_ms);
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_advance_write>(*transport, id, 0, 4).ok());
    std::array<uint8_t, 4> data{};
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_read_fixed_mirror>(*transport, id, 0, 0, data.data(),
                                                                              data.size(), context)
                    .ok());
    EXPECT_EQ(data, (std::array<uint8_t, 4>{1, 2, 3, 4}));
    EXPECT_EQ(io.timestamp.load(), context.created_ms);
    io.age_receipt.store(false);
    EXPECT_EQ(await_chunk_rpc<&RpcChunkTransport::submit_read_fixed_mirror>(*transport, id, 0, 0, data.data(),
                                                                            data.size(), context)
                  .code(),
              Code::kNotSupported);
}

// ChunkDB's record of an open chunk says nothing about where its writer got
// to: the writer keeps that in memory and does not persist it for a root. A
// read is bounded by the chunk's layout, and what comes back is checked
// against the frame's checksum and chunk id by the reader of the pack.
TEST_F(RpcChunkFixedIo, AnOpenChunkIsReadWithinItsLayoutWhateverLengthChunkDbRecorded)
{
    const ChunkIoContext context{.created_ms = 1234};
    io.age_receipt.store(true);
    std::array<uint8_t, 4> data{};
    auto                   read = [&](uint64_t offset) {
        return await_chunk_rpc<&RpcChunkTransport::submit_read_fixed_mirror>(*transport, id, 0, offset, data.data(),
                                                                             data.size(), context);
    };
    ASSERT_TRUE(read(0).ok());
    EXPECT_EQ(data, (std::array<uint8_t, 4>{1, 2, 3, 4}));
    EXPECT_EQ(fixture.services[0].advances.load(), 0U);
    EXPECT_EQ(fixture.services[0].acknowledged.load(), 0U);
    // Past the strips the chunk has there is nothing to read.
    EXPECT_EQ(read(uint64_t{TestChunkRouteService::kStripKb} * 1024).code(), Code::kUnavailable);
    // The boundary the writer records stays inside the chunk, and only an
    // open chunk of this writer has one.
    ASSERT_TRUE(transport->record_written(id, 4).ok());
    EXPECT_EQ(transport->record_written(id, (uint64_t{TestChunkRouteService::kStripKb} * 1024) + 1).code(),
              Code::kInvalidArgument);
    EXPECT_EQ(transport->record_written(ChunkId(0x0200'0000'0000'0042ULL, 146), 4).code(), Code::kUnavailable);
}

TEST_F(RpcChunkFixedIo, AnotherProcessReadsAnOpenChunkWithoutAskingForItsLengthAndASealedOneUpToItsSeal)
{
    const ChunkIoContext context{.created_ms = 1234};
    io.age_receipt.store(true);
    auto &service = fixture.services[0];
    service.layout_validity_ms.store(60'000);
    // Another process: it holds no writer state for the chunk and never seals it.
    const auto  reader = connect();
    ChunkLayout layout;
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_query_chunk>(*reader, id, &layout).ok());
    EXPECT_EQ(layout.acknowledged_bytes, 0U);
    EXPECT_FALSE(layout.sealed);
    const auto             queries = service.queries.load();
    std::array<uint8_t, 8> data{};
    auto                   read = [&](RpcChunkTransport &from, uint64_t offset, size_t length) {
        return await_chunk_rpc<&RpcChunkTransport::submit_read_fixed_mirror>(from, id, 0, offset, data.data(), length,
                                                                             context);
    };
    // Nothing was recorded on ChunkDB, and the cached layout is enough.
    ASSERT_TRUE(read(*reader, 0, 4).ok());
    EXPECT_EQ(service.queries.load(), queries);
    // Outside the cached layout: one fresh look, in case strips were
    // appended, then the refusal.
    EXPECT_EQ(read(*reader, uint64_t{TestChunkRouteService::kStripKb} * 1024, 4).code(), Code::kUnavailable);
    EXPECT_EQ(service.queries.load(), queries + 1);
    EXPECT_EQ(service.seals.load(), 0U);
    // A sealed chunk ends at its seal.
    service.acknowledged.store(4);
    service.sealed.store(true);
    const auto late = connect();
    ASSERT_TRUE(read(*late, 0, 4).ok());
    EXPECT_EQ(read(*late, 0, 8).code(), Code::kUnavailable);
}

TEST_F(RpcChunkFixedIo, TheFenceOfAppendedStripsLeavesTheOlderOnesOut)
{
    const ChunkIoContext context{.created_ms = 1234};
    io.age_receipt.store(true);
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_append_strips>(*transport, id, 1).ok());
    io.reads.store(0);
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_verify_fixed_read_fence>(*transport, id, 1, context).ok());
    EXPECT_EQ(io.reads.load(), 2U);
    io.reads.store(0);
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_verify_fixed_read_fence_from>(
                    *transport, id, uint64_t{TestChunkRouteService::kStripKb} * 1024, 1, context)
                    .ok());
    EXPECT_EQ(io.reads.load(), 1U);
}

TEST_F(RpcChunkFixedIo, DrainRequiresZeroByteSynchronizedBarrier)
{
    EXPECT_EQ(await_chunk_rpc<&RpcChunkTransport::submit_drain_fixed_chunk>(*transport, id).code(),
              Code::kNotSupported);
    EXPECT_TRUE(io.sync_requested.load());
    EXPECT_EQ(io.write_size.load(), 0U);
    EXPECT_NE(io.ordering_offset.load(), UINT64_MAX);
    io.sync_receipt.store(true);
    EXPECT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_drain_fixed_chunk>(*transport, id).ok());
    EXPECT_EQ(io.write_size.load(), 0U);
}

TEST_F(RpcChunkFixedIo, WriteRequiresSynchronizedReceiptAndKeepsOriginalRequestAge)
{
    const ChunkIoContext         context{.created_ms = 5678};
    const std::array<uint8_t, 4> data{1, 2, 3, 4};
    EXPECT_EQ(await_chunk_rpc<&RpcChunkTransport::submit_write_fixed_mirror>(*transport, id, 0, 0, data.data(),
                                                                             data.size(), context)
                  .code(),
              Code::kNotSupported);
    EXPECT_TRUE(io.sync_requested.load());
    EXPECT_EQ(io.timestamp.load(), context.created_ms);
    io.sync_receipt.store(true);
    EXPECT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_write_fixed_mirror>(*transport, id, 0, 0, data.data(),
                                                                               data.size(), context)
                    .ok());
    EXPECT_EQ(io.timestamp.load(), context.created_ms);
}

TEST_F(RpcChunkFixedIo, AsyncSealValidatesExactBoundaryAndPhysicalOwner)
{
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_advance_write>(*transport, id, 0, 4).ok());
    auto seal = [&] { return await_chunk_rpc<&RpcChunkTransport::submit_seal_chunk>(*transport, id, 17, 4); };
    fixture.services[0].seal_reply = TestSealReply::WrongCursor;
    EXPECT_EQ(seal().code(), Code::kCorruption);
    fixture.services[0].seal_reply = TestSealReply::Exact;
    ASSERT_TRUE(seal().ok());
    ChunkLayout layout;
    ASSERT_TRUE(await_chunk_rpc<&RpcChunkTransport::submit_query_chunk>(*transport, id, &layout).ok());
    EXPECT_TRUE(layout.sealed);
    EXPECT_EQ(layout.acknowledged_bytes, 4U);
}
} // namespace crowdb::tree::detail
