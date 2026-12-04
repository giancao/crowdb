// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "chunkdb_generated.h"
#include "crowdb-rpc/c_api.h"
#include "crowdb-tree/c_api.h"
#include "msg_type_generated.h"
#include "page_store/chunk/chunk_transport.h"

#include <array>
#include <atomic>
#include <cstdint>
#include <future>
#include <mutex>
#include <utility>
#include <vector>

namespace crowdb::tree::detail
{

template <auto Submit, class Transport, class... Args> Status await_chunk_rpc(Transport &transport, Args &&...args)
{
    auto terminal = std::make_shared<std::promise<Status>>();
    auto result   = terminal->get_future();
    (transport.*Submit)(std::forward<Args>(args)...,
                        ChunkTransportCompletion{.complete_fn =
                                                     +[](void *context, Status status) {
                                                         static_cast<std::promise<Status> *>(context)->set_value(
                                                             std::move(status));
                                                     },
                                                 .context = terminal.get(),
                                                 .owner   = terminal});
    return result.get();
}

enum class TestSealReply : uint8_t { Exact, Active, WrongCursor };
// What the service answers a range deletion with: the chunk record after the
// mutation, a deleted chunk, a missing chunk, or a record of another chunk.
enum class TestRangeReply : uint8_t { Record, Deleted, NotFound, OtherChunk };

struct TestChunkRouteService
{
    crowdb_rpc_server_t   server = nullptr;
    uint64_t              parity = 0;
    std::atomic<uint32_t> allocations{0};
    std::atomic<uint32_t> queries{0};
    std::atomic<uint32_t> advances{0};
    std::atomic<uint64_t> lease_remaining_ms{900000};
    std::atomic<uint32_t> seals{0};
    std::atomic<uint64_t> sealed_bytes{0};
    std::atomic<bool>     sealed{false};
    TestSealReply         seal_reply    = TestSealReply::Exact;
    uint32_t              mirror_copies = 1;
    std::atomic<uint64_t> acknowledged{0};
    bool                  drop_allocation = false;
    std::atomic<uint64_t> requested_low{0};
    std::atomic<uint32_t> deletes{0};
    std::atomic<bool>     fence_missing{false};
    bool                  unfinished_delete = false;
    // Range deletions: the requests seen, and the record version, which each
    // accepted one moves on as ChunkDB does.
    std::atomic<uint32_t> range_deletes{0};
    std::atomic<uint64_t> modify_ts{3};
    std::atomic<uint64_t> advance_modify_ts{0};
    TestRangeReply        range_reply = TestRangeReply::Record;
    // Appends: the strips of the chunk, what the last request carried, and
    // how many requests to answer as made from a stale record.
    std::atomic<uint32_t> strip_count{1};
    std::atomic<uint32_t> appends{0};
    std::atomic<uint64_t> append_modify_ts{0};
    std::atomic<uint32_t> append_strip_size{0};
    std::atomic<uint32_t> append_strip_count{0};
    std::atomic<uint32_t> stale_appends{0};
    // How many cursor advances to answer as made from a stale record, and
    // which placement the strips are on: another value is other segments.
    std::atomic<uint32_t> stale_advances{0};
    std::atomic<uint32_t> placement{0};
    // Valid lengths recorded: the requests seen, the last length and version
    // asked with, and how many more to answer as made from an older record.
    std::atomic<uint32_t> records{0};
    std::atomic<uint64_t> record_length{0};
    std::atomic<uint64_t> record_modify_ts{0};
    std::atomic<uint32_t> stale_records{0};
    // The strip a cursor advance closed, and how long a queried layout holds.
    std::atomic<uint32_t>                      advance_closed{0};
    std::atomic<uint64_t>                      layout_validity_ms{0};
    std::mutex                                 range_mutex;
    std::vector<std::pair<uint32_t, uint32_t>> ranges;

    static void handle(uint64_t request_id, uint64_t /*unused*/, uint16_t message, const uint8_t *control,
                       uint32_t length, const uint8_t * /*unused*/, uint32_t /*unused*/, void *connection, void *frame,
                       void *context)
    {
        auto &self = *static_cast<TestChunkRouteService *>(context);
        self.respond(request_id, message, control, length, connection);
        crowdb_rpc_frame_release(frame);
    }

    void respond(uint64_t request_id, uint16_t message, const uint8_t *control, uint32_t length, void *connection)
    {
        using namespace crowdb::chunkdb::proto;
        using namespace crowdb::rpc::proto;
        flatbuffers::Verifier verifier(control, length);
        uint64_t              low          = 100 + parity;
        bool                  appended     = false;
        uint32_t              added_strips = 0;
        bool                  stale        = false;
        if (message == FBMsgType_EAllocateChunkRequest) {
            if (!verifier.VerifyBuffer<FBAllocateChunkRequest>(nullptr)) {
                return;
            }
            const auto *allocation = flatbuffers::GetRoot<FBAllocateChunkRequest>(control);
            if (allocation->chunk_id() != nullptr) {
                low = allocation->chunk_id()->low();
                requested_low.store(low);
            }
            allocations.fetch_add(1);
            if (drop_allocation) {
                return;
            }
        }
        else if (message == FBMsgType_EQueryChunkRequest) {
            if (!verifier.VerifyBuffer<FBQueryChunkRequest>(nullptr)) {
                return;
            }
            low = flatbuffers::GetRoot<FBQueryChunkRequest>(control)->chunk_id()->low();
            queries.fetch_add(1);
        }
        else if (message == FBMsgType_EAdvanceChunkWriteRequest) {
            if (!verifier.VerifyBuffer<FBAdvanceChunkWriteRequest>(nullptr)) {
                return;
            }
            const auto *request = flatbuffers::GetRoot<FBAdvanceChunkWriteRequest>(control);
            low                 = request->chunk_id()->low();
            advance_modify_ts.store(request->expected_modify_ts());
            advances.fetch_add(1);
            stale = stale_advances.load() != 0;
            if (stale) {
                // Another change moved the record on first.
                stale_advances.fetch_sub(1);
                modify_ts.fetch_add(1);
            }
            else {
                acknowledged.store(request->acknowledged_cursor());
                advance_closed.store(request->closed_strip_sequence());
            }
        }
        else if (message == FBMsgType_ERecordChunkValidLengthRequest) {
            if (!verifier.VerifyBuffer<FBRecordChunkValidLengthRequest>(nullptr)) {
                return;
            }
            const auto *request = flatbuffers::GetRoot<FBRecordChunkValidLengthRequest>(control);
            low                 = request->chunk_id()->low();
            record_length.store(request->valid_length());
            record_modify_ts.store(request->expected_modify_ts());
            records.fetch_add(1);
            if (stale_records.load() != 0) {
                // Another change moved the record on first.
                stale_records.fetch_sub(1);
                modify_ts.fetch_add(1);
            }
            else if (!sealed.load() && request->valid_length() > acknowledged.load() &&
                     request->expected_modify_ts() == modify_ts.load()) {
                // Like ChunkDB: only an active chunk, only forward, only from
                // the current record. Everything else leaves it as it is.
                acknowledged.store(request->valid_length());
                modify_ts.fetch_add(1);
            }
        }
        else if (message == FBMsgType_EAppendChunkRequest) {
            if (!verifier.VerifyBuffer<FBAppendChunkRequest>(nullptr)) {
                return;
            }
            const auto *request = flatbuffers::GetRoot<FBAppendChunkRequest>(control);
            low                 = request->chunk_id()->low();
            append_modify_ts.store(request->modify_ts());
            append_strip_size.store(request->strip_size());
            append_strip_count.store(request->strip_count());
            appends.fetch_add(1);
            // Another change moved the record on, or this append does.
            modify_ts.fetch_add(1);
            appended = stale_appends.load() == 0;
            if (appended) {
                added_strips = request->strip_count();
                strip_count.fetch_add(added_strips);
            }
            else {
                stale_appends.fetch_sub(1);
            }
        }
        else if (message == FBMsgType_EDeleteChunkRangeRequest) {
            if (!verifier.VerifyBuffer<FBDeleteChunkRangeRequest>(nullptr)) {
                return;
            }
            const auto *request = flatbuffers::GetRoot<FBDeleteChunkRangeRequest>(control);
            low                 = request->chunk_id()->low();
            {
                const std::scoped_lock lock(range_mutex);
                ranges.clear();
                if (request->ranges() != nullptr) {
                    for (const auto *range : *request->ranges()) {
                        ranges.emplace_back(range->offset(), range->size());
                    }
                }
            }
            range_deletes.fetch_add(1);
            modify_ts.fetch_add(1);
        }
        else if (message == FBMsgType_EDeleteChunkRequest) {
            if (!verifier.VerifyBuffer<FBDeleteChunkRequest>(nullptr)) {
                return;
            }
            const auto *request = flatbuffers::GetRoot<FBDeleteChunkRequest>(control);
            low                 = request->chunk_id()->low();
            fence_missing.store(request->fence_missing());
            deletes.fetch_add(1);
        }
        else {
            if (!verifier.VerifyBuffer<FBSealChunkRequest>(nullptr)) {
                return;
            }
            low = flatbuffers::GetRoot<FBSealChunkRequest>(control)->chunk_id()->low();
            sealed_bytes.store(flatbuffers::GetRoot<FBSealChunkRequest>(control)->seal_bytes());
            acknowledged.store(sealed_bytes.load());
            sealed.store(true);
            seals.fetch_add(1);
        }
        const auto code = low % 2 == parity ? FBChunkdbRetCode_Success : FBChunkdbRetCode_NotMyRange;
        flatbuffers::FlatBufferBuilder builder;
        const bool                     is_seal = message == FBMsgType_ESealChunkRequest;
        const auto cursor = acknowledged.load() + uint64_t{is_seal && seal_reply == TestSealReply::WrongCursor};
        const auto chunk =
            make_chunk(builder, low, cursor, sealed.load() && (!is_seal || seal_reply != TestSealReply::Active),
                       mirror_copies, modify_ts.load(), strip_count.load(), placement.load());
        uint16_t response_type = 0;
        if (message == FBMsgType_EAllocateChunkRequest) {
            builder.Finish(
                CreateFBAllocateChunkResponse(builder, request_id, 0, code, 0, 0, 0, chunk, lease_remaining_ms.load()));
            response_type = FBMsgType_EAllocateChunkResponse;
        }
        else if (message == FBMsgType_EQueryChunkRequest) {
            builder.Finish(
                CreateFBQueryChunkResponse(builder, request_id, 0, code, 0, 0, 0, chunk, layout_validity_ms.load()));
            response_type = FBMsgType_EQueryChunkResponse;
        }
        else if (message == FBMsgType_EAppendChunkRequest) {
            // A stale append gets the current record and no strip.
            flatbuffers::Offset<flatbuffers::Vector<flatbuffers::Offset<FBChunkStrip>>> added;
            if (appended) {
                std::vector<flatbuffers::Offset<FBChunkStrip>> strips;
                for (uint32_t sequence = strip_count.load() - added_strips; sequence < strip_count.load(); ++sequence) {
                    strips.push_back(make_strip(builder, low, sequence, mirror_copies, placement.load()));
                }
                added = builder.CreateVector(strips);
            }
            // Like ChunkDB: the whole record only when the append was stale.
            builder.Finish(CreateFBAppendChunkResponse(builder, request_id, 0, code, 0, 0, 0, modify_ts.load(), added,
                                                       appended ? flatbuffers::Offset<FBChunk>() : chunk));
            response_type = FBMsgType_EAppendChunkResponse;
        }
        else if (message == FBMsgType_EAdvanceChunkWriteRequest) {
            builder.Finish(CreateFBAdvanceChunkWriteResponse(
                builder, request_id, 0, stale && code == FBChunkdbRetCode_Success ? FBChunkdbRetCode_Aborted : code, 0,
                0, 0, chunk, lease_remaining_ms.load()));
            response_type = FBMsgType_EAdvanceChunkWriteResponse;
        }
        else if (message == FBMsgType_ERecordChunkValidLengthRequest) {
            // Always the record as it is afterwards, changed or not.
            builder.Finish(CreateFBRecordChunkValidLengthResponse(builder, request_id, 0, code, 0, 0, 0, chunk));
            response_type = FBMsgType_ERecordChunkValidLengthResponse;
        }
        else if (message == FBMsgType_EDeleteChunkRangeRequest) {
            const FBInt128 id(0x0200'0000'0000'0042ULL,
                              low + (uint64_t{range_reply == TestRangeReply::OtherChunk} * 2));
            const auto record = range_reply == TestRangeReply::Record
                                  ? chunk
                                  : CreateFBChunk(builder, &id, modify_ts.load(), FBChunkState_Deleted, 1, 2, 0, 0, 0,
                                                  FBChunkType_BtreePage, 17, 0);
            const auto reply_code = code == FBChunkdbRetCode_Success && range_reply == TestRangeReply::NotFound
                                      ? FBChunkdbRetCode_NotFound
                                      : code;
            builder.Finish(CreateFBDeleteChunkRangeResponse(
                builder, request_id, 0, reply_code, 0, 0, 0, false,
                reply_code == FBChunkdbRetCode_Success ? record : flatbuffers::Offset<FBChunk>()));
            response_type = FBMsgType_EDeleteChunkRangeResponse;
        }
        else if (message == FBMsgType_EDeleteChunkRequest) {
            const FBInt128 id(0x0200'0000'0000'0042ULL, low);
            const auto deleted = unfinished_delete ? chunk
                                                   : CreateFBChunk(builder, &id, 5, FBChunkState_Deleted, 1, 2, 0, 0, 0,
                                                                   FBChunkType_BtreePage, 17, 0);
            builder.Finish(CreateFBDeleteChunkResponse(builder, request_id, 0, code, 0, 0, 0, deleted));
            response_type = FBMsgType_EDeleteChunkResponse;
        }
        else {
            builder.Finish(CreateFBSealChunkResponse(builder, request_id, 0, code, 0, 0, 0, chunk));
            response_type = FBMsgType_ESealChunkResponse;
        }
        static_cast<void>(crowdb_rpc_server_submit_response(server, connection, builder.GetBufferPointer(),
                                                            builder.GetSize(), nullptr, 0, response_type, request_id));
    }

    // Every strip of the chunk holds this much; a strip is one allocation unit.
    static constexpr uint32_t kStripKb = 256U * 1024U;

    static flatbuffers::Offset<crowdb::chunkdb::proto::FBChunkStrip> make_strip(flatbuffers::FlatBufferBuilder &builder,
                                                                                uint64_t low, uint32_t sequence,
                                                                                uint32_t copies, uint32_t placement = 0)
    {
        using namespace crowdb::chunkdb::proto;
        const crowdb::rpc::proto::FBInt128            id(0x0200'0000'0000'0042ULL, low);
        const crowdb::rpc::proto::FBInt128            disk(9, 10);
        std::vector<crowdb::diskdb::proto::FBSegment> segments;
        segments.reserve(copies);
        for (uint32_t index = 0; index < copies; ++index) {
            segments.emplace_back(disk, id, index + (uint64_t{placement} * 16), 1, 2, 4096);
        }
        const auto mirror = CreateFBMirrorStrip(builder, builder.CreateVectorOfStructs(segments));
        return CreateFBChunkStrip(builder, sequence * kStripKb, sequence, kStripKb, kStripKb, 1, 0, 0,
                                  FBStripType_Mirror, FBStripBody_FBMirrorStrip, mirror.Union());
    }

    static flatbuffers::Offset<crowdb::chunkdb::proto::FBChunk>
    make_chunk(flatbuffers::FlatBufferBuilder &builder, uint64_t low, uint64_t acknowledged_bytes, bool is_sealed,
               uint32_t copies = 1, uint64_t version = 3, uint32_t strips = 1, uint32_t placement = 0)
    {
        using namespace crowdb::chunkdb::proto;
        const crowdb::rpc::proto::FBInt128 id(0x0200'0000'0000'0042ULL, low);
        if (is_sealed && acknowledged_bytes == 0) {
            return CreateFBChunk(builder, &id, version, FBChunkState_Sealed, 1, 2, 0, 0, 0, FBChunkType_BtreePage, 17,
                                 0);
        }
        std::vector<flatbuffers::Offset<FBChunkStrip>> layout;
        layout.reserve(strips);
        for (uint32_t sequence = 0; sequence < strips; ++sequence) {
            layout.push_back(make_strip(builder, low, sequence, copies, placement));
        }
        return CreateFBChunk(builder, &id, version, is_sealed ? FBChunkState_Sealed : FBChunkState_Active, 1, 0,
                             strips * kStripKb, 0, builder.CreateVector(layout), FBChunkType_BtreePage, 17,
                             acknowledged_bytes);
    }
};

struct TestChunkRouteFixture
{
    std::array<TestChunkRouteService, 2> services;
    std::array<ct_chunk_rpc_route, 2>    routes{};
    crowdb_rpc_client_t                  client = crowdb_rpc_client_create();
    std::atomic<uint32_t>                retains{0};
    std::atomic<uint32_t>                releases{0};
    std::atomic<uint32_t>                leases{0};
    std::atomic<uint32_t>                refreshes{0};
    bool                                 stale = false;

    TestChunkRouteFixture()
    {
        using namespace crowdb::rpc::proto;
        crowdb_rpc_client_set_completion_pool_size(client, 32);
        crowdb_rpc_client_start_reaper(client, 100'000'000, 10'000'000);
        for (size_t index = 0; index != services.size(); ++index) {
            auto &service  = services[index];
            service.parity = index;
            service.server = crowdb_rpc_server_create(nullptr);
            static_cast<void>(crowdb_rpc_server_listen(service.server, "127.0.0.1", 0));
            for (auto message :
                 {FBMsgType_EAllocateChunkRequest, FBMsgType_EQueryChunkRequest, FBMsgType_EAdvanceChunkWriteRequest,
                  FBMsgType_ESealChunkRequest, FBMsgType_EDeleteChunkRequest, FBMsgType_EDeleteChunkRangeRequest,
                  FBMsgType_EAppendChunkRequest, FBMsgType_ERecordChunkValidLengthRequest}) {
                crowdb_rpc_server_register_handler(service.server, message, TestChunkRouteService::handle, &service,
                                                   nullptr);
            }
            crowdb_rpc_server_start(service.server);
            auto *connection = crowdb_rpc_connect(service.server, "127.0.0.1", crowdb_rpc_server_port(service.server));
            crowdb_rpc_client_attach(client, connection);
            routes[index] = {.client = client, .server = service.server, .connection = connection};
        }
    }

    TestChunkRouteFixture(const TestChunkRouteFixture &)            = delete;
    TestChunkRouteFixture &operator=(const TestChunkRouteFixture &) = delete;

    ~TestChunkRouteFixture()
    {
        for (auto route : routes) {
            crowdb_rpc_conn_destroy(static_cast<crowdb_rpc_conn_t>(route.connection));
        }
        crowdb_rpc_client_destroy(client);
        for (auto &service : services) {
            crowdb_rpc_server_stop(service.server);
            crowdb_rpc_server_destroy(service.server);
        }
    }

    ct_chunk_rpc_resolver resolver()
    {
        return {
            .context = this,
            .resolve =
                [](void *context, uint64_t, uint64_t low, bool refresh, ct_chunk_rpc_route *route, void **lease) {
                    auto &self = *static_cast<TestChunkRouteFixture *>(context);
                    if (refresh) {
                        self.refreshes.fetch_add(1);
                        self.stale = false;
                    }
                    *route = self.routes[self.stale ? 0 : low % 2];
                    *lease = context;
                    self.leases.fetch_add(1);
                    return ct_status{0};
                },
            .release_route = [](void *context) { static_cast<TestChunkRouteFixture *>(context)->leases.fetch_sub(1); },
            .retain_context =
                [](void *context) { static_cast<TestChunkRouteFixture *>(context)->retains.fetch_add(1); },
            .release_context =
                [](void *context) { static_cast<TestChunkRouteFixture *>(context)->releases.fetch_add(1); }};
    }
};

} // namespace crowdb::tree::detail
