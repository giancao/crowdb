// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_reservation.h"
#include "rpc_chunk_transport_internal.h"

namespace crowdb::tree::detail
{
namespace
{
// ChunkDB answers an append made from a stale record with the current one and
// no strip, and one that went through with the new strips alone. Other
// changes to an open chunk are rare, so a few tries suffice.
constexpr uint32_t kAppendAttempts = 3;
} // namespace

struct RpcChunkTransport::Impl::AsyncAppend : std::enable_shared_from_this<AsyncAppend>
{
    std::shared_ptr<const Impl> owner;
    ChunkId                     id;
    uint64_t                    bytes    = 0;
    uint32_t                    attempts = 0;
    ChunkTransportCompletion    completion;

    void finish(Status status)
    {
        auto done = std::exchange(completion, {});
        done.complete(std::move(status));
    }

    void submit() noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        RemoteChunk chunk;
        if (!owner->cached(id, &chunk) || chunk.layout.sealed || chunk.replaced || chunk.self_fence_deadline_ms == 0 ||
            monotonic_millis() >= chunk.self_fence_deadline_ms) {
            finish(Status::unavailable("tree chunk append has no local liveness authority"));
            return;
        }
        if (chunk.append_strip_bytes == 0 || chunk.append_unit_kb == 0 || chunk.append_copies == 0) {
            finish(Status::corruption("tree chunk has no strip to take the append geometry from"));
            return;
        }
        // New strips repeat the geometry the chunk was allocated with.
        const uint64_t unit_bytes = static_cast<uint64_t>(chunk.append_unit_kb) * 1024;
        const uint64_t units      = chunk.append_strip_bytes / unit_bytes;
        const uint64_t strips     = (bytes + chunk.append_strip_bytes - 1) / chunk.append_strip_bytes;
        if (units == 0 || units > UINT32_MAX || strips == 0 || strips > UINT32_MAX) {
            finish(Status::invalid_argument("tree chunk append geometry is out of range"));
            return;
        }
        const auto                     grown      = chunk.layout.logical_capacity + (strips * chunk.append_strip_bytes);
        const auto                     request_id = owner->next_request_id();
        const FBInt128                 wire_id(id.high, id.low);
        flatbuffers::FlatBufferBuilder builder;
        builder.Finish(CreateFBAppendChunkRequest(builder, request_id, monotonic_nanos(), &wire_id, chunk.modify_ts,
                                                  static_cast<uint32_t>(units), static_cast<uint32_t>(strips),
                                                  FBStripType_Mirror, 0, 0, chunk.append_copies));
        owner->submit_chunkdb<FBAppendChunkResponse>(
            id, request_id, crowdb::rpc::proto::FBMsgType_EAppendChunkRequest,
            {builder.GetBufferPointer(), builder.GetSize()}, completion.allocations,
            [self = shared_from_this(), grown](Status status, RpcResult result) {
                self->appended(std::move(status), std::move(result), grown);
            },
            false, [completion = completion] { return completion.stop_requested(); });
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    void appended(Status status, RpcResult result, uint64_t grown) noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        const auto *response = verified_response<FBAppendChunkResponse>(result.control);
        status               = response == nullptr ? Status::corruption("ChunkDB append response is malformed")
                                                   : chunkdb_status(response->ret_code(), response->error_msg());
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        if (response->strips() != nullptr && !response->strips()->empty()) {
            // The append went through: the reply carries the new strips and
            // the version it left the record at.
            std::vector<Strip> added;
            added.reserve(response->strips()->size());
            for (const auto *wire_strip : *response->strips()) {
                Strip strip;
                status = parse_strip(wire_strip, &strip);
                if (!status.ok()) {
                    finish(std::move(status));
                    return;
                }
                added.push_back(std::move(strip));
            }
            uint64_t capacity = 0;
            status            = owner->note_appended(id, added, response->modify_ts(), &capacity);
            if (status.ok() && capacity < grown) {
                status = Status::corruption("ChunkDB append returned fewer strips than asked");
            }
            finish(std::move(status));
            return;
        }
        // Made from a stale record: the reply carries the current one, and
        // the retry starts from it.
        RemoteChunk updated;
        status = parse_chunk(response->chunk(), &updated);
        if (status.ok() && updated.layout.chunk_id != id) {
            status = Status::corruption("ChunkDB append returned another chunk");
        }
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        owner->cache(std::move(updated));
        if (++attempts >= kAppendAttempts) {
            finish(Status::unavailable("tree chunk append kept meeting a newer chunk record"));
            return;
        }
        submit();
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }
};

void RpcChunkTransport::submit_append_strips(ChunkId id, uint64_t bytes, ChunkTransportCompletion completion)
try {
    if (!valid() || id.empty() || bytes == 0 || !valid_page_purpose(chunk_purpose(id))) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto state        = reserved_shared<Impl::AsyncAppend>(completion.allocations);
    state->owner      = impl_;
    state->id         = id;
    state->bytes      = bytes;
    state->completion = std::move(completion);
    state->submit();
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}

Status RpcChunkTransport::record_written(ChunkId id, uint64_t boundary)
try {
    return impl_->note_written(id, boundary);
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}
} // namespace crowdb::tree::detail
