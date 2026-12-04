// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_reservation.h"
#include "rpc_chunk_transport_internal.h"

namespace crowdb::tree::detail
{
namespace
{
// A cursor advance names the version of the chunk record it was made from.
// The writer's strip appends, range deletions and lease renewal move that
// version too, so a rejected advance is retried from the record ChunkDB holds.
constexpr uint32_t kAdvanceAttempts = 3;
} // namespace

struct RpcChunkTransport::Impl::AsyncAdvance : std::enable_shared_from_this<AsyncAdvance>
{
    std::shared_ptr<const Impl> owner;
    ChunkId                     id;
    // The cursor to reach. A lease renewal takes what the writer has written.
    uint64_t                 target   = 0;
    bool                     renewal  = false;
    uint32_t                 attempts = 0;
    ChunkTransportCompletion completion;

    [[nodiscard]] bool reached(const RemoteChunk &chunk) const noexcept
    {
        return renewal || chunk.layout.acknowledged_bytes >= target;
    }

    [[nodiscard]] std::function<bool()> stop() const
    {
        if (renewal) {
            return {};
        }
        return [completion = completion] { return completion.stop_requested(); };
    }

    void finish(Status status) noexcept
    {
        if (renewal) {
            if (!status.ok()) {
                owner->fence_liveness(id);
            }
            return;
        }
        auto done = std::exchange(completion, {});
        done.complete(std::move(status));
    }

    void start(uint64_t expected) noexcept
    try {
        RemoteChunk chunk;
        if (!owner->cached(id, &chunk)) {
            finish(Status::unavailable("tree chunk advance has no local liveness authority"));
            return;
        }
        if (chunk.layout.sealed) {
            finish(reached(chunk) ? Status::Ok()
                                  : Status::unavailable("tree chunk was sealed below what its writer wrote"));
            return;
        }
        if (chunk.replaced) {
            finish(Status::unavailable("tree chunk layout was replaced under its writer"));
            return;
        }
        if (!renewal && chunk.layout.acknowledged_bytes >= target) {
            // Already there: a renewal or another advance carried it.
            finish(Status::Ok());
            return;
        }
        if (!renewal && chunk.self_fence_deadline_ms != 0 && monotonic_millis() >= chunk.self_fence_deadline_ms) {
            // Its lease ran out. The finalizer may have sealed it since, at
            // or above the cursor asked for.
            query(std::move(chunk), Status::unavailable("tree chunk advance has no local liveness authority"));
            return;
        }
        if (renewal || chunk.layout.acknowledged_bytes == expected) {
            send(std::move(chunk));
        }
        else {
            query(std::move(chunk), Status::Ok());
        }
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    void send(RemoteChunk remote) noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        if (!renewal && remote.layout.acknowledged_bytes >= target) {
            // Already there: a renewal or another advance carried it.
            finish(Status::Ok());
            return;
        }
        const auto                     cursor     = renewal ? remote.readable_bytes() : target;
        const auto                     request_id = owner->next_request_id();
        const FBInt128                 wire_id(id.high, id.low);
        flatbuffers::FlatBufferBuilder builder;
        builder.Finish(CreateFBAdvanceChunkWriteRequest(
            builder, request_id, monotonic_nanos(), &wire_id, remote.owner_epoch, remote.modify_ts, cursor,
            remote.closed_strip_sequence(cursor), owner->options.writer_lease_ms));
        owner->submit_chunkdb<FBAdvanceChunkWriteResponse>(
            id, request_id, crowdb::rpc::proto::FBMsgType_EAdvanceChunkWriteRequest,
            {builder.GetBufferPointer(), builder.GetSize()}, completion.allocations,
            [self = shared_from_this(), remote, cursor](Status status, RpcResult result) {
                self->replied(std::move(status), std::move(result), remote, cursor);
            },
            false, stop());
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    void replied(Status status, RpcResult result, const RemoteChunk &sent, uint64_t cursor) noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        const auto *response = verified_response<FBAdvanceChunkWriteResponse>(result.control);
        if (response == nullptr) {
            finish(Status::corruption("ChunkDB advance response is malformed"));
            return;
        }
        status = chunkdb_status(response->ret_code(), response->error_msg());
        if (!status.ok()) {
            // Another change of the record got there first, or the chunk is
            // no longer open: the record ChunkDB holds tells which.
            query(sent, std::move(status));
            return;
        }
        RemoteChunk updated;
        status = parse_chunk(response->chunk(), &updated);
        if (status.ok() && (updated.layout.chunk_id != id || updated.owner_epoch != sent.owner_epoch ||
                            updated.layout.acknowledged_bytes != cursor)) {
            status = Status::corruption("ChunkDB advance returned another boundary");
        }
        if (status.ok()) {
            // Only a renewal moves the local lease deadline; any other
            // advance keeps the one the cache holds.
            updated.self_fence_deadline_ms = renewal ? monotonic_millis() + kLivenessSelfFenceMs : 0;
            owner->cache(std::move(updated));
        }
        finish(std::move(status));
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    // Reads the record ChunkDB holds. `failure` is what made this necessary;
    // it is Ok when the caller's cursor merely differed from the cached one.
    void query(RemoteChunk sent, Status failure) noexcept
    try {
        if (attempts++ >= kAdvanceAttempts) {
            finish(failure.ok() ? Status::unavailable("tree chunk advance kept meeting a newer chunk record")
                                : std::move(failure));
            return;
        }
        owner->submit_query_remote(
            id, completion.allocations,
            [self = shared_from_this(), sent = std::move(sent),
             failure = std::move(failure)](Status status, RemoteChunk fresh) mutable {
                self->queried(std::move(status), std::move(fresh), sent, std::move(failure));
            },
            stop());
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    void queried(Status status, RemoteChunk fresh, const RemoteChunk &sent, Status failure) noexcept
    try {
        if (!status.ok()) {
            finish(failure.ok() ? std::move(status) : std::move(failure));
            return;
        }
        if (fresh.owner_epoch != sent.owner_epoch) {
            finish(Status::unavailable("tree chunk belongs to another writer"));
            return;
        }
        if (fresh.layout.sealed) {
            finish(reached(fresh) ? Status::Ok()
                                  : Status::unavailable("tree chunk was sealed below what its writer wrote"));
            return;
        }
        if (fresh.replaced) {
            finish(Status::unavailable("tree chunk layout was replaced under its writer"));
            return;
        }
        if (!renewal && fresh.self_fence_deadline_ms != 0 && monotonic_millis() >= fresh.self_fence_deadline_ms) {
            // The lease ran out, so this writer is no longer the chunk's
            // owner and cannot advance its cursor. Every mirror holds what it
            // wrote: it records that length as anyone who found it may.
            record(std::move(fresh));
            return;
        }
        if (!failure.ok() && fresh.modify_ts == sent.modify_ts) {
            // The record did not move: the rejection was not about its version.
            finish(std::move(failure));
            return;
        }
        send(std::move(fresh));
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    void record(RemoteChunk known) noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        const auto                     request_id = owner->next_request_id();
        const FBInt128                 wire_id(id.high, id.low);
        flatbuffers::FlatBufferBuilder builder;
        builder.Finish(CreateFBRecordChunkValidLengthRequest(builder, request_id, monotonic_nanos(), &wire_id,
                                                             known.modify_ts, target));
        owner->submit_chunkdb<FBRecordChunkValidLengthResponse>(
            id, request_id, crowdb::rpc::proto::FBMsgType_ERecordChunkValidLengthRequest,
            {builder.GetBufferPointer(), builder.GetSize()}, completion.allocations,
            [self = shared_from_this(), known](Status status, RpcResult result) {
                self->recorded(std::move(status), std::move(result), known);
            },
            false, stop());
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    // ChunkDB answers with the record as it is afterwards, changed or not.
    void recorded(Status status, RpcResult result, const RemoteChunk &sent) noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        const auto *response = verified_response<FBRecordChunkValidLengthResponse>(result.control);
        if (response == nullptr) {
            finish(Status::corruption("ChunkDB valid length response is malformed"));
            return;
        }
        status = chunkdb_status(response->ret_code(), response->error_msg());
        RemoteChunk updated;
        if (status.ok()) {
            status = parse_chunk(response->chunk(), &updated);
        }
        if (status.ok() && updated.layout.chunk_id != id) {
            status = Status::corruption("ChunkDB valid length response names another chunk");
        }
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        const auto version = updated.modify_ts;
        const bool sealed  = updated.layout.sealed;
        const bool covered = updated.layout.acknowledged_bytes >= target;
        // The cache keeps the lease deadline it has: the chunk stays given up.
        updated.self_fence_deadline_ms = 0;
        owner->cache(RemoteChunk(updated));
        if (covered) {
            finish(Status::Ok());
            return;
        }
        if (sealed) {
            finish(Status::unavailable("tree chunk was sealed below what its writer wrote"));
            return;
        }
        if (version != sent.modify_ts && attempts++ < kAdvanceAttempts) {
            // Someone else changed the record first: ask again from it.
            record(std::move(updated));
            return;
        }
        finish(Status::unavailable("tree chunk's record does not cover what its writer wrote"));
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }
};

void RpcChunkTransport::submit_advance_write(ChunkId id, uint64_t expected, uint64_t acknowledged,
                                             ChunkTransportCompletion completion)
try {
    auto state        = reserved_shared<Impl::AsyncAdvance>(completion.allocations);
    state->owner      = impl_;
    state->id         = id;
    state->target     = acknowledged;
    state->completion = std::move(completion);
    state->start(expected);
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}

// A renewal persists the chunk record anyway, so it also carries the cursor
// up to what this writer has written.
void RpcChunkTransport::Impl::renew_liveness(ChunkId id) const
{
    auto state     = std::make_shared<AsyncAdvance>();
    state->owner   = shared_from_this();
    state->id      = id;
    state->renewal = true;
    state->start(0);
}

bool RpcChunkTransport::abandoned(ChunkId id) const noexcept
try {
    Impl::RemoteChunk chunk;
    return impl_->cached(id, &chunk) && !chunk.layout.sealed && chunk.self_fence_deadline_ms != 0 &&
           monotonic_millis() >= chunk.self_fence_deadline_ms;
}
catch (...) {
    return false;
}

void RpcChunkTransport::renew_liveness_for_tests(ChunkId id) const
{
    impl_->renew_liveness(id);
}

void RpcChunkTransport::submit_seal_chunk(ChunkId id, uint64_t epoch, uint64_t written,
                                          ChunkTransportCompletion completion)
try {
    impl_->submit_query_remote(
        id, completion.allocations,
        [owner = impl_, id, epoch, written, completion](Status status, Impl::RemoteChunk remote) {
            try {
                if (status.ok() && (remote.owner_epoch != epoch || written > remote.layout.logical_capacity)) {
                    status = Status::unavailable("tree chunk seal is fenced by owner epoch or capacity");
                }
                if (!status.ok() || remote.layout.sealed) {
                    // Sealed already: ChunkDB's task got there first.
                    completion.complete(std::move(status));
                    return;
                }
                // The owner seals where it wrote. ChunkDB's record is behind
                // that unless someone recorded a longer valid length.
                const auto acknowledged = std::max(written, remote.layout.acknowledged_bytes);
                using namespace crowdb::chunkdb::proto;
                const auto                     request_id = owner->next_request_id();
                const FBInt128                 wire_id(id.high, id.low);
                flatbuffers::FlatBufferBuilder builder;
                builder.Finish(
                    CreateFBSealChunkRequest(builder, request_id, monotonic_nanos(), &wire_id, acknowledged));
                owner->submit_chunkdb<FBSealChunkResponse>(
                    id, request_id, crowdb::rpc::proto::FBMsgType_ESealChunkRequest,
                    {builder.GetBufferPointer(), builder.GetSize()}, completion.allocations,
                    [owner, id, epoch, acknowledged, completion](Status status, RpcResult result) {
                        try {
                            if (status.ok()) {
                                const auto *response = verified_response<FBSealChunkResponse>(result.control);
                                status               = response == nullptr
                                                         ? Status::corruption("ChunkDB seal response is malformed")
                                                         : chunkdb_status(response->ret_code(), response->error_msg());
                                Impl::RemoteChunk updated;
                                if (status.ok()) {
                                    status = Impl::parse_chunk(response->chunk(), &updated);
                                }
                                if (status.ok() &&
                                    (updated.layout.chunk_id != id || updated.owner_epoch != epoch ||
                                     updated.layout.acknowledged_bytes != acknowledged || !updated.layout.sealed)) {
                                    status = Status::corruption(
                                        "ChunkDB seal response does not match the exact sealed boundary");
                                }
                                if (status.ok()) {
                                    updated.valid_until_ms = UINT64_MAX;
                                    owner->cache(std::move(updated));
                                }
                            }
                            completion.complete(std::move(status));
                        }
                        catch (const std::bad_alloc &) {
                            completion.complete(Status::resource_exhausted());
                        }
                        catch (...) {
                            completion.complete(Status::internal_error());
                        }
                    },
                    false, [completion] { return completion.stop_requested(); });
            }
            catch (const std::bad_alloc &) {
                completion.complete(Status::resource_exhausted());
            }
            catch (...) {
                completion.complete(Status::internal_error());
            }
        },
        [completion] { return completion.stop_requested(); });
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
} // namespace crowdb::tree::detail
