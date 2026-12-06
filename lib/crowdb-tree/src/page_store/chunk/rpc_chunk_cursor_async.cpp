// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "rpc_chunk_transport_internal.h"

namespace crowdb::tree::detail
{
namespace
{
constexpr uint32_t kRenewalRetries = 3;
} // namespace

struct RpcChunkTransport::Impl::Renewal : std::enable_shared_from_this<Renewal>
{
    std::shared_ptr<const Impl> owner;
    ChunkId                     id;
    uint32_t                    retries = 0;

    void finish(bool granted) noexcept
    {
        if (!granted) {
            owner->fence_liveness(id);
        }
        std::scoped_lock lock(owner->renewal_mutex);
        owner->pending_renewals.erase({id.high, id.low});
    }

    void send(const RemoteChunk &chunk) noexcept
    try {
        if (chunk.layout.sealed || chunk.replaced) {
            // A changed placement ends appends. Its still-live owner may seal its last complete batch.
            finish(true);
            return;
        }
        if (chunk.self_fence_deadline_ms == 0 || chunk.lease_expired()) {
            finish(false);
            return;
        }
        using namespace crowdb::chunkdb::proto;
        const auto                     request_id = owner->next_request_id();
        const FBInt128                 wire_id(id.high, id.low);
        flatbuffers::FlatBufferBuilder builder;
        builder.Finish(CreateFBAdvanceChunkWriteRequest(
            builder, request_id, monotonic_nanos(), &wire_id, chunk.owner_epoch, chunk.modify_ts,
            chunk.layout.acknowledged_bytes, UINT32_MAX, owner->options.writer_lease_ms));
        const auto sent = monotonic_millis();
        owner->submit_chunkdb<FBAdvanceChunkWriteResponse>(
            id, request_id, crowdb::rpc::proto::FBMsgType_EAdvanceChunkWriteRequest,
            {builder.GetBufferPointer(), builder.GetSize()}, {},
            [self = shared_from_this(), chunk, sent](Status status, RpcResult reply) {
                self->replied(std::move(status), std::move(reply), chunk, sent);
            });
    }
    catch (...) {
        finish(false);
    }

    void replied(Status status, RpcResult reply, const RemoteChunk &original, uint64_t sent) noexcept
    try {
        using namespace crowdb::chunkdb::proto;
        if (original.lease_expired()) {
            finish(false);
            return;
        }
        const auto *response = status.ok() ? verified_response<FBAdvanceChunkWriteResponse>(reply.control) : nullptr;
        if (response == nullptr || !chunkdb_status(response->ret_code(), response->error_msg()).ok()) {
            if (retries++ >= kRenewalRetries) {
                finish(false);
                return;
            }
            owner->submit_query_remote(id, {}, [self = shared_from_this(), original](Status result, RemoteChunk fresh) {
                if (!result.ok() || fresh.owner_epoch != original.owner_epoch || original.lease_expired()) {
                    self->finish(false);
                    return;
                }
                self->send(fresh);
            });
            return;
        }
        RemoteChunk updated;
        if (!parse_chunk(response->chunk(), &updated).ok() || updated.layout.chunk_id != id ||
            updated.owner_epoch != original.owner_epoch || updated.layout.sealed ||
            updated.layout.acknowledged_bytes < original.layout.acknowledged_bytes) {
            finish(false);
            return;
        }
        updated.apply_grant(sent, response->writer_lease_remaining_ms(), owner->options.writer_lease_ms);
        if (original.lease_expired() || updated.lease_expired()) {
            finish(false);
            return;
        }
        owner->cache(std::move(updated));
        finish(true);
    }
    catch (...) {
        finish(false);
    }
};

void RpcChunkTransport::Impl::renew_liveness(ChunkId id) const
{
    RemoteChunk chunk;
    if (!cached(id, &chunk)) {
        return;
    }
    auto state   = std::make_shared<Renewal>();
    state->owner = shared_from_this();
    state->id    = id;
    {
        std::scoped_lock lock(renewal_mutex);
        if (!pending_renewals.emplace(id.high, id.low).second) {
            return;
        }
    }
    state->send(chunk);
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
                if (remote.lease_expired()) {
                    completion.complete(Status::unavailable("tree chunk lease expired before seal"));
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
