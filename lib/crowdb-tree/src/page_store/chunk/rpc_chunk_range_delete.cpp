// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "rpc_chunk_sparse_strips.h"
#include "rpc_chunk_transport_internal.h"

#include <algorithm>

namespace crowdb::tree::detail
{
namespace
{
// ChunkDB takes a range as two 32-bit byte counts.
bool wire_ranges(std::span<const ChunkByteRange> ranges, std::vector<crowdb::chunkdb::proto::FBChunkRange> *out)
{
    const auto fits = [](const ChunkByteRange &range) {
        return range.length != 0 && range.offset <= UINT32_MAX && range.length <= UINT32_MAX;
    };
    if (ranges.empty() || ranges.size() > kMaxChunkRangesPerDelete || !std::ranges::all_of(ranges, fits)) {
        return false;
    }
    out->reserve(ranges.size());
    for (const auto &range : ranges) {
        out->emplace_back(static_cast<uint32_t>(range.offset), static_cast<uint32_t>(range.length));
    }
    return true;
}
} // namespace

void RpcChunkTransport::submit_delete_chunk_ranges(ChunkId id, std::span<const ChunkByteRange> ranges,
                                                   ChunkRangeDeletion       result_observation,
                                                   ChunkTransportCompletion completion)
try {
    auto *chunk_deleted = result_observation.chunk_deleted;
    if (chunk_deleted != nullptr) {
        *chunk_deleted = false;
    }
    using namespace crowdb::chunkdb::proto;
    std::vector<FBChunkRange> wire;
    if (!valid() || id.empty() || !valid_page_purpose(chunk_purpose(id)) || !wire_ranges(ranges, &wire)) {
        completion.complete(Status::invalid_argument());
        return;
    }
    const auto                     request_id = impl_->next_request_id();
    const FBInt128                 wire_id(id.high, id.low);
    flatbuffers::FlatBufferBuilder builder;
    const auto                     wire_ranges_offset = builder.CreateVectorOfStructs(wire);
    // No layout precondition: the ranges name bytes no root lists any more,
    // whatever the chunk's strips look like by now.
    // ChunkDB's record of a chunk this writer has open is behind what the
    // writer wrote: nothing brings it up when a root is published. This
    // request updates the record anyway, so it carries the position along.
    uint64_t          written = 0;
    Impl::RemoteChunk open;
    if (impl_->cached(id, &open) && !open.layout.sealed && open.self_fence_deadline_ms != 0) {
        written = open.written_bytes;
    }
    builder.Finish(CreateFBDeleteChunkRangeRequest(builder, request_id, monotonic_nanos(), &wire_id, wire_ranges_offset,
                                                   0, written));
    impl_->submit_chunkdb<FBDeleteChunkRangeResponse>(
        id, request_id, crowdb::rpc::proto::FBMsgType_EDeleteChunkRangeRequest,
        {builder.GetBufferPointer(), builder.GetSize()}, completion.allocations,
        [owner = impl_, id, chunk_deleted, completion, candidates = result_observation.candidates,
         cleared = std::move(wire)](Status status, RpcResult result) {
            try {
                if (status.ok()) {
                    const auto *response = verified_response<FBDeleteChunkRangeResponse>(result.control);
                    status = response == nullptr ? Status::corruption("ChunkDB range deletion response is malformed")
                                                 : chunkdb_status(response->ret_code(), response->error_msg());
                    if (status.code() == Code::kNotFound) {
                        // No chunk of this identity holds anything to mark.
                        owner->forget(id);
                        if (candidates) {
                            observe_sparse_page_strips(*candidates, id, nullptr, {}, 0);
                        }
                        status = Status::Ok();
                        if (chunk_deleted != nullptr) {
                            *chunk_deleted = true;
                        }
                    }
                    else if (status.ok()) {
                        status = Impl::range_deletion_applied(*owner, id, response->chunk(), chunk_deleted);
                        if (status.ok() && candidates) {
                            observe_sparse_page_strips(*candidates, id, response->chunk(), cleared, wall_time_ms());
                        }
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
} // namespace crowdb::tree::detail
