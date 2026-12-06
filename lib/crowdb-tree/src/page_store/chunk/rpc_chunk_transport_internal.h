// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "chunk_c_api_internal.h"
#include "chunk_purpose.h"
#include "chunkdb_generated.h"
#include "crowdb-rpc/c_api.h"
#include "diskio_generated.h"
#include "msg_type_generated.h"
#include "rpc_chunk_allocation.h"
#include "rpc_chunk_result.h"
#include "rpc_chunk_route.h"
#include "rpc_chunk_transport.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <set>
#include <string>
#include <utility>
#include <vector>

namespace crowdb::tree::detail
{
namespace rpc_chunk_detail
{

using crowdb::chunkdb::proto::FBChunk;
using crowdb::chunkdb::proto::FBChunkdbRetCode;
using crowdb::chunkdb::proto::FBChunkdbRetCode_Success;
using crowdb::chunkdb::proto::FBChunkState_Sealed;
using crowdb::chunkdb::proto::FBStripType_Mirror;
using crowdb::rpc::proto::FBInt128;

inline uint64_t monotonic_nanos()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
        .count();
}

inline uint64_t wall_time_ms()
{
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count());
}

inline uint64_t monotonic_millis()
{
    return monotonic_nanos() / 1'000'000;
}

inline constexpr uint64_t kDefaultWriterLeaseMs = 15U * 60U * 1000U;

template <typename Response> const Response *verified_response(crowdb_rpc_buffer_t buffer)
{
    if (buffer == nullptr) {
        return nullptr;
    }
    const auto           *bytes  = crowdb_rpc_buffer_data(buffer);
    const auto            length = crowdb_rpc_buffer_len(buffer);
    flatbuffers::Verifier verifier(bytes, length);
    return verifier.VerifyBuffer<Response>(nullptr) ? flatbuffers::GetRoot<Response>(bytes) : nullptr;
}

inline Status chunkdb_status(FBChunkdbRetCode code, const flatbuffers::String *error)
{
    using namespace crowdb::chunkdb::proto;
    const std::string message = error == nullptr || error->empty() ? "tree chunk request failed" : error->str();
    switch (code) {
    case FBChunkdbRetCode_Success:
        return Status::Ok();
    case crowdb::chunkdb::proto::FBChunkdbRetCode_NotFound:
        return Status::not_found(message);
    case FBChunkdbRetCode_InvalidArgument:
    case FBChunkdbRetCode_FailedPrecondition:
    case FBChunkdbRetCode_StripIndexOutOfRange:
        return Status::invalid_argument("ChunkDB rejected the tree chunk request: " + message);
    case FBChunkdbRetCode_Unavailable:
    case FBChunkdbRetCode_NotMyRange:
    case FBChunkdbRetCode_Aborted:
        return Status::unavailable("ChunkDB could not complete the tree chunk request: " + message);
    default:
        return Status::internal_error("ChunkDB returned an unexpected tree chunk result: " + message);
    }
}

inline Status diskio_status(crowdb::diskio::proto::FBDiskIoRetCode code)
{
    using namespace crowdb::diskio::proto;
    switch (code) {
    case FBDiskIoRetCode_Success:
        return Status::Ok();
    case FBDiskIoRetCode_InvalidAlignment:
        return Status::invalid_argument("DiskIO rejected tree page alignment");
    case FBDiskIoRetCode_ConnectionError:
    case FBDiskIoRetCode_DiskNotExist:
    case FBDiskIoRetCode_ZoneNotExist:
    case FBDiskIoRetCode_OldRequest:
        return Status::unavailable("DiskIO tree page target is unavailable");
    default:
        return Status::internal_error("DiskIO tree page operation failed");
    }
}

} // namespace rpc_chunk_detail

using namespace rpc_chunk_detail;

struct RpcChunkTransport::Impl : std::enable_shared_from_this<Impl>
{
    struct AsyncWrite;
    struct AsyncRead;
    struct AsyncFence;
    struct AsyncAppend;
    struct Renewal;
    struct ChunkdbCall;

    struct Segment
    {
        uint64_t disk_high   = 0;
        uint64_t disk_low    = 0;
        uint64_t unit_offset = 0;
        uint32_t zone_index  = 0;
    };

    struct Strip
    {
        uint64_t             chunk_offset = 0;
        uint64_t             capacity     = 0;
        uint32_t             unit_kb      = 0;
        uint32_t             sequence     = 0;
        std::vector<Segment> mirrors;
    };

    struct RemoteChunk
    {
        ChunkLayout layout;
        uint64_t    owner_epoch            = 0;
        uint64_t    modify_ts              = 0;
        uint64_t    valid_until_ms         = 0;
        uint64_t    self_fence_deadline_ms = 0;

        uint64_t renew_at_ms = 0;

        void apply_grant(uint64_t sent, uint64_t remaining, uint64_t requested) noexcept
        {
            const auto duration    = std::min(remaining, requested);
            self_fence_deadline_ms = sent + duration;
            renew_at_ms            = sent + (duration / 2);
        }

        [[nodiscard]] bool lease_expired() const noexcept
        {
            return self_fence_deadline_ms != 0 && monotonic_millis() >= self_fence_deadline_ms;
        }

        // Local to the writer of an open chunk: every mirror holds the bytes
        // below it. ChunkDB's cursor in `layout` may lag behind.
        uint64_t written_bytes = 0;
        // Local to the writer of an open chunk: ChunkDB moved a strip to other
        // segments. What was written since the last cursor advance is not on
        // them, so the writer neither advances nor writes this chunk again.
        // Only the layout geometry survives retirement of the last physical strip.
        uint64_t           append_strip_bytes = 0;
        uint32_t           append_unit_kb     = 0;
        uint32_t           append_copies      = 0;
        bool               replaced           = false;
        std::vector<Strip> strips;

        // The bytes a read may ask for.
        [[nodiscard]] uint64_t readable_bytes() const noexcept
        {
            return std::max(layout.acknowledged_bytes, written_bytes);
        }

        // Whether `next` keeps every strip it shares with this record on the
        // same segments.
        [[nodiscard]] bool same_placement(const RemoteChunk &next) const noexcept
        {
            const auto same = [](const Segment &a, const Segment &b) {
                return a.disk_high == b.disk_high && a.disk_low == b.disk_low && a.unit_offset == b.unit_offset &&
                       a.zone_index == b.zone_index;
            };
            for (const auto &strip : strips) {
                const auto other = std::find_if(next.strips.begin(), next.strips.end(), [&strip](const Strip &item) {
                    return item.chunk_offset == strip.chunk_offset;
                });
                if (other == next.strips.end()) {
                    continue;
                }
                if (other->capacity != strip.capacity ||
                    !std::equal(strip.mirrors.begin(), strip.mirrors.end(), other->mirrors.begin(),
                                other->mirrors.end(), same)) {
                    return false;
                }
            }
            return true;
        }

        // The last strip that lies wholly below `cursor`; a cursor advance
        // closes the strips up to it. No such strip gives the wire's "none".
    };

    using RemoteChunks   = std::vector<RemoteChunk>;
    using RemoteComplete = std::function<void(Status, RemoteChunk)>;

    explicit Impl(const ct_chunk_rpc_transport_options &configured)
        : chunkdb_routes(configured),
          disk_resolver(configured.disk_resolver),
          options(configured)
    {
        if (configured.disk_routes != nullptr) {
            disk_routes.assign(configured.disk_routes, configured.disk_routes + configured.disk_route_count);
        }
        if (options.writer_lease_ms == 0) {
            options.writer_lease_ms = rpc_chunk_detail::kDefaultWriterLeaseMs;
        }
        options.disk_routes                = nullptr;
        options.disk_route_count           = 0;
        const uint32_t completion_capacity = configured.completion_capacity == 0 ? 256 : configured.completion_capacity;
        const uint64_t timeout_ms          = configured.rpc_timeout_ms == 0 ? 30'000 : configured.rpc_timeout_ms;
        if (configured.chunkdb.client != nullptr) {
            crowdb_rpc_client_set_completion_pool_size(reinterpret_cast<crowdb_rpc_client_t>(configured.chunkdb.client),
                                                       completion_capacity);
            crowdb_rpc_client_start_reaper(reinterpret_cast<crowdb_rpc_client_t>(configured.chunkdb.client),
                                           timeout_ms * 1'000'000, 100'000'000);
        }
        for (const auto &disk : disk_routes) {
            if (disk.route.client != nullptr) {
                crowdb_rpc_client_set_completion_pool_size(reinterpret_cast<crowdb_rpc_client_t>(disk.route.client),
                                                           completion_capacity);
                crowdb_rpc_client_start_reaper(reinterpret_cast<crowdb_rpc_client_t>(disk.route.client),
                                               timeout_ms * 1'000'000, 100'000'000);
            }
        }
    }

    [[nodiscard]] bool valid() const
    {
        return options.mirror_copies <= kMaxMirrorCopies && options.strip_capacity_bytes % 1024 == 0 &&
               chunkdb_routes.valid() && (disk_resolver.valid() || !disk_routes.empty());
    }

    [[nodiscard]] uint64_t next_request_id() const
    {
        return request_ids.fetch_add(1, std::memory_order_relaxed);
    }

    Status resolve_route(const Segment &segment, RpcChunkRouteLease *lease) const
    {
        if (disk_resolver.valid()) {
            return disk_resolver.resolve(ChunkId(segment.disk_high, segment.disk_low), false, lease);
        }
        auto found = std::find_if(disk_routes.begin(), disk_routes.end(), [&segment](const auto &item) {
            return item.disk_id_high == segment.disk_high && item.disk_id_low == segment.disk_low;
        });
        if (found == disk_routes.end() || found->route.client == nullptr || found->route.server == nullptr ||
            found->route.connection == nullptr) {
            return Status::unavailable("DiskIO route is unavailable");
        }
        lease->route = found->route;
        return Status::Ok();
    }

    static Status parse_chunk(const FBChunk *chunk, RemoteChunk *out)
    {
        if (chunk == nullptr || chunk->id() == nullptr) {
            return Status::corruption("ChunkDB returned malformed tree chunk metadata");
        }
        // ChunkDB keeps a Deleted tombstone after releasing the physical
        // strips. Treat that state as an unavailable tree root instead of
        // misclassifying the intentionally empty strips vector as malformed
        // metadata. The owner can then repair or retire the assignment.
        if (chunk->state() == crowdb::chunkdb::proto::FBChunkState_Deleted) {
            return Status::unavailable("tree chunk is deleted");
        }
        RemoteChunk parsed;
        parsed.layout = {
            .chunk_id           = ChunkId(chunk->id()->high(), chunk->id()->low()),
            .logical_capacity   = static_cast<uint64_t>(chunk->capacity()) * 1024,
            .acknowledged_bytes = chunk->acknowledged_cursor(),
            .sealed             = chunk->state() == FBChunkState_Sealed,
        };
        const auto purpose = chunk_purpose(parsed.layout.chunk_id);
        if (!valid_page_purpose(purpose) ||
            static_cast<uint8_t>(chunk->chunk_type()) != static_cast<uint8_t>(purpose)) {
            return Status::corruption("ChunkDB tree chunk purpose mismatch");
        }
        parsed.owner_epoch = chunk->writer_epoch();
        parsed.modify_ts   = chunk->modify_ts();
        if (chunk->strips() == nullptr || chunk->strips()->empty()) {
            const bool retired = chunk->state() == crowdb::chunkdb::proto::FBChunkState_Active &&
                                 chunk->closed_strip_sequence() != UINT32_MAX && parsed.layout.logical_capacity != 0 &&
                                 parsed.layout.acknowledged_bytes == parsed.layout.logical_capacity;
            if (!retired && (!parsed.layout.sealed || parsed.layout.logical_capacity != 0 ||
                             parsed.layout.acknowledged_bytes != 0)) {
                return Status::corruption("ChunkDB tree chunk has no valid physical layout");
            }
            *out = std::move(parsed);
            return Status::Ok();
        }
        for (const auto *wire_strip : *chunk->strips()) {
            Strip strip;
            auto  status = parse_strip(wire_strip, &strip);
            if (!status.ok()) {
                return status;
            }
            parsed.strips.push_back(std::move(strip));
        }
        const auto &first         = parsed.strips.front();
        parsed.append_strip_bytes = first.capacity;
        parsed.append_unit_kb     = first.unit_kb;
        parsed.append_copies      = static_cast<uint32_t>(first.mirrors.size());
        *out                      = std::move(parsed);
        return Status::Ok();
    }

    static Status parse_strip(const crowdb::chunkdb::proto::FBChunkStrip *wire_strip, Strip *out)
    {
        const auto *mirror = wire_strip == nullptr ? nullptr : wire_strip->strip_body_as_FBMirrorStrip();
        if (wire_strip == nullptr || wire_strip->strip_type() != FBStripType_Mirror || mirror == nullptr ||
            mirror->segments() == nullptr || mirror->segments()->empty() || wire_strip->unit_kb() == 0) {
            return Status::corruption("ChunkDB returned a non-mirror tree chunk layout");
        }
        Strip strip{.chunk_offset = static_cast<uint64_t>(wire_strip->chunk_offset()) * 1024,
                    .capacity     = static_cast<uint64_t>(wire_strip->capacity()) * 1024,
                    .unit_kb      = wire_strip->unit_kb(),
                    .sequence     = wire_strip->strip_sequence(),
                    .mirrors      = {}};
        strip.mirrors.reserve(mirror->segments()->size());
        for (size_t index = 0; index < mirror->segments()->size(); ++index) {
            const auto *segment = mirror->segments()->Get(index);
            strip.mirrors.push_back({
                .disk_high   = segment->disk_id().high(),
                .disk_low    = segment->disk_id().low(),
                .unit_offset = segment->unit_offset(),
                .zone_index  = segment->zone_index(),
            });
        }
        *out = std::move(strip);
        return Status::Ok();
    }

    void cache(RemoteChunk chunk) const
    {
        const auto grant_deadline = chunk.self_fence_deadline_ms;
        const auto renew_at       = chunk.renew_at_ms;
        auto       current        = chunks.load(std::memory_order_acquire);
        for (;;) {
            auto next =
                current == nullptr ? std::make_shared<RemoteChunks>() : std::make_shared<RemoteChunks>(*current);
            auto found =
                std::find_if(next->begin(), next->end(), [id = chunk.layout.chunk_id](const RemoteChunk &item) {
                    return item.layout.chunk_id == id;
                });
            if (found == next->end()) {
                next->push_back(chunk);
            }
            else {
                if (chunk.modify_ts < found->modify_ts) {
                    return;
                }
                // Recheck on each CAS attempt. A reply in flight when the
                // writer gave up must never restore local write authority.
                const bool keep_grant        = grant_deadline == 0 || found->lease_expired();
                chunk.self_fence_deadline_ms = keep_grant ? found->self_fence_deadline_ms : grant_deadline;
                chunk.renew_at_ms            = keep_grant ? found->renew_at_ms : renew_at;
                // A record ChunkDB returned for a mutation carries neither a
                // layout validity nor what this writer wrote.
                if (chunk.valid_until_ms == 0) {
                    chunk.valid_until_ms = found->valid_until_ms;
                }
                if (chunk.strips.empty() && !chunk.layout.sealed && chunk.owner_epoch == found->owner_epoch) {
                    chunk.append_strip_bytes = found->append_strip_bytes;
                    chunk.append_unit_kb     = found->append_unit_kb;
                    chunk.append_copies      = found->append_copies;
                }
                chunk.written_bytes = std::max(chunk.written_bytes, found->written_bytes);
                chunk.replaced      = found->replaced || (found->self_fence_deadline_ms != 0 && !found->layout.sealed &&
                                                          !chunk.layout.sealed && !found->same_placement(chunk));
                *found              = chunk;
            }
            if (chunks.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
                if (grant_deadline != 0 && !chunk.layout.sealed && !chunk.lease_expired()) {
                    start_liveness(chunk.layout.chunk_id, chunk.renew_at_ms);
                }
                return;
            }
        }
    }

    // Takes the chunk record a successful range deletion returned. The
    // mutation moved the record's version, and a writer of this chunk
    // advances its cursor from the cached version, so the reply replaces it.
    static Status range_deletion_applied(const Impl &owner, ChunkId id, const FBChunk *chunk, bool *chunk_deleted)
    {
        if (chunk == nullptr || chunk->id() == nullptr || chunk->id()->high() != id.high ||
            chunk->id()->low() != id.low) {
            return Status::corruption("ChunkDB range deletion returned another chunk");
        }
        if (chunk->state() == crowdb::chunkdb::proto::FBChunkState_Deleted) {
            // The ranges emptied its last strip, or it was deleted before.
            owner.forget(id);
            if (chunk_deleted != nullptr) {
                *chunk_deleted = true;
            }
            return Status::Ok();
        }
        RemoteChunk updated;
        RemoteChunk known;
        auto        status = parse_chunk(chunk, &updated);
        if (status.ok() && owner.cached(id, &known)) {
            // The reply grants no layout validity of its own.
            updated.valid_until_ms = known.valid_until_ms;
            owner.cache(std::move(updated));
        }
        return status;
    }

    // Adds the strips an append returned to the cached open chunk. ChunkDB
    // answers a successful append with the new strips and the version it
    // left, not with the whole record. `capacity` receives the chunk's
    // capacity afterwards.
    [[nodiscard]] Status note_appended(ChunkId id, const std::vector<Strip> &added, uint64_t version,
                                       uint64_t *capacity) const
    {
        auto current = chunks.load(std::memory_order_acquire);
        while (current != nullptr) {
            auto next  = std::make_shared<RemoteChunks>(*current);
            auto found = std::find_if(next->begin(), next->end(),
                                      [id](const RemoteChunk &item) { return item.layout.chunk_id == id; });
            if (found == next->end() || found->layout.sealed || found->self_fence_deadline_ms == 0) {
                break;
            }
            if (version < found->modify_ts) {
                *capacity = found->layout.logical_capacity;
                return Status::Ok();
            }
            for (const auto &strip : added) {
                // A newer record that already lists the strip may have arrived first.
                if (std::ranges::none_of(found->strips, [&strip](const Strip &known) {
                        return known.chunk_offset == strip.chunk_offset;
                    })) {
                    found->strips.push_back(strip);
                }
            }
            std::ranges::sort(found->strips, {}, &Strip::chunk_offset);
            for (const auto &strip : found->strips) {
                found->layout.logical_capacity =
                    std::max(found->layout.logical_capacity, strip.chunk_offset + strip.capacity);
            }
            found->modify_ts = std::max(found->modify_ts, version);
            *capacity        = found->layout.logical_capacity;
            if (chunks.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
                return Status::Ok();
            }
        }
        return Status::unavailable("tree chunk is not open for this writer");
    }

    // Raises the written boundary of a cached open chunk.
    [[nodiscard]] Status note_written(ChunkId id, uint64_t boundary) const
    {
        auto current = chunks.load(std::memory_order_acquire);
        while (current != nullptr) {
            auto next  = std::make_shared<RemoteChunks>(*current);
            auto found = std::find_if(next->begin(), next->end(),
                                      [id](const RemoteChunk &item) { return item.layout.chunk_id == id; });
            if (found == next->end() || found->layout.sealed || found->self_fence_deadline_ms == 0 || found->replaced ||
                monotonic_millis() >= found->self_fence_deadline_ms) {
                break;
            }
            if (boundary > found->layout.logical_capacity) {
                return Status::invalid_argument("written boundary exceeds the tree chunk");
            }
            found->written_bytes = std::max(found->written_bytes, boundary);
            if (chunks.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
                return Status::Ok();
            }
        }
        return Status::unavailable("tree chunk is not open for this writer");
    }

    void forget(ChunkId id) const
    {
        auto current = chunks.load(std::memory_order_acquire);
        while (current != nullptr) {
            auto next = std::make_shared<RemoteChunks>(*current);
            std::erase_if(*next, [id](const RemoteChunk &entry) { return entry.layout.chunk_id == id; });
            if (chunks.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
                return;
            }
        }
    }

    [[nodiscard]] bool cached(ChunkId chunk_id, RemoteChunk *out) const
    {
        auto current = chunks.load(std::memory_order_acquire);
        if (current == nullptr) {
            return false;
        }
        auto found = std::find_if(current->begin(), current->end(),
                                  [chunk_id](const RemoteChunk &item) { return item.layout.chunk_id == chunk_id; });
        if (found == current->end()) {
            return false;
        }
        *out = *found;
        return true;
    }

    [[nodiscard]] bool cached_valid(ChunkId chunk_id, RemoteChunk *out) const
    {
        return cached(chunk_id, out) && monotonic_millis() < out->valid_until_ms;
    }

    // The writer gives up its open chunk: its lease could not be renewed.
    void fence_liveness(ChunkId id) const
    {
        auto current = chunks.load(std::memory_order_acquire);
        while (current != nullptr) {
            auto next  = std::make_shared<RemoteChunks>(*current);
            auto found = std::find_if(next->begin(), next->end(),
                                      [id](const RemoteChunk &item) { return item.layout.chunk_id == id; });
            if (found == next->end() || found->layout.sealed || found->self_fence_deadline_ms == 0) {
                return;
            }
            found->self_fence_deadline_ms = monotonic_millis();
            if (chunks.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
                return;
            }
        }
    }

    void                start_liveness(ChunkId chunk, uint64_t due_ms) const noexcept;
    void                stop_liveness() noexcept;
    void                renew_due_liveness() const;
    void                renew_liveness(ChunkId id) const;
    crowdb_rpc_server_t timer_server(ChunkId chunk) const noexcept;
    static void         liveness_ready(void *context, int fired) noexcept;

    void submit_chunkdb(ChunkId chunk, uint64_t request_id, uint16_t message_type, std::span<const uint8_t> control,
                        const std::shared_ptr<AllocationBudget> &metadata, RpcComplete complete, bool read_only,
                        bool (*wrong_owner)(const RpcResult &), std::function<bool()> stopped) const;

    template <typename Response>
    void submit_chunkdb(ChunkId chunk, uint64_t request_id, uint16_t message_type, std::span<const uint8_t> control,
                        const std::shared_ptr<AllocationBudget> &metadata, RpcComplete complete, bool read_only = false,
                        std::function<bool()> stopped = {}) const
    {
        submit_chunkdb(
            chunk, request_id, message_type, control, metadata, std::move(complete), read_only,
            +[](const RpcResult &result) {
                const auto *response = verified_response<Response>(result.control);
                return response != nullptr &&
                       response->ret_code() == crowdb::chunkdb::proto::FBChunkdbRetCode_NotMyRange;
            },
            std::move(stopped));
    }

    void submit_write(RemoteChunk chunk, uint32_t mirror_index, uint64_t offset, const uint8_t *data, size_t length,
                      ChunkTransportCompletion completion, ChunkIoContext context);
    void submit_query_remote(ChunkId chunk, const std::shared_ptr<AllocationBudget> &metadata, RemoteComplete complete,
                             std::function<bool()> stopped = {}) const;

    RpcChunkRouteResolver                           chunkdb_routes;
    RpcChunkRouteResolver                           disk_resolver;
    ct_chunk_rpc_transport_options                  options;
    std::vector<ct_chunk_rpc_disk_route>            disk_routes;
    inline static std::atomic<uint64_t>             request_ids{1};
    mutable AtomicSharedPtr<const RemoteChunks>     chunks;
    mutable std::mutex                              renewal_mutex;
    mutable std::set<std::pair<uint64_t, uint64_t>> pending_renewals;
    mutable std::atomic<bool>                       liveness_stopped{false};
    mutable std::optional<RpcChunkRouteLease>       timer_route;

    struct Wake
    {
        std::shared_ptr<const Impl> owner;
        uint64_t                    due_ms;
    };

    mutable Wake    *scheduled_wake = nullptr;
    mutable uint64_t liveness_timer = 0;
};

} // namespace crowdb::tree::detail
