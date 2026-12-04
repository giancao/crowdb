// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "chunk_transport.h"

#include "chunk_purpose.h"

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>

namespace crowdb::tree::detail
{
uint64_t MemoryChunkTransport::Chunk::written_units() const noexcept
{
    // What the writer wrote counts whether or not the record was brought up to it.
    return (std::max(layout.acknowledged_bytes, written) + kChunkBitmapUnitBytes - 1) / kChunkBitmapUnitBytes;
}

uint64_t MemoryChunkTransport::Chunk::live_units() const noexcept
{
    const auto gone =
        static_cast<uint64_t>(std::count_if(cleared.begin(), cleared.end(), [](uint8_t unit) { return unit != 0; }));
    return written_units() - std::min(written_units(), gone);
}

void MemoryChunkTransport::Chunk::delete_when_empty()
{
    if (!layout.sealed || written_units() == 0 || live_units() != 0) {
        return;
    }
    deleted                 = true;
    layout.logical_capacity = 0;
    for (auto &mirror : mirrors) {
        mirror = {};
    }
}

const MemoryChunkTransport::Chunk *MemoryChunkTransport::find(const Chunks &chunks, ChunkId chunk_id) const noexcept
{
    const auto found = std::find_if(chunks.begin(), chunks.end(),
                                    [chunk_id](const Chunk &chunk) { return chunk.layout.chunk_id == chunk_id; });
    return found == chunks.end() ? nullptr : &*found;
}

template <typename Mutation> Status MemoryChunkTransport::mutate(ChunkId chunk_id, Mutation mutation)
{
    if (unavailable_.load(std::memory_order_acquire)) {
        return Status::unavailable("chunk transport is unavailable");
    }
    auto current = chunks_.load(std::memory_order_acquire);
    for (;;) {
        if (current == nullptr) {
            return Status::unavailable("chunk does not exist");
        }
        auto next  = std::make_shared<Chunks>(*current);
        auto found = std::find_if(next->begin(), next->end(),
                                  [chunk_id](const Chunk &chunk) { return chunk.layout.chunk_id == chunk_id; });
        if (found == next->end()) {
            return Status::unavailable("chunk does not exist");
        }
        Status status = mutation(*found);
        if (!status.ok()) {
            return status;
        }
        if (chunks_.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
            return Status::Ok();
        }
    }
}

Status MemoryChunkTransport::allocate_mirror_chunk(uint64_t logical_capacity, uint64_t owner_epoch, ChunkId *chunk_id,
                                                   PagePurpose purpose)
{
    if (logical_capacity == 0 || chunk_id == nullptr || !valid_page_purpose(purpose)) {
        return Status::invalid_argument("chunk allocation arguments are invalid");
    }
    if (unavailable_.load(std::memory_order_acquire)) {
        return Status::unavailable("chunk transport is unavailable");
    }
    const ChunkId allocated(static_cast<uint64_t>(purpose) << 56U,
                            next_chunk_id_.fetch_add(1, std::memory_order_relaxed));
    auto          current = chunks_.load(std::memory_order_acquire);
    for (;;) {
        auto next = current == nullptr ? std::make_shared<Chunks>() : std::make_shared<Chunks>(*current);
        next->push_back({
            .layout      = {.chunk_id = allocated, .logical_capacity = logical_capacity},
            .owner_epoch = owner_epoch,
            .mirrors     = {},
            .cleared     = {},
            .deleted     = false,
            .written     = 0
        });
        if (chunks_.compare_exchange_weak(current, next, std::memory_order_release, std::memory_order_acquire)) {
            *chunk_id = allocated;
            return Status::Ok();
        }
    }
}

Status MemoryChunkTransport::write_mirror(ChunkId chunk_id, uint32_t mirror_index, uint64_t offset, const uint8_t *data,
                                          size_t length)
{
    if (mirror_index >= kMaxMirrorCopies || (data == nullptr && length != 0) ||
        offset > std::numeric_limits<size_t>::max() || length > std::numeric_limits<size_t>::max() - offset) {
        return Status::invalid_argument("chunk mirror write arguments are invalid");
    }
    return mutate(chunk_id, [mirror_index, offset, data, length](Chunk &chunk) {
        if (chunk.deleted) {
            return Status::unavailable("chunk is deleted");
        }
        if (chunk.layout.sealed) {
            return Status::invalid_argument("sealed chunk cannot be written");
        }
        const size_t end = static_cast<size_t>(offset) + length;
        if (end > chunk.layout.logical_capacity) {
            return Status::resource_exhausted("chunk mirror write exceeds capacity");
        }
        auto &mirror = chunk.mirrors[mirror_index];
        if (end > mirror.size()) {
            mirror.resize(end, 0);
        }
        if (length != 0) {
            std::memcpy(mirror.data() + offset, data, length);
        }
        return Status::Ok();
    });
}

Status MemoryChunkTransport::advance_write(ChunkId chunk_id, uint64_t expected_bytes, uint64_t acknowledged_bytes)
{
    return mutate(chunk_id, [expected_bytes, acknowledged_bytes](Chunk &chunk) {
        if (chunk.deleted) {
            return Status::unavailable("chunk is deleted");
        }
        if (acknowledged_bytes < expected_bytes) {
            return Status::invalid_argument("chunk acknowledged cursor is invalid");
        }
        // Already there, by an earlier advance or by the seal.
        if (chunk.layout.acknowledged_bytes >= acknowledged_bytes) {
            return Status::Ok();
        }
        if (chunk.layout.sealed) {
            return Status::unavailable("chunk was sealed below the cursor asked for");
        }
        if (acknowledged_bytes > chunk.layout.logical_capacity) {
            return Status::invalid_argument("chunk acknowledged cursor is invalid");
        }
        chunk.layout.acknowledged_bytes = acknowledged_bytes;
        return Status::Ok();
    });
}

Status MemoryChunkTransport::read_mirror(ChunkId chunk_id, uint32_t mirror_index, uint64_t offset, uint8_t *data,
                                         size_t length) const
{
    if (unavailable_.load(std::memory_order_acquire)) {
        return Status::unavailable("chunk transport is unavailable");
    }
    if (mirror_index >= kMaxMirrorCopies || (data == nullptr && length != 0)) {
        return Status::invalid_argument("chunk mirror read arguments are invalid");
    }
    auto chunks = chunks_.load(std::memory_order_acquire);
    if (chunks == nullptr) {
        return Status::unavailable("chunk does not exist");
    }
    const auto found = std::find_if(chunks->begin(), chunks->end(),
                                    [chunk_id](const Chunk &chunk) { return chunk.layout.chunk_id == chunk_id; });
    // The writer's own record of what it wrote counts before the cursor does.
    const uint64_t readable = found == chunks->end() ? 0 : std::max(found->layout.acknowledged_bytes, found->written);
    if (found == chunks->end() || found->deleted || offset > readable || length > readable - offset ||
        offset > found->mirrors[mirror_index].size() || length > found->mirrors[mirror_index].size() - offset) {
        return Status::unavailable("chunk mirror range is not acknowledged");
    }
    if (length != 0) {
        std::memcpy(data, found->mirrors[mirror_index].data() + offset, length);
    }
    return Status::Ok();
}

Status MemoryChunkTransport::query_chunk(ChunkId chunk_id, ChunkLayout *layout) const
{
    if (layout == nullptr) {
        return Status::invalid_argument("chunk layout output is null");
    }
    if (unavailable_.load(std::memory_order_acquire)) {
        return Status::unavailable("chunk transport is unavailable");
    }
    auto chunks = chunks_.load(std::memory_order_acquire);
    if (chunks == nullptr) {
        return Status::unavailable("chunk does not exist");
    }
    const auto found = std::find_if(chunks->begin(), chunks->end(),
                                    [chunk_id](const Chunk &chunk) { return chunk.layout.chunk_id == chunk_id; });
    if (found == chunks->end()) {
        return Status::unavailable("chunk does not exist");
    }
    if (found->deleted) {
        return Status::unavailable("chunk is deleted");
    }
    *layout = found->layout;
    return Status::Ok();
}

Status MemoryChunkTransport::seal_chunk(ChunkId chunk_id, uint64_t owner_epoch, uint64_t acknowledged_bytes)
{
    return mutate(chunk_id, [owner_epoch, acknowledged_bytes](Chunk &chunk) {
        if (chunk.deleted || chunk.owner_epoch != owner_epoch || acknowledged_bytes > chunk.layout.logical_capacity) {
            return Status::unavailable("chunk seal is fenced by owner epoch or capacity");
        }
        // The owner seals where it wrote; the recorded length may be behind.
        chunk.layout.acknowledged_bytes = std::max(chunk.layout.acknowledged_bytes, acknowledged_bytes);
        chunk.layout.sealed             = true;
        // A seal also reclaims what range deletions emptied while it was open.
        chunk.delete_when_empty();
        return Status::Ok();
    });
}

Status MemoryChunkTransport::delete_chunk_ranges(ChunkId chunk_id, std::span<const ChunkByteRange> ranges,
                                                 bool *chunk_deleted)
{
    if (chunk_deleted != nullptr) {
        *chunk_deleted = false;
    }
    if (ranges.empty() || ranges.size() > kMaxChunkRangesPerDelete) {
        return Status::invalid_argument("chunk range deletion needs between one range and the limit");
    }
    if (unavailable_.load(std::memory_order_acquire)) {
        return Status::unavailable("chunk transport is unavailable");
    }
    if (const auto chunks = chunks_.load(std::memory_order_acquire);
        chunks == nullptr || find(*chunks, chunk_id) == nullptr) {
        // No chunk of this identity holds anything to mark.
        if (chunk_deleted != nullptr) {
            *chunk_deleted = true;
        }
        return Status::Ok();
    }
    return mutate(chunk_id, [ranges, chunk_deleted](Chunk &chunk) {
        if (chunk.deleted) {
            if (chunk_deleted != nullptr) {
                *chunk_deleted = true;
            }
            return Status::Ok();
        }
        const uint64_t unit = kChunkBitmapUnitBytes;
        // The writer's position goes along with the request, as it does over
        // RPC: the record of an open chunk is brought up to it first.
        if (!chunk.layout.sealed) {
            chunk.layout.acknowledged_bytes = std::max(chunk.layout.acknowledged_bytes, chunk.written);
        }
        // Every range is checked before any unit changes.
        for (const auto &range : ranges) {
            if (range.length == 0 || range.offset % unit != 0 || range.length > UINT64_MAX - range.offset) {
                return Status::invalid_argument("chunk range is empty or off a bitmap unit boundary");
            }
            if ((range.offset + range.length + unit - 1) / unit > chunk.written_units()) {
                return Status::unavailable("chunk range is not acknowledged");
            }
        }
        chunk.cleared.resize(chunk.written_units(), 0);
        for (const auto &range : ranges) {
            const auto first = range.offset / unit;
            const auto last  = (range.offset + range.length + unit - 1) / unit;
            std::fill(chunk.cleared.begin() + static_cast<std::ptrdiff_t>(first),
                      chunk.cleared.begin() + static_cast<std::ptrdiff_t>(last), uint8_t{1});
        }
        chunk.delete_when_empty();
        if (chunk_deleted != nullptr) {
            *chunk_deleted = chunk.deleted;
        }
        return Status::Ok();
    });
}

Status MemoryChunkTransport::append_strips(ChunkId chunk_id, uint64_t bytes)
{
    if (bytes == 0) {
        return Status::invalid_argument("chunk append needs a size");
    }
    return mutate(chunk_id, [bytes](Chunk &chunk) {
        const uint64_t unit  = kChunkBitmapUnitBytes;
        const uint64_t added = ((bytes + unit - 1) / unit) * unit;
        if (chunk.deleted || chunk.layout.sealed) {
            return Status::unavailable("only an open chunk grows");
        }
        if (added > UINT64_MAX - chunk.layout.logical_capacity) {
            return Status::resource_exhausted("chunk append exceeds capacity");
        }
        chunk.layout.logical_capacity += added;
        return Status::Ok();
    });
}

Status MemoryChunkTransport::record_written(ChunkId chunk_id, uint64_t boundary)
{
    return mutate(chunk_id, [boundary](Chunk &chunk) {
        if (chunk.deleted || chunk.layout.sealed) {
            return Status::unavailable("only an open chunk is written");
        }
        if (boundary > chunk.layout.logical_capacity) {
            return Status::invalid_argument("written boundary exceeds the chunk");
        }
        chunk.written = std::max(chunk.written, boundary);
        return Status::Ok();
    });
}

uint64_t MemoryChunkTransport::live_units(ChunkId chunk_id) const
{
    const auto  chunks = chunks_.load(std::memory_order_acquire);
    const auto *chunk  = chunks == nullptr ? nullptr : find(*chunks, chunk_id);
    return chunk == nullptr || chunk->deleted ? 0 : chunk->live_units();
}

bool MemoryChunkTransport::deleted(ChunkId chunk_id) const
{
    const auto  chunks = chunks_.load(std::memory_order_acquire);
    const auto *chunk  = chunks == nullptr ? nullptr : find(*chunks, chunk_id);
    return chunk != nullptr && chunk->deleted;
}

void MemoryChunkTransport::corrupt_mirror(ChunkId chunk_id, uint32_t mirror_index, uint64_t offset)
{
    if (mirror_index >= kMaxMirrorCopies) {
        return;
    }
    static_cast<void>(mutate(chunk_id, [mirror_index, offset](Chunk &chunk) {
        if (offset < chunk.mirrors[mirror_index].size()) {
            chunk.mirrors[mirror_index][offset] ^= 0xffU;
        }
        return Status::Ok();
    }));
}

} // namespace crowdb::tree::detail
