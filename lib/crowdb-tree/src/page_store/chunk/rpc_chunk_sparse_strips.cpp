// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "rpc_chunk_sparse_strips.h"

#include "chunk_purpose.h"

#include <algorithm>
#include <bit>

namespace crowdb::tree::detail
{
using namespace crowdb::chunkdb::proto;

namespace
{
ChunkByteRange logical_range(const FBChunkStrip &strip)
{
    return {.offset = uint64_t{strip.chunk_offset()} * 1024, .length = uint64_t{strip.capacity()} * 1024};
}

std::optional<uint64_t> live_bytes(const FBChunkStrip &strip, uint64_t capacity, uint32_t unit)
{
    const auto *bits = strip.usage_bitmap();
    if (unit != kChunkBitmapUnitBytes || capacity == 0 || capacity % unit != 0 || bits == nullptr) {
        return std::nullopt;
    }
    const auto units = capacity / unit;
    if (bits->size() != (units + 7) / 8 || (units % 8 != 0 && (bits->Get(bits->size() - 1) >> (units % 8)) != 0)) {
        return std::nullopt;
    }
    uint64_t live = 0;
    for (auto byte : *bits) {
        live += std::popcount(byte);
    }
    return live * unit;
}
} // namespace

void observe_sparse_page_strips(SparsePageStrips &candidates, ChunkId id, const FBChunk *chunk,
                                std::span<const FBChunkRange> cleared, uint64_t now_ms) noexcept
try {
    if (chunk_purpose(id) != PagePurpose::kBtreePage || candidates.options.candidate_limit == 0) {
        return;
    }
    if (chunk == nullptr || chunk->state() == FBChunkState_Deleted || chunk->strips() == nullptr) {
        candidates.update({}, [id](const auto &s) { return s.chunk == id; });
        return;
    }
    const auto                                                                &policy = candidates.options;
    std::vector<const FBChunkStrip *, MetadataAllocator<const FBChunkStrip *>> window{
        MetadataAllocator<const FBChunkStrip *>(candidates.budget)};
    const auto older = [](const auto *a, const auto *b) {
        return std::pair{a->create_ts_ms(), a->chunk_offset()} < std::pair{b->create_ts_ms(), b->chunk_offset()};
    };
    for (const auto *strip : *chunk->strips()) {
        const auto range = logical_range(*strip);
        const auto end   = range.offset + range.length;
        const bool closed =
            chunk->state() == FBChunkState_Sealed ||
            (chunk->state() == FBChunkState_Active && chunk->closed_strip_sequence() != UINT32_MAX &&
             strip->strip_sequence() <= chunk->closed_strip_sequence() && end <= chunk->acknowledged_cursor());
        if (!closed || policy.reply_limit == 0 || !std::ranges::any_of(cleared, [&](const auto &r) {
                return r.offset() < end && uint64_t{r.offset()} + r.size() > range.offset;
            })) {
            continue;
        }
        if (window.size() == policy.reply_limit) {
            if (!older(strip, window.back())) {
                continue;
            }
            window.pop_back();
        }
        window.insert(std::lower_bound(window.begin(), window.end(), strip, older), strip);
    }
    ChunkStripExclusions selected(candidates.budget);
    for (const auto *strip : window) {
        const auto born = strip->create_ts_ms();
        if (born == 0) {
            continue;
        }
        if (born > now_ms || now_ms - born < policy.min_age_ms) {
            break;
        }
        const auto range = logical_range(*strip);
        const auto live  = live_bytes(*strip, range.length, chunk->bitmap_unit_bytes());
        if (!live || *live == 0) {
            continue;
        }
        if (*live * 100 >= range.length * policy.density_percent) {
            break;
        }
        selected.ranges.push_back({.chunk = id, .range = range, .created_ms = born});
    }
    candidates.update(selected.ranges, [&](const auto &s) {
        if (s.chunk != id) {
            return false;
        }
        return std::ranges::none_of(*chunk->strips(), [&](const auto *strip) {
            return logical_range(*strip) == s.range && strip->create_ts_ms() == s.created_ms;
        });
    });
}
catch (const std::bad_alloc &) {
    // A range deletion already succeeded. Candidate discovery is best effort.
    return;
}
} // namespace crowdb::tree::detail
