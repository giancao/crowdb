// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_append_target.h"

#include <algorithm>
#include <ranges>
#include <vector>

namespace crowdb::tree::detail
{
namespace
{
uint64_t steps(uint64_t bytes) noexcept
{
    return ((bytes + kChunkAppendStepBytes - 1) / kChunkAppendStepBytes) * kChunkAppendStepBytes;
}
} // namespace

ChunkAppendPlace ChunkAppendTargets::place(size_t pipe, PagePurpose purpose, uint64_t bytes, ChunkId fresh,
                                           uint64_t max_chunk_bytes) const
{
    const auto       current = open_[slot(pipe, purpose)].load(std::memory_order_acquire);
    ChunkAppendPlace place;
    if (current && !current->broken && bytes <= max_chunk_bytes && current->written <= max_chunk_bytes - bytes) {
        place.chunk = current->chunk;
        place.base  = current->written;
        if (current->written + bytes > current->capacity) {
            place.grow       = steps(current->written + bytes - current->capacity);
            place.fence_from = current->capacity;
        }
        return place;
    }
    place.chunk    = fresh;
    place.allocate = steps(bytes);
    return place;
}

void ChunkAppendTargets::install(Slot &target, const ChunkAppendPlace &place, Open next)
{
    auto current = target.load(std::memory_order_acquire);
    for (;;) {
        const bool same = current && current->chunk == place.chunk;
        if (same) {
            // The batch went behind the previous one: the strips asked for so
            // far and the cursor carry over.
            next.capacity  = current->capacity + place.grow;
            next.confirmed = current->confirmed;
        }
        if (!target.compare_exchange_weak(current, std::make_shared<const Open>(next), std::memory_order_release,
                                          std::memory_order_acquire)) {
            continue;
        }
        if (!same && current) {
            auto ended     = *current;
            ended.replaced = true;
            auto head      = replaced_.load(std::memory_order_acquire);
            for (;;) {
                auto node = std::make_shared<const Replaced>(Replaced{.chunk = ended, .next = head});
                if (replaced_.compare_exchange_weak(head, std::move(node), std::memory_order_release,
                                                    std::memory_order_acquire)) {
                    break;
                }
            }
        }
        return;
    }
}

void ChunkAppendTargets::written(size_t pipe, PagePurpose purpose, const ChunkAppendPlace &place, uint64_t bytes)
{
    install(open_[slot(pipe, purpose)], place,
            {.chunk = place.chunk, .capacity = place.allocate, .written = place.base + bytes});
}

void ChunkAppendTargets::failed(size_t pipe, PagePurpose purpose, const ChunkAppendPlace &place)
{
    // What was written before this batch stays; the batch itself may be
    // partly on disk, so nothing is appended behind it.
    install(open_[slot(pipe, purpose)], place,
            {.chunk = place.chunk, .capacity = place.allocate, .written = place.base, .broken = true});
}

template <class Edit> void ChunkAppendTargets::edit_replaced(ChunkId chunk, Edit edit)
{
    auto head = replaced_.load(std::memory_order_acquire);
    for (;;) {
        std::vector<Open> kept;
        bool              changed = false;
        for (const auto *node = head.get(); node != nullptr; node = node->next.get()) {
            auto entry = node->chunk;
            if (entry.chunk != chunk) {
                kept.push_back(entry);
                continue;
            }
            const auto before = entry;
            if (edit(entry)) {
                changed = changed || entry.confirmed != before.confirmed;
                kept.push_back(entry);
            }
            else {
                changed = true;
            }
        }
        if (!changed) {
            return;
        }
        // Rebuilt oldest first, so the order of the list is kept.
        std::shared_ptr<const Replaced> rebuilt;
        for (const auto &entry : std::views::reverse(kept)) {
            rebuilt = std::make_shared<const Replaced>(Replaced{.chunk = entry, .next = std::move(rebuilt)});
        }
        if (replaced_.compare_exchange_weak(head, std::move(rebuilt), std::memory_order_release,
                                            std::memory_order_acquire)) {
            return;
        }
    }
}

void ChunkAppendTargets::confirmed(ChunkId chunk, uint64_t cursor)
{
    for (auto &target : open_) {
        auto current = target.load(std::memory_order_acquire);
        while (current && current->chunk == chunk && current->confirmed < cursor) {
            auto next      = *current;
            next.confirmed = cursor;
            if (target.compare_exchange_weak(current, std::make_shared<const Open>(next), std::memory_order_release,
                                             std::memory_order_acquire)) {
                break;
            }
        }
    }
    edit_replaced(chunk, [cursor](Open &entry) {
        entry.confirmed = std::max(entry.confirmed, cursor);
        return true;
    });
}

void ChunkAppendTargets::closed(ChunkId chunk)
{
    for (auto &target : open_) {
        auto current = target.load(std::memory_order_acquire);
        while (current && current->chunk == chunk) {
            if (target.compare_exchange_weak(current, {}, std::memory_order_release, std::memory_order_acquire)) {
                break;
            }
        }
    }
    edit_replaced(chunk, [](Open & /*entry*/) { return false; });
}

size_t ChunkAppendTargets::pending(Pending which, std::span<Open> out) const
{
    size_t     count = 0;
    const auto wants = [which](const Open &chunk) {
        return which == Pending::kAll || (which == Pending::kReplaced && chunk.replaced) ||
               (which == Pending::kUnconfirmed && chunk.confirmed < chunk.written);
    };
    for (const auto &target : open_) {
        const auto current = target.load(std::memory_order_acquire);
        if (current && wants(*current) && count < out.size()) {
            out[count++] = *current;
        }
    }
    const auto head = replaced_.load(std::memory_order_acquire);
    for (const auto *node = head.get(); node != nullptr && count < out.size(); node = node->next.get()) {
        if (wants(node->chunk)) {
            out[count++] = node->chunk;
        }
    }
    return count;
}
} // namespace crowdb::tree::detail
