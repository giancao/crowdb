// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "sparse_page_strips.h"

#include <algorithm>
#include <chrono>
#include <tuple>

namespace crowdb::tree
{
uint64_t SparsePageStrips::now_ms() noexcept
{
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

bool SparsePageStrips::due(uint64_t now) const noexcept
{
    const auto last = last_ms_.load(std::memory_order_acquire);
    return options.interval_ms != 0 && now >= last && now - last >= options.interval_ms &&
           pending_.load(std::memory_order_acquire) != nullptr;
}

SparsePageStrips::Snapshot SparsePageStrips::select(uint64_t now) noexcept
{
    last_ms_.store(now, std::memory_order_release);
    return pending_.load(std::memory_order_acquire);
}

void SparsePageStrips::update(std::span<const Strip> additions, const Remove &remove) noexcept
try {
    if (options.candidate_limit == 0) {
        return;
    }
    const auto older = [](const Strip &a, const Strip &b) {
        return std::tie(a.created_ms, a.chunk.high, a.chunk.low, a.range.offset) <
               std::tie(b.created_ms, b.chunk.high, b.chunk.low, b.range.offset);
    };
    auto current = pending_.load(std::memory_order_acquire);
    for (;;) {
        if (additions.empty() &&
            (!current || std::ranges::none_of(current->ranges, [&](const Strip &s) { return remove(s); }))) {
            return;
        }
        auto next = std::allocate_shared<ChunkStripExclusions>(MetadataAllocator<ChunkStripExclusions>(budget), budget);
        if (current) {
            std::ranges::copy_if(current->ranges, std::back_inserter(next->ranges),
                                 [&](const Strip &s) { return !remove(s); });
        }
        for (const auto &strip : additions) {
            auto      &ranges = next->ranges;
            const auto pos    = std::lower_bound(ranges.begin(), ranges.end(), strip, older);
            if (pos != ranges.end() && *pos == strip) {
                continue;
            }
            if (ranges.size() == options.candidate_limit) {
                if (pos == ranges.end()) {
                    continue;
                }
                const auto at = pos - ranges.begin();
                ranges.pop_back();
                ranges.insert(ranges.begin() + at, strip);
            }
            else {
                ranges.insert(pos, strip);
            }
        }
        if (current && current->ranges == next->ranges) {
            return;
        }
        Snapshot desired = next->ranges.empty() ? nullptr : next;
        if (pending_.compare_exchange_weak(current, desired, std::memory_order_release, std::memory_order_acquire)) {
            return;
        }
    }
}
catch (const std::exception &) {
    // A failed snapshot allocation or predicate leaves the current hints intact.
    return;
}

void SparsePageStrips::completed(const Snapshot &selected) noexcept
{
    if (!selected) {
        return;
    }
    Snapshot current = selected;
    if (!pending_.compare_exchange_weak(current, {}, std::memory_order_release, std::memory_order_acquire)) {
        update({}, [&](const Strip &s) { return std::ranges::find(selected->ranges, s) != selected->ranges.end(); });
    }
}
} // namespace crowdb::tree
