// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "tree_root.h"

namespace crowdb::tree
{
void MappingTable::visit_directory(const Directory &directory, uint64_t prefix, void *context, Visitor visitor)
{
    for (uint64_t i = 0; i < kFanout; ++i) {
        const auto &slot = directory.slots[i];
        if (!slot) {
            continue;
        }
        const auto page_prefix = prefix | (i << directory.shift);
        if (directory.shift > 6) {
            visit_directory(static_cast<const Directory &>(*slot), page_prefix, context, visitor);
        }
        else {
            const auto &segment = static_cast<const MappingSegment &>(*slot);
            for (size_t j = 0; j < kFanout; ++j) {
                if (segment.pages[j]) {
                    visitor(context, page_prefix | j, segment.pages[j]);
                }
            }
        }
    }
}

void MappingTable::visit(void *context, Visitor visitor) const
{
    if (root_) {
        visit_directory(*root_, 0, context, visitor);
    }
}

bool MappingTable::visit_from(uint64_t &next_pid, size_t max_slots, void *context, Visitor visitor) const
{
    if (!root_) {
        next_pid = kPageLimit;
        return true;
    }
    // The first page id after the 2^shift ids around `pid`, or the end when
    // there is none.
    const auto after = [](uint64_t pid, unsigned shift) {
        const auto step  = uint64_t{1} << shift;
        const auto first = pid & ~(step - 1);
        return first > kPageLimit - step ? kPageLimit : first + step;
    };
    for (size_t visited = 0; visited < max_slots && next_pid < kPageLimit; ++visited) {
        const auto *directory = root_.get();
        if (!covers(directory->shift, next_pid)) {
            next_pid = kPageLimit;
            break;
        }
        auto shift = directory->shift;
        while (shift > 6) {
            const auto &child = directory->slots[(next_pid >> shift) & (kFanout - 1)];
            if (!child) {
                break;
            }
            directory = static_cast<const Directory *>(child.get());
            shift -= 6;
        }
        if (shift > 6) {
            next_pid = after(next_pid, shift);
            continue;
        }
        const auto &slot = directory->slots[(next_pid >> 6) & (kFanout - 1)];
        if (!slot) {
            next_pid = after(next_pid, 6);
            continue;
        }
        const auto  pid  = next_pid++;
        const auto &page = static_cast<const MappingSegment &>(*slot).pages[pid & (kFanout - 1)];
        if (page) {
            visitor(context, pid, page);
        }
    }
    return next_pid >= kPageLimit;
}
} // namespace crowdb::tree
