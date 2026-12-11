// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-rpc/disk_write_layout.h"

#include <diskio_generated.h>
#include <msg_type_generated.h>

#include <cstring>

namespace crowdb::rpc
{
using Hole = crowdb::diskio::proto::FBWritePadding;

DiskWriteLayout disk_write_layout(uint16_t type, std::span<const uint8_t> control, uint32_t wire,
                                  uint32_t limit) noexcept
{
    if (type != proto::FBMsgType_EDiskWriteRequest || control.empty()) {
        return {};
    }
    using Request = crowdb::diskio::proto::FBDiskWriteRequest;
    flatbuffers::Verifier verifier(control.data(), control.size());
    if (!verifier.VerifyBuffer<Request>(nullptr)) {
        return {};
    }
    const auto *req   = flatbuffers::GetRoot<Request>(control.data());
    const auto *holes = req->padding();
    const auto  size  = req->size();
    if ((holes == nullptr) || holes->empty() || holes->size() > 64 || size > limit || size <= wire || wire == 0 ||
        (size % 4096) != 0 || req->zone_offset() % 4096 != 0 || req->zone_offset() < req->ordering_zone_offset()) {
        return {};
    }
    // Bitmap units are relative to the mirror segment, whose zone offset
    // may be 4 KiB aligned even when objects use 32 KiB units.
    const auto segment_offset = req->zone_offset() - req->ordering_zone_offset();
    uint32_t   end            = 0;
    uint32_t   removed        = 0;
    for (const auto *hole : *holes) {
        const auto start  = hole->offset();
        const auto length = hole->length();
        if (start <= end || start >= size || length == 0 || length >= 32768 || length > size - start) {
            return {};
        }
        end                  = start + length;
        const auto alignment = length >= 4096 ? 32768U : 4096U;
        if (((segment_offset % alignment) + end) % alignment != 0) {
            return {};
        }
        removed += length;
    }
    if (size - removed != wire) {
        return {};
    }
    return {.holes = holes->Data(), .count = holes->size(), .physical = size};
}

uint32_t DiskWriteLayout::offset(uint32_t index) const noexcept
{
    return flatbuffers::ReadScalar<uint32_t>(holes + (sizeof(Hole) * index));
}

uint32_t DiskWriteLayout::length(uint32_t index) const noexcept
{
    return flatbuffers::ReadScalar<uint32_t>(holes + (sizeof(Hole) * index) + sizeof(uint32_t));
}

void DiskWriteLayout::expand(uint8_t *bytes) const noexcept
{
    uint32_t source_end = physical;
    uint32_t dest_end   = physical;
    for (uint32_t i = 0; i < count; ++i) {
        source_end -= length(i);
    }
    for (uint32_t i = count; i > 0; --i) {
        const auto start = offset(i - 1);
        const auto gap   = length(i - 1);
        const auto tail  = dest_end - start - gap;
        source_end -= tail;
        std::memmove(bytes + start + gap, bytes + source_end, tail);
        std::memset(bytes + start, 0, gap);
        dest_end = start;
    }
}
} // namespace crowdb::rpc
