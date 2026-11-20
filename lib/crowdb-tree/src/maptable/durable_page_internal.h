// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "crowdb-protocol/frame.h"
#include "crowdb-tree/maptable/compressor.h"

namespace crowdb::tree::detail
{
// The write frames that hold one durable page.
struct DurablePageShape
{
    uint64_t                     page_bytes    = 0;
    uint64_t                     logical_bytes = 0;
    size_t                       frames        = 0;
    crowdb::protocol::FrameCodec codec         = crowdb::protocol::FrameCodec::None;
    DurablePageId                owner;
};

// Reads headers only; nothing is checksummed or decompressed.
Status durable_page_shape(std::span<const uint8_t> blob, DurablePageShape *out);

// Untransformed frames of one page. The first frame may already hold the
// page at its payload offset, in which case the bytes are not copied.
void write_raw_page_frames(const uint8_t *frame, uint32_t page_bytes, uint64_t write_time_debug_ms, uint8_t *output);

[[nodiscard]] uint64_t durable_write_time_ms() noexcept;
} // namespace crowdb::tree::detail
