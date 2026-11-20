// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "crowdb-common/crc32c.h"
#include "crowdb-protocol/frame.h"
#include "crowdb-tree/maptable/compressor.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <span>
#include <vector>

namespace crowdb::tree::test_page
{
// Well-formed BtreePage write frames of exactly out.size() bytes, for pack
// tests that never decode a page. Every frame needs at least 38 bytes.
inline void fill_member(std::span<uint8_t> out, uint8_t fill)
{
    using namespace crowdb::protocol;
    while (!out.empty()) {
        const size_t physical = std::min(out.size(), kMaxFrameBytes);
        const size_t payload  = physical - kFrameHeaderBytes - kFrameFooterBytes;
        auto         frame    = out.first(physical);
        write_frame_header(frame.first(kFrameHeaderBytes), plain_frame_header(FrameType::BtreePage, {}, payload, 0));
        std::fill_n(frame.begin() + kFrameHeaderBytes, payload, fill);
        write_frame_footer(frame.subspan(kFrameHeaderBytes + payload),
                           crowdb::common::crc32c(frame.data(), kFrameHeaderBytes + payload), local_frame_id(0, 1));
        out = out.subspan(physical);
    }
}

template <size_t N> [[nodiscard]] std::array<uint8_t, N> member(uint8_t fill = 0)
{
    std::array<uint8_t, N> bytes{};
    fill_member(bytes, fill);
    return bytes;
}

[[nodiscard]] inline std::vector<uint8_t> member_bytes(size_t size, uint8_t fill = 0)
{
    std::vector<uint8_t> bytes(size);
    fill_member(bytes, fill);
    return bytes;
}

// The bytes a member has once it is on a chunk: its footers name the chunk.
template <typename Bytes, typename Chunk> [[nodiscard]] Bytes on_chunk(Bytes bytes, const Chunk &chunk)
{
    EXPECT_TRUE(
        set_durable_page_id(bytes, static_cast<uint32_t>(bytes.size()), {.high = chunk.high, .low = chunk.low}));
    return bytes;
}
} // namespace crowdb::tree::test_page
