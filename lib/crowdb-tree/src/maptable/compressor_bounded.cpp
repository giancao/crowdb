// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-common/crc32c.h"
#include "crowdb-tree/maptable/compressor.h"
#include "crowdb-tree/maptable/frame_page.h"
#include "maptable/durable_page_internal.h"

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstring>
#include <memory>

#if CROWDB_TREE_HAVE_LZ4
#    include <lz4.h>
#endif

namespace crowdb::tree
{
using namespace crowdb::protocol;

namespace detail
{
uint64_t durable_write_time_ms() noexcept
{
    const auto now = std::chrono::system_clock::now().time_since_epoch();
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now).count());
}
} // namespace detail

void finish_raw_durable_page(std::span<uint8_t> output, uint32_t frame_bytes) noexcept
{
    assert(frame_bytes >= kFrameHeaderSize + kFrameTrailerSize && frame_bytes <= kDurablePagePayload &&
           output.size() >= durable_page_bytes(frame_bytes));
    const auto *frame   = output.data() + kDurablePageHeader;
    const auto *trailer = frame + frame_bytes - kFrameTrailerSize;
    auto        header  = plain_frame_header(FrameType::BtreePage, {}, frame_bytes, detail::durable_write_time_ms());
    header.clear_bytes  = static_cast<uint16_t>(kFrameHeaderSize);
    header.raw_bytes    = static_cast<uint16_t>(frame_bytes - kFrameHeaderSize);
    write_frame_header(output.first(kDurablePageHeader), header);
    // The page trailer already holds the CRC of every byte before it.
    const auto body_crc = frame_u32(trailer, sizeof(uint32_t));
    auto       crc      = crowdb::common::crc32c(output.data(), kDurablePageHeader);
    crc                 = crowdb::common::crc32c_combine(crc, body_crc, frame_bytes - kFrameTrailerSize);
    crc                 = crowdb::common::crc32c_update(crc, trailer, kFrameTrailerSize);
    const auto owner    = local_page_id(frame_u64(frame, fh::kSelfpage_id));
    write_frame_footer(output.subspan(kDurablePageHeader + frame_bytes, kDurablePageFooter), crc,
                       {.high = owner.high, .low = owner.low});
    const auto padding = output.subspan(durable_page_bytes(frame_bytes));
    std::fill(padding.begin(), padding.end(), uint8_t{0});
}

size_t durable_encode_scratch_bytes(compress_algo prefer) noexcept
{
#if CROWDB_TREE_HAVE_LZ4
    return prefer == compress_algo::kLz4 ? static_cast<size_t>(LZ4_sizeofState()) + 7 : 0;
#else
    (void)prefer;
    return 0;
#endif
}

Status encode_durable_page_into(std::span<const uint8_t> frame, compress_algo prefer, std::span<uint8_t> output,
                                std::span<uint8_t> scratch, uint32_t *logical_bytes)
{
    if (logical_bytes == nullptr || frame.size() <= kFrameHeaderSize ||
        frame.size() > UINT32_MAX - (kDurablePageOverhead * ((frame.size() / kDurablePagePayload) + 1)) ||
        (prefer != compress_algo::kNone && prefer != compress_algo::kLz4)) {
        return Status::invalid_argument();
    }
    if (output.size() < durable_page_bytes(frame.size()) || scratch.size() < durable_encode_scratch_bytes(prefer)) {
        return Status::resource_exhausted();
    }
    const auto write_time = detail::durable_write_time_ms();
#if CROWDB_TREE_HAVE_LZ4
    // A page larger than one write frame is stored as written.
    if (prefer == compress_algo::kLz4 && frame.size() <= kDurablePagePayload) {
        void *state     = scratch.data();
        auto  available = scratch.size();
        if (std::align(8, static_cast<size_t>(LZ4_sizeofState()), state, available) == nullptr) {
            return Status::resource_exhausted();
        }
        const auto body   = frame.subspan(kFrameHeaderSize);
        auto      *stored = output.data() + kDurablePageHeader + kFrameHeaderSize;
        // Any output that does not strictly shrink the body uses the raw
        // representation. No second compressed-frame allocation is necessary.
        const int compressed = LZ4_compress_fast_extState(
            state, reinterpret_cast<const char *>(body.data()), reinterpret_cast<char *>(stored),
            static_cast<int>(body.size()), static_cast<int>(body.size() - 1), 1);
        if (compressed > 0) {
            const size_t      payload = kFrameHeaderSize + static_cast<size_t>(compressed);
            const FrameHeader header{.type          = FrameType::BtreePage,
                                     .extension     = {},
                                     .codec         = FrameCodec::Lz4,
                                     .stored_bytes  = static_cast<uint16_t>(payload),
                                     .clear_bytes   = static_cast<uint16_t>(kFrameHeaderSize),
                                     .raw_bytes     = static_cast<uint16_t>(body.size()),
                                     .write_time_ms = write_time & ((uint64_t{1} << 48U) - 1)};
            write_frame_header(output.first(kDurablePageHeader), header);
            std::memcpy(output.data() + kDurablePageHeader, frame.data(), kFrameHeaderSize);
            const size_t footer = kDurablePageHeader + payload;
            const auto   owner  = local_page_id(frame_u64(frame.data(), fh::kSelfpage_id));
            write_frame_footer(output.subspan(footer, kDurablePageFooter),
                               crowdb::common::crc32c(output.data(), footer), {.high = owner.high, .low = owner.low});
            *logical_bytes = static_cast<uint32_t>(footer + kDurablePageFooter);
            return Status::Ok();
        }
    }
#endif
    detail::write_raw_page_frames(frame.data(), static_cast<uint32_t>(frame.size()), write_time, output.data());
    *logical_bytes = static_cast<uint32_t>(durable_page_bytes(frame.size()));
    return Status::Ok();
}
} // namespace crowdb::tree
