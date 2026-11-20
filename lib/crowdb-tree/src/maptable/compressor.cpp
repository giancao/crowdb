// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// Durable page write frame implementation.

#include "crowdb-tree/maptable/compressor.h"

#include "crowdb-common/crc32c.h"
#include "crowdb-protocol/frame.h"
#include "crowdb-tree/maptable/frame_page.h"
#include "maptable/durable_page_internal.h"

#include <algorithm>
#include <bit>
#include <cstring>
#include <utility>

#if CROWDB_TREE_HAVE_LZ4
// Use the real LZ4 header (vendored under third_party/lz4 or the system dev
// package); the build wires the include path. The block API
// (LZ4_compress_default / LZ4_decompress_safe) is all we need.
#    include <lz4.h>
#endif

namespace crowdb::tree
{
using namespace crowdb::protocol;

static_assert(kDurablePageHeader == kFrameHeaderBytes && kDurablePageFooter == kFrameFooterBytes &&
              kDurablePagePayload == kMaxFramePayloadBytes);

DurablePageId local_page_id(uint64_t page_id) noexcept
{
    const auto id = local_frame_id(static_cast<uint64_t>(FrameType::BtreePage) << 48U, page_id);
    return {.high = id.high, .low = id.low};
}

bool lz4_available()
{
#if CROWDB_TREE_HAVE_LZ4
    return true;
#else
    return false;
#endif
}

size_t durable_page_bytes(size_t page_bytes) noexcept
{
    const size_t frames = (page_bytes + kDurablePagePayload - 1) / kDurablePagePayload;
    return page_bytes + (frames * kDurablePageOverhead);
}

size_t durable_exceptional_page_bytes(size_t required) noexcept
{
    if (required <= kDurablePagePayload) {
        return std::bit_ceil(required + kDurablePageOverhead) - kDurablePageOverhead;
    }
    return std::bit_ceil((required + kDurablePagePayload - 1) / kDurablePagePayload) * kDurablePagePayload;
}

namespace detail
{
void write_raw_page_frames(const uint8_t *frame, uint32_t page_bytes, uint64_t write_time_debug_ms, uint8_t *output)
{
    const auto owner  = local_page_id(frame_u64(frame, fh::kSelfpage_id));
    size_t     offset = 0;
    while (offset < page_bytes) {
        const size_t length = std::min<size_t>(kDurablePagePayload, page_bytes - offset);
        auto         header = plain_frame_header(FrameType::BtreePage, {}, length);
        if (offset == 0) {
            header.clear_bytes = static_cast<uint16_t>(std::min(length, kFrameHeaderSize));
            header.raw_bytes   = static_cast<uint16_t>(length - header.clear_bytes);
        }
        write_frame_header({output, kDurablePageHeader}, header);
        if (output + kDurablePageHeader != frame + offset) {
            std::memcpy(output + kDurablePageHeader, frame + offset, length);
        }
        const size_t footer = kDurablePageHeader + length;
        write_frame_footer({output + footer, kDurablePageFooter}, crowdb::common::crc32c(output, footer),
                           {.high = owner.high, .low = owner.low}, write_time_debug_ms);
        output += footer + kDurablePageFooter;
        offset += length;
    }
}

Status durable_page_shape(std::span<const uint8_t> blob, DurablePageShape *out)
{
    DurablePageShape shape;
    size_t           offset = 0;
    while (offset < blob.size()) {
        const auto remaining = blob.subspan(offset);
        size_t     physical  = 0;
        if (frame_length_from_prefix(remaining, &physical) != FrameError::Ok) {
            // Alignment padding follows the last frame of the page.
            if (shape.frames != 0) {
                break;
            }
            return remaining.size() < kFrameHeaderPrefixBytes ? Status::invalid_argument("durable page is too short")
                                                              : Status::corruption("durable page frame header");
        }
        FrameHeader header;
        if (physical > remaining.size() || parse_frame_header(remaining, &header) != FrameError::Ok) {
            return Status::corruption("durable page frame header");
        }
        // The footer: CRC, the owner id, then the writer's time.
        const size_t        owner = physical - kDurablePageFooter + 4;
        const DurablePageId id{.high = read_u64_be(remaining.data() + owner),
                               .low  = read_u64_be(remaining.data() + owner + 8)};
        const bool page = header.type == FrameType::BtreePage && header.extension.kind == FrameExtensionKind::None;
        if (shape.frames == 0) {
            if (!page) {
                return Status::corruption("durable page frame header");
            }
            shape.codec = header.codec;
            shape.owner = id;
        }
        else if (!page || header.codec != FrameCodec::None || header.clear_bytes != 0 || id != shape.owner) {
            // The next frame belongs to another page.
            break;
        }
        shape.page_bytes += static_cast<uint64_t>(header.clear_bytes) + header.raw_bytes;
        shape.logical_bytes += physical;
        ++shape.frames;
        offset += physical;
        // Only a full untransformed frame is followed by another frame of the same page.
        if (header.stored_bytes != kDurablePagePayload || header.codec != FrameCodec::None) {
            break;
        }
    }
    if (shape.frames == 0 || shape.page_bytes > UINT32_MAX || shape.logical_bytes > UINT32_MAX) {
        return Status::invalid_argument("durable page is too short");
    }
    *out = shape;
    return Status::Ok();
}
} // namespace detail

void encode_durable_page(const uint8_t *frame, uint32_t page_bytes, compress_algo prefer, std::vector<uint8_t> *out)
{
    std::vector<uint8_t> scratch(durable_encode_scratch_bytes(prefer));
    out->assign(durable_page_bytes(page_bytes), 0);
    uint32_t logical = 0;
    auto     status  = encode_durable_page_into({frame, page_bytes}, prefer, *out, scratch, &logical);
    out->resize(status.ok() ? logical : 0);
}

bool set_durable_page_id(std::span<uint8_t> blob, uint32_t logical_bytes, DurablePageId id) noexcept
{
    if (logical_bytes > blob.size()) {
        return false;
    }
    size_t offset = 0;
    while (offset < logical_bytes) {
        size_t physical = 0;
        if (frame_length_from_prefix(blob.subspan(offset, logical_bytes - offset), &physical) != FrameError::Ok ||
            physical > logical_bytes - offset) {
            return false;
        }
        const size_t owner = offset + physical - kDurablePageFooter + 4;
        for (size_t index = 0; index != 8; ++index) {
            blob[owner + index]     = static_cast<uint8_t>(id.high >> ((7 - index) * 8U));
            blob[owner + 8 + index] = static_cast<uint8_t>(id.low >> ((7 - index) * 8U));
        }
        offset += physical;
    }
    return true;
}

uint32_t durable_blob_raw_len(const uint8_t *blob, size_t blob_len)
{
    detail::DurablePageShape shape;
    return detail::durable_page_shape({blob, blob_len}, &shape).ok() ? static_cast<uint32_t>(shape.page_bytes) : 0;
}

uint32_t durable_blob_logical_len(const uint8_t *blob, size_t blob_len)
{
    detail::DurablePageShape shape;
    return detail::durable_page_shape({blob, blob_len}, &shape).ok() ? static_cast<uint32_t>(shape.logical_bytes) : 0;
}

bool durable_page_is_raw(std::span<const uint8_t> blob) noexcept
{
    return blob.size() > kDurablePageOverhead && blob[4] == static_cast<uint8_t>(FrameCodec::None) &&
           frame_u16(blob.data(), 5) < kDurablePagePayload;
}

namespace
{
// Header ranges, CRC, then the owner id: a local id names the page in the
// clear part, a chunk id carries the frame's type.
Status verified_frame(std::span<const uint8_t> bytes, DurablePageId expected, bool first, ParsedFrame *frame)
{
    const size_t       footer = bytes.size() - kDurablePageFooter;
    const FrameChunkId id{.high = read_u64_be(bytes.data() + footer + 4),
                          .low  = read_u64_be(bytes.data() + footer + 12)};
    const auto         error = parse_frame(bytes, id, frame);
    if (error == FrameError::ChecksumMismatch) {
        return Status::corruption("durable page CRC mismatch");
    }
    if (error != FrameError::Ok) {
        return Status::corruption("durable page frame");
    }
    if (!first) {
        return expected == DurablePageId{.high = id.high, .low = id.low}
                 ? Status::Ok()
                 : Status::corruption("durable page frames have different owners");
    }
    if ((id.high >> 56U) == kLocalFrameIdType && (frame->header.clear_bytes < fh::kSelfpage_id + sizeof(uint64_t) ||
                                                  local_page_id(frame_u64(frame->payload.data(), fh::kSelfpage_id)) !=
                                                      DurablePageId{.high = id.high, .low = id.low})) {
        return Status::corruption("durable page owner id");
    }
    return Status::Ok();
}
} // namespace

Status view_raw_durable_page(std::span<const uint8_t> blob, uint32_t page_bytes, std::span<const uint8_t> *frame)
{
    detail::DurablePageShape shape;
    auto                     status = detail::durable_page_shape(blob, &shape);
    if (!status.ok()) {
        return status;
    }
    if (shape.page_bytes != page_bytes) {
        return Status::corruption("blob raw_len mismatch");
    }
    if (shape.frames != 1 || shape.codec != FrameCodec::None) {
        return Status::corruption("raw stored size or codec");
    }
    ParsedFrame parsed;
    status = verified_frame(blob.first(shape.logical_bytes), shape.owner, true, &parsed);
    if (status.ok()) {
        *frame = parsed.payload;
    }
    return status;
}

Status decode_durable_page(const uint8_t *blob, size_t blob_len, uint8_t *frame_out, uint32_t page_bytes,
                           DurablePageId *owner)
{
    detail::DurablePageShape shape;
    auto                     status = detail::durable_page_shape({blob, blob_len}, &shape);
    if (!status.ok()) {
        return status;
    }
    if (shape.page_bytes != page_bytes) {
        return Status::corruption("blob raw_len mismatch");
    }
    const std::span<const uint8_t> bytes(blob, shape.logical_bytes);
    size_t                         offset  = 0;
    size_t                         written = 0;
    for (size_t index = 0; index != shape.frames; ++index) {
        size_t physical = 0;
        (void)frame_length_from_prefix(bytes.subspan(offset), &physical);
        ParsedFrame frame;
        status = verified_frame(bytes.subspan(offset, physical), shape.owner, index == 0, &frame);
        if (!status.ok()) {
            return status;
        }
        const auto clear = frame.clear_part();
        const auto body  = frame.stored_body();
        std::memcpy(frame_out + written, clear.data(), clear.size());
        written += clear.size();
        if (frame.header.codec == FrameCodec::None) {
            std::memcpy(frame_out + written, body.data(), body.size());
        }
        else {
#if CROWDB_TREE_HAVE_LZ4
            const int n = LZ4_decompress_safe(reinterpret_cast<const char *>(body.data()),
                                              reinterpret_cast<char *>(frame_out + written),
                                              static_cast<int>(body.size()), static_cast<int>(frame.header.raw_bytes));
            if (std::cmp_not_equal(n, frame.header.raw_bytes)) {
                return Status::corruption("LZ4 decompress");
            }
#else
            return Status::not_supported("page compressed with LZ4 but LZ4 not built");
#endif
        }
        written += frame.header.raw_bytes;
        offset += physical;
    }
    if (owner != nullptr) {
        *owner = shape.owner;
    }
    return written == page_bytes ? Status::Ok() : Status::corruption("durable page length");
}

} // namespace crowdb::tree
