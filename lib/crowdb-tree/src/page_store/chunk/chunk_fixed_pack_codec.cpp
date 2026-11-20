// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_fixed_pack.h"
#include "chunk_frame.h"
#include "crowdb-common/crc32c.h"
#include "crowdb-tree/maptable/compressor.h"

#include <algorithm>

namespace crowdb::tree::detail
{
Status encode_fixed_pack(ChunkId id, PagePurpose purpose, std::span<const uint8_t> input, std::span<uint8_t> framed)
{
    using namespace crowdb::protocol;
    if (input.empty() || input.size() > kMaxChunkPackBytes || !valid_page_purpose(purpose) ||
        chunk_purpose(id) != purpose || chunk_framed_length(input.size(), purpose) != framed.size()) {
        return Status::invalid_argument("invalid bounded chunk pack");
    }
    if (purpose == PagePurpose::kBtreePage) {
        // The member is a page's own write frames followed by alignment
        // padding. Only the owner id changes; the CRC does not cover it.
        std::copy(input.begin(), input.end(), framed.begin());
        const auto logical = durable_blob_logical_len(framed.data(), framed.size());
        return logical != 0 && set_durable_page_id(framed, logical, {.high = id.high, .low = id.low})
                 ? Status::Ok()
                 : Status::invalid_argument("page pack member is not a durable page");
    }
    const FrameChunkId chunk{.high = id.high, .low = id.low};
    while (!input.empty()) {
        const auto length   = std::min(input.size(), kMaxFramePayloadBytes);
        const auto physical = kFrameHeaderBytes + length + kFrameFooterBytes;
        auto       frame    = framed.first(physical);
        write_frame_header(frame.first(kFrameHeaderBytes),
                           plain_frame_header(chunk_page_frame_type(purpose), {}, length));
        std::copy_n(input.begin(), length, frame.begin() + kFrameHeaderBytes);
        const auto footer = kFrameHeaderBytes + length;
        write_frame_footer(frame.subspan(footer), crowdb::common::crc32c(frame.data(), footer), chunk, 0);
        input  = input.subspan(length);
        framed = framed.subspan(physical);
    }
    return Status::Ok();
}

uint32_t fixed_pack_checksum(PagePurpose purpose, std::span<const uint8_t> input,
                             std::span<const uint8_t> framed) noexcept
{
    const auto bytes = purpose == PagePurpose::kBtreePage ? framed : input;
    return crowdb::common::crc32c(bytes.data(), bytes.size());
}

Status decode_fixed_pack(const ChunkFixedPackRef &ref, std::span<const uint8_t> framed, std::span<uint8_t> output)
{
    using namespace crowdb::protocol;
    if (output.size() != ref.length || chunk_framed_length(ref.length, ref.purpose) != framed.size() ||
        chunk_purpose(ref.chunk) != ref.purpose || !valid_page_purpose(ref.purpose)) {
        return Status::corruption("fixed chunk pack identity or geometry mismatch");
    }
    const auto whole = output;
    if (ref.purpose == PagePurpose::kBtreePage) {
        // The page reader verifies the frames; this checks the stored bytes.
        std::copy(framed.begin(), framed.end(), output.begin());
        return crowdb::common::crc32c(whole.data(), whole.size()) == ref.checksum
                 ? Status::Ok()
                 : Status::corruption("fixed chunk pack payload checksum mismatch");
    }
    while (!framed.empty()) {
        ParsedFrame frame;
        auto        error = parse_frame(framed, {.high = ref.chunk.high, .low = ref.chunk.low}, &frame);
        if (error != FrameError::Ok || frame.header.type != chunk_page_frame_type(ref.purpose) ||
            frame.header.extension.kind != FrameExtensionKind::None || frame.header.codec != FrameCodec::None ||
            frame.header.clear_bytes != 0 || frame.payload.empty() || frame.payload.size() > output.size()) {
            return Status::corruption("fixed chunk pack frame validation failed");
        }
        std::copy(frame.payload.begin(), frame.payload.end(), output.begin());
        output = output.subspan(frame.payload.size());
        framed = framed.subspan(frame.physical_length);
    }
    if (!output.empty() || crowdb::common::crc32c(whole.data(), whole.size()) != ref.checksum) {
        return Status::corruption("fixed chunk pack payload checksum mismatch");
    }
    return Status::Ok();
}
} // namespace crowdb::tree::detail
