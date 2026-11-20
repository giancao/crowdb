// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/metadata_frame.h"

#include "maptable/durable_page_internal.h"

namespace crowdb::tree::snapshot
{
using namespace crowdb::protocol;

namespace
{
bool metadata_header(const FrameHeader &header) noexcept
{
    return header.type == FrameType::PageIndex && header.extension.kind == FrameExtensionKind::None &&
           header.codec == FrameCodec::None && header.clear_bytes == 0;
}
} // namespace

MetadataFrameWriter::MetadataFrameWriter(uint64_t content_bytes, FrameChunkId id) noexcept
    : id_(id),
      write_time_(detail::durable_write_time_ms()),
      content_(content_bytes)
{
}

void MetadataFrameWriter::begin_frame() noexcept
{
    frame_ = std::min<uint64_t>(content_, kMaxFramePayloadBytes);
    write_frame_header(std::span(piece_).first(kFrameHeaderBytes),
                       plain_frame_header(FrameType::PageIndex, {}, static_cast<size_t>(frame_)));
    piece_size_   = kFrameHeaderBytes;
    piece_offset_ = 0;
    crc_          = crowdb::common::crc32c(piece_.data(), kFrameHeaderBytes);
}

void MetadataFrameWriter::end_frame() noexcept
{
    write_frame_footer(piece_, crc_, id_, write_time_);
    piece_size_   = kFrameFooterBytes;
    piece_offset_ = 0;
    phase_        = Phase::kFooter;
}

MetadataFrameReader::MetadataFrameReader(uint64_t content_bytes, FrameChunkId id) noexcept
    : id_(id),
      content_(content_bytes)
{
}

bool MetadataFrameReader::begin_frame() noexcept
{
    FrameHeader header;
    // Frames are canonical: every frame but the last is full.
    if (parse_frame_header(std::span(piece_).first(kFrameHeaderBytes), &header) != FrameError::Ok ||
        !metadata_header(header) || header.stored_bytes != std::min<uint64_t>(content_, kMaxFramePayloadBytes)) {
        return false;
    }
    frame_ = header.stored_bytes;
    crc_   = crowdb::common::crc32c(piece_.data(), kFrameHeaderBytes);
    phase_ = Phase::kPayload;
    return true;
}

bool MetadataFrameReader::end_frame() noexcept
{
    phase_ = Phase::kHeader;
    return read_u32_le(piece_.data()) == crc_ &&
           FrameChunkId{.high = read_u64_be(piece_.data() + 4), .low = read_u64_be(piece_.data() + 12)} == id_;
}

size_t write_metadata_frame(std::span<const uint8_t> content, FrameChunkId id, std::span<uint8_t> output) noexcept
{
    const size_t footer = kFrameHeaderBytes + content.size();
    write_frame_header(output.first(kFrameHeaderBytes), plain_frame_header(FrameType::PageIndex, {}, content.size()));
    if (output.data() + kFrameHeaderBytes != content.data()) {
        std::copy(content.begin(), content.end(), output.begin() + kFrameHeaderBytes);
    }
    write_frame_footer(output.subspan(footer, kFrameFooterBytes), crowdb::common::crc32c(output.data(), footer), id,
                       detail::durable_write_time_ms());
    return footer + kFrameFooterBytes;
}

std::span<const uint8_t> read_metadata_frame(std::span<const uint8_t> input, FrameChunkId id) noexcept
{
    size_t length = 0;
    if (frame_length_from_prefix(input, &length) != FrameError::Ok || length > input.size()) {
        return {};
    }
    ParsedFrame frame;
    if (parse_frame(input.first(length), id, &frame) != FrameError::Ok || !metadata_header(frame.header)) {
        return {};
    }
    return frame.payload;
}
} // namespace crowdb::tree::snapshot
