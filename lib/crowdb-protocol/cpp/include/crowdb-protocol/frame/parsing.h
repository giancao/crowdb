// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "crowdb-protocol/frame/base.h"
#include "crowdb-protocol/frame/encoding.h"

namespace crowdb::protocol
{

// Physical length of the frame that starts with these bytes. Only the magic,
// type, flags, stored length and padding length are read, so a scanner can size its read.
[[nodiscard]] inline FrameError frame_length_from_prefix(std::span<const uint8_t> bytes, size_t *length)
{
    if (bytes.size() < kFrameHeaderPrefixBytes) {
        return FrameError::Incomplete;
    }
    if (bytes[0] != kFrameMagic[0] || bytes[1] != kFrameMagic[1]) {
        return FrameError::UnknownMagic;
    }
    const auto type = frame_type(bytes[2]);
    if (!type.has_value()) {
        return FrameError::UnknownType;
    }
    const uint8_t flags   = bytes[3];
    size_t        padding = 0;
    if ((flags & kFrameFlagPadded) != 0) {
        padding = read_u16_le(bytes.data() + 7);
        if (flags != kFrameFlagPadded || !is_shared_object_frame(*type) || padding == 0) {
            return FrameError::InvalidFlags;
        }
    }
    else if ((flags & ~(kFrameFlagExtended | kFrameFlagContinuation)) != 0 || flags == kFrameFlagContinuation) {
        return FrameError::InvalidFlags;
    }
    const size_t header   = (flags & kFrameFlagExtended) == 0 ? kFrameHeaderBytes : kFrameExtendedHeaderBytes;
    const size_t physical = header + read_u16_le(bytes.data() + 5) + kFrameFooterBytes + padding;
    if (physical > kMaxFrameBytes) {
        return FrameError::FrameTooLarge;
    }
    if (length != nullptr) {
        *length = physical;
    }
    return FrameError::Ok;
}

// Parse and range-check a complete header, including its frame extension.
[[nodiscard]] inline FrameError parse_frame_header(std::span<const uint8_t> bytes, FrameHeader *out)
{
    if (const auto error = frame_length_from_prefix(bytes, nullptr); error != FrameError::Ok) {
        return error;
    }
    const uint8_t flags = bytes[3];
    const size_t  size  = (flags & kFrameFlagExtended) == 0 ? kFrameHeaderBytes : kFrameExtendedHeaderBytes;
    if (bytes.size() < size) {
        return FrameError::Incomplete;
    }
    if (bytes[4] > static_cast<uint8_t>(FrameCodec::Lz4)) {
        return FrameError::UnsupportedTransform;
    }
    const auto type = frame_type(bytes[2]);
    if (!type.has_value()) {
        return FrameError::UnknownType;
    }
    FrameHeader header{.type         = *type,
                       .extension    = {},
                       .codec        = static_cast<FrameCodec>(bytes[4]),
                       .stored_bytes = read_u16_le(bytes.data() + 5),
                       .clear_bytes  = read_u16_le(bytes.data() + 7),
                       .raw_bytes    = read_u16_le(bytes.data() + 9)};
    if ((flags & kFrameFlagPadded) != 0) {
        header.padding_length = header.clear_bytes;
        header.clear_bytes    = 0;
    }
    if ((flags & kFrameFlagExtended) != 0) {
        header.extension = {.kind  = (flags & kFrameFlagContinuation) == 0 ? FrameExtensionKind::First
                                                                           : FrameExtensionKind::Continuation,
                            .value = read_u64_le(bytes.data() + 11),
                            .count = read_u32_le(bytes.data() + 19)};
    }
    if (const auto error = validate_frame_header(header); error != FrameError::Ok) {
        return error;
    }
    if (out != nullptr) {
        *out = header;
    }
    return FrameError::Ok;
}

// Parse and verify one complete frame: header ranges, CRC, then the id and the
// type it implies. The payload is returned as stored; nothing is decompressed.
[[nodiscard]] inline FrameError parse_frame_content(std::span<const uint8_t> bytes, FrameChunkId expected_chunk_id,
                                                    ParsedFrame *out)
{
    FrameHeader header;
    if (const auto error = parse_frame_header(bytes, &header); error != FrameError::Ok) {
        return error;
    }
    if (bytes.size() < header.encoded_length()) {
        return FrameError::Incomplete;
    }
    const size_t footer_start = header.encoded_length() - kFrameFooterBytes;
    if (crowdb::common::crc32c(bytes.data(), footer_start) != read_u32_le(bytes.data() + footer_start)) {
        return FrameError::ChecksumMismatch;
    }
    const FrameChunkId chunk_id{
        .high = read_u64_be(bytes.data() + footer_start + 4),
        .low  = read_u64_be(bytes.data() + footer_start + 12),
    };
    if (chunk_id != expected_chunk_id) {
        return FrameError::ChunkIdMismatch;
    }
    if (!frame_type_matches_id(header.type, chunk_id)) {
        return FrameError::TypeMismatch;
    }
    if (out != nullptr) {
        // Nothing checks the writer's time.
        uint64_t write_time = 0;
        for (uint32_t index = 0; index != 6; ++index) {
            write_time |= static_cast<uint64_t>(bytes[footer_start + 20 + index]) << (index * 8U);
        }
        *out = ParsedFrame{
            .header              = header,
            .payload             = bytes.subspan(header.header_bytes(), header.stored_bytes),
            .chunk_id            = chunk_id,
            .write_time_debug_ms = write_time,
            .physical_length     = header.encoded_length() + header.padding_length,
        };
    }
    return FrameError::Ok;
}

// A disk scan must have the whole span before advancing to the next frame.
[[nodiscard]] inline FrameError parse_frame(std::span<const uint8_t> bytes, FrameChunkId expected_chunk_id,
                                            ParsedFrame *out)
{
    ParsedFrame parsed;
    if (const auto error = parse_frame_content(bytes, expected_chunk_id, &parsed); error != FrameError::Ok) {
        return error;
    }
    if (bytes.size() < parsed.physical_length) {
        return FrameError::Incomplete;
    }
    if (out != nullptr) {
        *out = parsed;
    }
    return FrameError::Ok;
}

// Untransformed frames of one object whose length its location supplies.
[[nodiscard]] inline FrameError parse_frames(std::span<const uint8_t> bytes, FrameChunkId expected_chunk_id,
                                             FrameType expected_type, size_t logical_length,
                                             std::vector<uint8_t> *payload)
{
    if (payload == nullptr || framed_physical_length(logical_length) != bytes.size()) {
        return FrameError::Incomplete;
    }
    payload->clear();
    payload->reserve(logical_length);
    size_t offset = 0;
    while (offset < bytes.size()) {
        ParsedFrame      frame;
        const FrameError error = parse_frame_content(bytes.subspan(offset), expected_chunk_id, &frame);
        if (error != FrameError::Ok) {
            return error;
        }
        if (frame.header.type != expected_type || frame.header.extension.kind != FrameExtensionKind::None ||
            frame.header.codec != FrameCodec::None ||
            (frame.header.padding_length != 0 && frame.header.encoded_length() != bytes.size() - offset)) {
            return FrameError::InvalidExtension;
        }
        payload->insert(payload->end(), frame.payload.begin(), frame.payload.end());
        offset += frame.header.encoded_length();
    }
    return payload->size() == logical_length ? FrameError::Ok : FrameError::Incomplete;
}

/// Validates a concatenated sequence whose first frame already identifies its
/// public kind. DiskIO uses this boundary check without needing caller-private
/// location metadata. This checks framing/CRC only; the footer supplies its claimed
/// identity. Content readers must pass their external expected chunk ID to parse_frame.
[[nodiscard]] inline FrameError validate_frame_sequence(std::span<const uint8_t> bytes)
{
    size_t offset = 0;
    while (offset < bytes.size()) {
        const auto  remaining = bytes.subspan(offset);
        FrameHeader header;
        if (const auto error = parse_frame_header(remaining, &header); error != FrameError::Ok) {
            return error;
        }
        const size_t physical_length = header.encoded_length() + header.padding_length;
        if (physical_length > remaining.size()) {
            return FrameError::Incomplete;
        }
        const size_t     footer_start = header.encoded_length() - kFrameFooterBytes;
        ParsedFrame      frame;
        const FrameError error = parse_frame(remaining.first(physical_length),
                                             {.high = read_u64_be(remaining.data() + footer_start + 4),
                                              .low  = read_u64_be(remaining.data() + footer_start + 12)},
                                             &frame);
        if (error != FrameError::Ok) {
            return error;
        }
        offset += frame.physical_length;
    }
    return FrameError::Ok;
}

} // namespace crowdb::protocol
