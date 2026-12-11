// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "crowdb-protocol/frame/base.h"

namespace crowdb::protocol
{

// `out` is exactly header.header_bytes() long.
inline void write_frame_header(std::span<uint8_t> out, const FrameHeader &header)
{
    out[0]        = kFrameMagic[0];
    out[1]        = kFrameMagic[1];
    out[2]        = static_cast<uint8_t>(header.type);
    uint8_t flags = 0;
    if (header.extension.kind != FrameExtensionKind::None) {
        flags = kFrameFlagExtended;
    }
    if (header.extension.kind == FrameExtensionKind::Continuation) {
        flags = static_cast<uint8_t>(flags | kFrameFlagContinuation);
    }
    if (header.padding_length != 0) {
        flags |= kFrameFlagPadded;
    }
    out[3]         = flags;
    out[4]         = static_cast<uint8_t>(header.codec);
    const auto put = [&](size_t offset, uint64_t value, size_t bytes) {
        for (size_t index = 0; index != bytes; ++index) {
            out[offset + index] = static_cast<uint8_t>(value >> (index * 8U));
        }
    };
    put(5, header.stored_bytes, 2);
    put(7, header.padding_length == 0 ? header.clear_bytes : header.padding_length, 2);
    put(9, header.raw_bytes, 2);
    if (header.extension.kind != FrameExtensionKind::None) {
        put(11, header.extension.value, 8);
        put(19, header.extension.count, 4);
    }
}

// The writer's time, the low 48 bits of its Unix time in milliseconds. No CRC
// covers it: each writer of the same header and payload fills its own when it
// places the frame. `out` is the footer.
inline void set_frame_write_time(std::span<uint8_t> out, uint64_t write_time_debug_ms)
{
    for (size_t index = 0; index != 6; ++index) {
        out[20 + index] = static_cast<uint8_t>(write_time_debug_ms >> (index * 8U));
    }
}

// CRC over the header and stored payload, then the id and the writer's time.
inline void write_frame_footer(std::span<uint8_t> out, uint32_t crc, FrameChunkId id, uint64_t write_time_debug_ms)
{
    for (size_t index = 0; index != 4; ++index) {
        out[index] = static_cast<uint8_t>(crc >> (index * 8U));
    }
    for (size_t index = 0; index != 8; ++index) {
        out[4 + index]  = static_cast<uint8_t>(id.high >> ((7 - index) * 8U));
        out[12 + index] = static_cast<uint8_t>(id.low >> ((7 - index) * 8U));
    }
    set_frame_write_time(out, write_time_debug_ms);
}

// Encode a frame from an already transformed body described by `header`.
[[nodiscard]] inline FrameError encode_stored_frame(const FrameHeader &header, FrameChunkId id,
                                                    std::span<const uint8_t> clear,
                                                    std::span<const uint8_t> stored_body, uint64_t write_time_debug_ms,
                                                    std::vector<uint8_t> *out)
{
    if (out == nullptr || header.clear_bytes != clear.size() ||
        header.stored_bytes != clear.size() + stored_body.size()) {
        return FrameError::InvalidPayloadLengths;
    }
    if (const auto error = validate_frame_header(header); error != FrameError::Ok) {
        return error;
    }
    if (!frame_type_matches_id(header.type, id)) {
        return FrameError::TypeMismatch;
    }
    const size_t prefix = header.header_bytes() + header.stored_bytes;
    out->assign(prefix + kFrameFooterBytes + header.padding_length, 0);
    write_frame_header(std::span(*out).first(header.header_bytes()), header);
    std::copy(clear.begin(), clear.end(), out->begin() + static_cast<ptrdiff_t>(header.header_bytes()));
    std::copy(stored_body.begin(), stored_body.end(),
              out->begin() + static_cast<ptrdiff_t>(header.header_bytes() + clear.size()));
    write_frame_footer(std::span(*out).subspan(prefix), crowdb::common::crc32c(out->data(), prefix), id,
                       write_time_debug_ms);
    return FrameError::Ok;
}

// An untransformed frame header without a clear part.
[[nodiscard]] inline FrameHeader plain_frame_header(FrameType type, FrameExtension extension, size_t payload_bytes)
{
    return {.type         = type,
            .extension    = extension,
            .codec        = FrameCodec::None,
            .stored_bytes = static_cast<uint16_t>(payload_bytes),
            .clear_bytes  = 0,
            .raw_bytes    = static_cast<uint16_t>(payload_bytes)};
}

// Encode one untransformed frame without a clear part or frame extension.
[[nodiscard]] inline FrameError encode_frame(FrameType type, FrameChunkId chunk_id, std::span<const uint8_t> payload,
                                             uint64_t write_time_debug_ms, std::vector<uint8_t> *out)
{
    if (type == FrameType::Stream) {
        return FrameError::InvalidExtension;
    }
    if (out == nullptr || payload.size() > kMaxFramePayloadBytes) {
        return FrameError::FrameTooLarge;
    }
    return encode_stored_frame(plain_frame_header(type, {}, payload.size()), chunk_id, {}, payload, write_time_debug_ms,
                               out);
}

[[nodiscard]] inline size_t framed_physical_length(size_t payload_size, size_t header_bytes = kFrameHeaderBytes)
{
    const size_t capacity    = kMaxFrameBytes - header_bytes - kFrameFooterBytes;
    const size_t full_frames = payload_size / capacity;
    const size_t tail        = payload_size % capacity;
    if (full_frames > (SIZE_MAX - (tail == 0 ? 0 : tail + header_bytes + kFrameFooterBytes)) / kMaxFrameBytes) {
        return 0;
    }
    return (full_frames * kMaxFrameBytes) + (tail == 0 ? 0 : tail + header_bytes + kFrameFooterBytes);
}

[[nodiscard]] inline FrameError encode_frames(FrameType type, FrameChunkId chunk_id, std::span<const uint8_t> payload,
                                              uint64_t write_time_debug_ms, std::vector<uint8_t> *out)
{
    const size_t capacity = kMaxFramePayloadBytes;
    if (out == nullptr || (framed_physical_length(payload.size()) == 0 && !payload.empty())) {
        return FrameError::FrameTooLarge;
    }
    out->clear();
    out->reserve(framed_physical_length(payload.size()));
    for (size_t offset = 0; offset < payload.size(); offset += capacity) {
        std::vector<uint8_t> frame;
        const size_t         length = std::min(capacity, payload.size() - offset);
        const FrameError     error =
            encode_frame(type, chunk_id, payload.subspan(offset, length), write_time_debug_ms, &frame);
        if (error != FrameError::Ok) {
            return error;
        }
        out->insert(out->end(), frame.begin(), frame.end());
    }
    return FrameError::Ok;
}

} // namespace crowdb::protocol
