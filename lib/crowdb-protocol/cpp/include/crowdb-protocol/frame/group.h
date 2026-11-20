// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "crowdb-protocol/frame/base.h"
#include "crowdb-protocol/frame/encoding.h"
#include "crowdb-protocol/frame/parsing.h"

#include <limits>

namespace crowdb::protocol
{

struct ParsedAppendGroup
{
    uint64_t logical_length  = 0;
    uint64_t physical_length = 0;
    uint32_t frame_count     = 0;
};

/// Constant-sized validation state for bounded readers and tail scanners.
class AppendGroupValidator
{
  public:
    [[nodiscard]] FrameError start(uint64_t offset, const ParsedFrame &head)
    {
        const auto &extension = head.header.extension;
        if (extension.kind != FrameExtensionKind::First || extension.value == 0 || extension.count == 0 ||
            extension.count != (extension.value / kMaxFrameExtendedPayloadBytes) +
                                   (extension.value % kMaxFrameExtendedPayloadBytes != 0 ? 1 : 0)) {
            return FrameError::InvalidGroup;
        }
        const size_t physical = framed_physical_length(static_cast<size_t>(extension.value), kFrameExtendedHeaderBytes);
        if (extension.value > std::numeric_limits<size_t>::max() || physical == 0 ||
            physical > std::numeric_limits<uint64_t>::max() - offset) {
            return FrameError::LengthOverflow;
        }
        head_offset_ = offset;
        next_offset_ = offset;
        length_      = extension.value;
        count_       = extension.count;
        observed_    = 0;
        write_time_  = head.header.write_time_ms;
        chunk_       = head.chunk_id;
        type_        = head.header.type;
        return push(offset, head);
    }

    [[nodiscard]] FrameError push(uint64_t offset, const ParsedFrame &frame)
    {
        if (observed_ >= count_ || offset != next_offset_ || frame.header.type != type_ || frame.chunk_id != chunk_ ||
            frame.header.write_time_ms != write_time_ || frame.header.codec != FrameCodec::None ||
            frame.header.clear_bytes != 0 ||
            frame.physical_length != kFrameExtendedHeaderBytes + frame.payload.size() + kFrameFooterBytes) {
            return FrameError::InvalidGroup;
        }
        const FrameExtension expected{.kind =
                                          observed_ == 0 ? FrameExtensionKind::First : FrameExtensionKind::Continuation,
                                      .value = observed_ == 0 ? length_ : head_offset_,
                                      .count = observed_ == 0 ? count_ : observed_};
        const uint64_t       remaining = length_ - (static_cast<uint64_t>(observed_) * kMaxFrameExtendedPayloadBytes);
        if (frame.header.extension != expected ||
            frame.payload.size() != std::min<uint64_t>(remaining, kMaxFrameExtendedPayloadBytes)) {
            return FrameError::InvalidGroup;
        }
        if (frame.physical_length > std::numeric_limits<uint64_t>::max() - next_offset_) {
            return FrameError::LengthOverflow;
        }
        next_offset_ += frame.physical_length;
        ++observed_;
        return FrameError::Ok;
    }

    [[nodiscard]] bool complete() const
    {
        return count_ != 0 && observed_ == count_;
    }

    [[nodiscard]] FrameError finish(ParsedAppendGroup *out) const
    {
        if (!complete()) {
            return FrameError::InvalidGroup;
        }
        if (out != nullptr) {
            *out = {.logical_length = length_, .physical_length = next_offset_ - head_offset_, .frame_count = count_};
        }
        return FrameError::Ok;
    }

  private:
    uint64_t     head_offset_ = 0;
    uint64_t     next_offset_ = 0;
    uint64_t     length_      = 0;
    uint64_t     write_time_  = 0;
    uint32_t     count_       = 0;
    uint32_t     observed_    = 0;
    FrameChunkId chunk_;
    FrameType    type_ = FrameType::Stream;
};

[[nodiscard]] inline FrameError encode_group_frame(FrameType type, FrameChunkId chunk, std::span<const uint8_t> payload,
                                                   uint64_t write_time, FrameExtension extension,
                                                   std::vector<uint8_t> *out)
{
    if (out == nullptr || payload.empty() || payload.size() > kMaxFrameExtendedPayloadBytes ||
        extension.kind == FrameExtensionKind::None) {
        return FrameError::InvalidGroup;
    }
    return encode_stored_frame(plain_frame_header(type, extension, payload.size(), write_time), chunk, {}, payload,
                               out);
}

// One record as consecutive frames that all carry a frame extension. The
// record exists only when the whole group is present and consistent.
[[nodiscard]] inline FrameError encode_frame_group(FrameType type, FrameChunkId chunk, uint64_t head_offset,
                                                   std::span<const uint8_t> payload, uint64_t write_time,
                                                   std::vector<uint8_t> *out)
{
    const size_t physical = framed_physical_length(payload.size(), kFrameExtendedHeaderBytes);
    const size_t count    = (payload.size() / kMaxFrameExtendedPayloadBytes) +
                            (payload.size() % kMaxFrameExtendedPayloadBytes != 0 ? 1 : 0);
    if (out == nullptr || payload.empty() || physical == 0 || count > std::numeric_limits<uint32_t>::max() ||
        physical > std::numeric_limits<uint64_t>::max() - head_offset) {
        return FrameError::InvalidGroup;
    }
    out->clear();
    out->reserve(physical);
    size_t offset = 0;
    for (size_t ordinal = 0; ordinal < count; ++ordinal) {
        const size_t         length = std::min(kMaxFrameExtendedPayloadBytes, payload.size() - offset);
        const FrameExtension extension{.kind =
                                           ordinal == 0 ? FrameExtensionKind::First : FrameExtensionKind::Continuation,
                                       .value = ordinal == 0 ? payload.size() : head_offset,
                                       .count = static_cast<uint32_t>(ordinal == 0 ? count : ordinal)};
        std::vector<uint8_t> frame;
        const FrameError     error =
            encode_group_frame(type, chunk, payload.subspan(offset, length), write_time, extension, &frame);
        if (error != FrameError::Ok) {
            return error;
        }
        out->insert(out->end(), frame.begin(), frame.end());
        offset += length;
    }
    return FrameError::Ok;
}

[[nodiscard]] inline FrameError encode_append_group(FrameChunkId chunk, uint64_t head_offset,
                                                    std::span<const uint8_t> payload, uint64_t write_time,
                                                    std::vector<uint8_t> *out)
{
    return encode_frame_group(FrameType::Stream, chunk, head_offset, payload, write_time, out);
}

[[nodiscard]] inline FrameError parse_append_group(std::span<const uint8_t> bytes, FrameChunkId chunk,
                                                   uint64_t head_offset, ParsedAppendGroup *out)
{
    ParsedFrame head;
    FrameError  error = parse_frame(bytes, chunk, &head);
    if (error != FrameError::Ok) {
        return error;
    }
    AppendGroupValidator validator;
    error = validator.start(head_offset, head);
    if (error != FrameError::Ok) {
        return error;
    }
    size_t cursor = head.physical_length;
    while (!validator.complete()) {
        ParsedFrame frame;
        error = parse_frame(bytes.subspan(cursor), chunk, &frame);
        if (error != FrameError::Ok) {
            return error;
        }
        if (cursor > std::numeric_limits<uint64_t>::max() - head_offset) {
            return FrameError::LengthOverflow;
        }
        error = validator.push(head_offset + cursor, frame);
        if (error != FrameError::Ok) {
            return error;
        }
        cursor += frame.physical_length;
    }
    return validator.finish(out);
}

} // namespace crowdb::protocol
