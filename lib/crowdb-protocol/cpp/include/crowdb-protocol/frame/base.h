// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "crowdb-common/crc32c.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace crowdb::protocol
{

// Fixed signature at the start of every write frame.
inline constexpr std::array<uint8_t, 2> kFrameMagic{0xC3, 0xCA};
// Bytes that determine a frame's physical length.
inline constexpr size_t kFrameHeaderPrefixBytes   = 9;
inline constexpr size_t kFrameHeaderBytes         = 11;
inline constexpr size_t kFrameExtensionBytes      = 12;
inline constexpr size_t kFrameExtendedHeaderBytes = kFrameHeaderBytes + kFrameExtensionBytes;
// CRC32C, owner id, then the writer's time. The CRC covers neither the id nor
// the time: a writer fills both when it places the frame.
inline constexpr size_t  kFrameFooterBytes             = 26;
inline constexpr size_t  kMaxFrameBytes                = 64 * 1024;
inline constexpr size_t  kMaxFramePayloadBytes         = kMaxFrameBytes - kFrameHeaderBytes - kFrameFooterBytes;
inline constexpr size_t  kMaxFrameExtendedPayloadBytes = kMaxFrameBytes - kFrameExtendedHeaderBytes - kFrameFooterBytes;
inline constexpr uint8_t kFrameFlagExtended            = 1U << 0U;
inline constexpr uint8_t kFrameFlagContinuation        = 1U << 1U;
inline constexpr uint8_t kFrameFlagPadded              = 1U << 2U;
// Highest byte of a footer id that does not name a chunk. No chunk has this type.
inline constexpr uint8_t kLocalFrameIdType = 0xFF;

// The origin of a write, with the same values as the chunk type.
enum class FrameType : uint8_t {
    Wal                   = 1,
    BtreePage             = 2,
    PageIndex             = 3,
    Stream                = 4,
    S3Dedicated           = 5,
    S3Shared              = 6,
    IcebergTableDedicated = 7,
    IcebergTableShared    = 8,
    DatasetDedicated      = 9,
    DatasetShared         = 10,
};

[[nodiscard]] constexpr bool is_shared_object_frame(FrameType type)
{
    return type == FrameType::S3Shared || type == FrameType::IcebergTableShared || type == FrameType::DatasetShared;
}

// Transformation of the payload after its clear part.
enum class FrameCodec : uint8_t { None = 0, Lz4 = 1 };

struct FrameChunkId
{
    uint64_t high = 0;
    uint64_t low  = 0;

    [[nodiscard]] bool operator==(const FrameChunkId &) const = default;
};

enum class FrameExtensionKind : uint8_t { None, First, Continuation };

// First: value is the record's total bytes and count its frame count.
// Continuation: value is the first frame's physical offset and count the ordinal.
struct FrameExtension
{
    FrameExtensionKind kind  = FrameExtensionKind::None;
    uint64_t           value = 0;
    uint32_t           count = 0;

    [[nodiscard]] bool operator==(const FrameExtension &) const = default;
};

struct FrameHeader
{
    FrameType      type = FrameType::Wal;
    FrameExtension extension;
    FrameCodec     codec = FrameCodec::None;
    // Payload bytes stored in this frame, clear part included.
    uint16_t stored_bytes = 0;
    // Leading payload bytes stored as written.
    uint16_t clear_bytes = 0;
    // Length of the remaining payload before its transformation.
    uint16_t raw_bytes      = 0;
    uint16_t padding_length = 0;

    [[nodiscard]] size_t encoded_length() const
    {
        return header_bytes() + stored_bytes + kFrameFooterBytes;
    }

    [[nodiscard]] size_t header_bytes() const
    {
        return extension.kind == FrameExtensionKind::None ? kFrameHeaderBytes : kFrameExtendedHeaderBytes;
    }

    [[nodiscard]] bool operator==(const FrameHeader &) const = default;
};

enum class FrameError : uint8_t {
    Ok,
    Incomplete,
    UnknownMagic,
    UnknownType,
    InvalidFlags,
    UnsupportedTransform,
    InvalidPayloadLengths,
    FrameTooLarge,
    ChunkIdMismatch,
    TypeMismatch,
    ChecksumMismatch,
    InvalidExtension,
    InvalidGroup,
    LengthOverflow,
};

struct ParsedFrame
{
    FrameHeader header;
    // Stored payload: the clear part followed by the transformed part.
    std::span<const uint8_t> payload;
    FrameChunkId             chunk_id;
    // Low 48 bits of the writer's Unix time in milliseconds. Debug information
    // only: no CRC covers it and nothing may depend on it.
    uint64_t write_time_debug_ms = 0;
    size_t   physical_length     = 0;

    [[nodiscard]] std::span<const uint8_t> clear_part() const
    {
        return payload.first(header.clear_bytes);
    }

    [[nodiscard]] std::span<const uint8_t> stored_body() const
    {
        return payload.subspan(header.clear_bytes);
    }
};

[[nodiscard]] inline std::optional<FrameType> frame_type(uint8_t value)
{
    if (value < static_cast<uint8_t>(FrameType::Wal) || value > static_cast<uint8_t>(FrameType::DatasetShared)) {
        return std::nullopt;
    }
    return static_cast<FrameType>(value);
}

// A footer id for data that is not on a chunk. `high` keeps its low 56 bits.
[[nodiscard]] constexpr FrameChunkId local_frame_id(uint64_t high, uint64_t low)
{
    return {.high = (static_cast<uint64_t>(kLocalFrameIdType) << 56U) | (high & ((uint64_t{1} << 56U) - 1)),
            .low  = low};
}

// A frame on a chunk carries that chunk's type; a local id leaves it to the writer.
[[nodiscard]] inline bool frame_type_matches_id(FrameType type, FrameChunkId id)
{
    const auto id_type = static_cast<uint8_t>(id.high >> 56U);
    return id_type == kLocalFrameIdType || id_type == static_cast<uint8_t>(type);
}

// Relations between header fields that hold for every frame.
[[nodiscard]] inline FrameError validate_frame_header(const FrameHeader &header)
{
    const size_t capacity = kMaxFrameBytes - header.header_bytes() - kFrameFooterBytes;
    const size_t stored   = header.stored_bytes;
    const size_t clear    = header.clear_bytes;
    const size_t raw      = header.raw_bytes;
    if (header.padding_length != 0 &&
        (!is_shared_object_frame(header.type) || header.extension.kind != FrameExtensionKind::None || clear != 0)) {
        return FrameError::InvalidExtension;
    }
    if (stored + header.padding_length > capacity) {
        return FrameError::FrameTooLarge;
    }
    if (clear > stored) {
        return FrameError::InvalidPayloadLengths;
    }
    if (header.codec == FrameCodec::None ? raw != stored - clear : (raw <= stored - clear || clear + raw > capacity)) {
        return FrameError::InvalidPayloadLengths;
    }
    if ((header.extension.kind == FrameExtensionKind::First &&
         (header.extension.value == 0 || header.extension.count == 0)) ||
        (header.extension.kind == FrameExtensionKind::Continuation && header.extension.count == 0)) {
        return FrameError::InvalidGroup;
    }
    return FrameError::Ok;
}

[[nodiscard]] inline uint16_t read_u16_le(const uint8_t *data)
{
    return static_cast<uint16_t>(data[0]) | (static_cast<uint16_t>(data[1]) << 8U);
}

[[nodiscard]] inline uint32_t read_u32_le(const uint8_t *data)
{
    return static_cast<uint32_t>(data[0]) | (static_cast<uint32_t>(data[1]) << 8U) |
           (static_cast<uint32_t>(data[2]) << 16U) | (static_cast<uint32_t>(data[3]) << 24U);
}

[[nodiscard]] inline uint64_t read_u64_le(const uint8_t *data)
{
    uint64_t value = 0;
    for (uint32_t i = 0; i != 8; ++i) {
        value |= static_cast<uint64_t>(data[i]) << (i * 8U);
    }
    return value;
}

[[nodiscard]] inline uint64_t read_u64_be(const uint8_t *data)
{
    uint64_t value = 0;
    for (uint32_t i = 0; i != 8; ++i) {
        value = (value << 8U) | data[i];
    }
    return value;
}

inline void append_u16_le(std::vector<uint8_t> *out, uint16_t value)
{
    out->push_back(static_cast<uint8_t>(value));
    out->push_back(static_cast<uint8_t>(value >> 8U));
}

inline void append_u32_le(std::vector<uint8_t> *out, uint32_t value)
{
    for (uint32_t i = 0; i != 4; ++i) {
        out->push_back(static_cast<uint8_t>(value >> (i * 8U)));
    }
}

inline void append_u64_le(std::vector<uint8_t> *out, uint64_t value)
{
    for (uint32_t i = 0; i != 8; ++i) {
        out->push_back(static_cast<uint8_t>(value >> (i * 8U)));
    }
}

inline void append_u64_be(std::vector<uint8_t> *out, uint64_t value)
{
    for (int shift = 56; shift >= 0; shift -= 8) {
        out->push_back(static_cast<uint8_t>(value >> shift));
    }
}

} // namespace crowdb::protocol
