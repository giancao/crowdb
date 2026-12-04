// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/metadata_codec.h"

#include "crowdb-tree/maptable/mapping_slot.h"

#include <algorithm>
#include <array>

namespace crowdb::tree::snapshot
{
namespace
{
template <class T> void put(std::span<uint8_t> output, size_t offset, T value)
{
    for (size_t i = 0; i < sizeof(T); ++i) {
        output[offset + i] = static_cast<uint8_t>(value >> (8 * i));
    }
}
} // namespace

Status encode_segment_into(const MappingSegmentImageHeader &header, std::span<const uint64_t> words,
                           std::span<uint8_t> output)
{
    if (words.size() != header.slot_count || header.live_count > header.slot_count ||
        output.size() < segment_image_encoded_size(header.slot_count)) {
        return Status::invalid_argument();
    }
    for (const auto word : words) {
        if (!slot_word::is_empty(word) && !slot_word::is_unloaded(word)) {
            return Status::invalid_argument();
        }
    }
    put(output, 0, uint32_t{0x534D5443});
    put(output, 4, kMappingFormatVersion);
    put(output, 6, uint16_t{0});
    put(output, 8, header.seg_idx);
    put(output, 16, header.generation);
    put(output, 24, header.slot_count);
    put(output, 28, header.live_count);
    for (size_t i = 0; i < words.size(); ++i) {
        put(output, kMappingImageHeaderBytes + (i * sizeof(uint64_t)), words[i]);
    }
    return Status::Ok();
}

uint32_t DirectoryEncoder::logical_bytes() const noexcept
{
    return entries_.size() > (UINT32_MAX - kMappingDirectoryHeaderBytes) / kMappingDirectoryEntryBytes
             ? 0
             : static_cast<uint32_t>(kMappingDirectoryHeaderBytes + (entries_.size() * kMappingDirectoryEntryBytes));
}

Status DirectoryEncoder::next(std::span<uint8_t> output, size_t *written)
{
    if (written == nullptr || output.empty() || logical_bytes() == 0) {
        return Status::invalid_argument();
    }
    *written = 0;
    while (*written < output.size() && position_ < logical_bytes()) {
        std::array<uint8_t, 32> piece{};
        size_t                  length = 0;
        size_t                  offset = 0;
        if (position_ < kMappingDirectoryHeaderBytes) {
            put(std::span(piece), 0, uint32_t{0x44535443});
            put(std::span(piece), 4, kMappingFormatVersion);
            put(std::span(piece), 8, static_cast<uint32_t>(entries_.size()));
            length = kMappingDirectoryHeaderBytes;
            offset = position_;
        }
        else {
            const auto &entry = entries_[(position_ - kMappingDirectoryHeaderBytes) / kMappingDirectoryEntryBytes];
            put(std::span(piece), 0, entry.seg_idx);
            put(std::span(piece), 8, entry.generation);
            put(std::span(piece), 16, entry.image_addr);
            put(std::span(piece), 24, entry.image_len);
            put(std::span(piece), 28, entry.image_crc);
            length = kMappingDirectoryEntryBytes;
            offset = (position_ - kMappingDirectoryHeaderBytes) % kMappingDirectoryEntryBytes;
        }
        const auto bytes = std::min(length - offset, output.size() - *written);
        std::copy_n(piece.data() + offset, bytes, output.data() + *written);
        position_ += bytes;
        *written += bytes;
    }
    return Status::Ok();
}
} // namespace crowdb::tree::snapshot
