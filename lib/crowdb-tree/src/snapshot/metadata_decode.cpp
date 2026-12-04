// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/metadata_decode.h"

#include "crowdb-tree/maptable/mapping_slot.h"

#include <algorithm>

namespace crowdb::tree::snapshot
{
namespace
{
template <class T> T get(std::span<const uint8_t> input, size_t offset)
{
    T value = 0;
    for (size_t i = 0; i < sizeof(T); ++i) {
        value |= static_cast<T>(input[offset + i]) << (8 * i);
    }
    return value;
}

} // namespace

Status decode_segment_into(std::span<const uint8_t> input, MappingSegmentImageHeader *header, std::span<uint64_t> words)
{
    if (header == nullptr) {
        return Status::invalid_argument();
    }
    if (input.size() < kMappingImageHeaderBytes || get<uint32_t>(input, 0) != 0x534D5443) {
        return Status::corruption();
    }
    const MappingSegmentImageHeader decoded{.format_version = get<uint16_t>(input, 4),
                                            .flags          = get<uint16_t>(input, 6),
                                            .seg_idx        = get<uint64_t>(input, 8),
                                            .generation     = get<uint64_t>(input, 16),
                                            .slot_count     = get<uint32_t>(input, 24),
                                            .live_count     = get<uint32_t>(input, 28)};
    if (decoded.format_version != kMappingFormatVersion || decoded.flags != 0 ||
        decoded.live_count > decoded.slot_count || input.size() < segment_image_encoded_size(decoded.slot_count)) {
        return Status::corruption();
    }
    if (words.size() < decoded.slot_count) {
        return Status::invalid_argument();
    }
    uint32_t live = 0;
    for (uint32_t i = 0; i < decoded.slot_count; ++i) {
        const auto word = get<uint64_t>(input, kMappingImageHeaderBytes + (static_cast<size_t>(i) * sizeof(uint64_t)));
        if (!slot_word::is_empty(word) && (!slot_word::is_unloaded(word) || slot_word::unloaded_iu_count(word) == 0)) {
            return Status::corruption();
        }
        live += slot_word::is_empty(word) ? 0 : 1;
    }
    if (live != decoded.live_count) {
        return Status::corruption();
    }
    for (uint32_t i = 0; i < decoded.slot_count; ++i) {
        words[i] = get<uint64_t>(input, kMappingImageHeaderBytes + (static_cast<size_t>(i) * sizeof(uint64_t)));
    }
    *header = decoded;
    return Status::Ok();
}

Status directory_entry_count(std::span<const uint8_t> header, uint32_t logical_bytes, uint32_t *count)
{
    if (count == nullptr) {
        return Status::invalid_argument();
    }
    if (header.size() < kMappingDirectoryHeaderBytes || get<uint32_t>(header, 0) != 0x44535443 ||
        get<uint16_t>(header, 4) != kMappingFormatVersion || get<uint16_t>(header, 6) != 0) {
        return Status::corruption();
    }
    const auto entries = get<uint32_t>(header, 8);
    if (kMappingDirectoryHeaderBytes + (uint64_t{entries} * kMappingDirectoryEntryBytes) != logical_bytes) {
        return Status::corruption();
    }
    *count = entries;
    return Status::Ok();
}

DirectoryDecoder::DirectoryDecoder(std::span<DirEntry> entries, uint32_t logical_bytes)
    : entries_(entries),
      logical_bytes_(logical_bytes)
{
    if (logical_bytes < kMappingDirectoryHeaderBytes ||
        (logical_bytes - kMappingDirectoryHeaderBytes) % kMappingDirectoryEntryBytes != 0) {
        error_ = Code::kCorruption;
    }
    else if (entries.size() < (logical_bytes - kMappingDirectoryHeaderBytes) / kMappingDirectoryEntryBytes) {
        error_ = Code::kInvalidArgument;
    }
}

Status DirectoryDecoder::finish() const
{
    if (error_ == Code::kInvalidArgument) {
        return Status::invalid_argument();
    }
    return complete() ? Status::Ok() : Status::corruption();
}

Status DirectoryDecoder::finish_piece(size_t length)
{
    if (length == kMappingDirectoryHeaderBytes) {
        uint32_t count = 0;
        return directory_entry_count(piece_, logical_bytes_, &count);
    }
    const size_t index = ((position_ - kMappingDirectoryHeaderBytes) / kMappingDirectoryEntryBytes) - 1;
    entries_[index]    = {.seg_idx    = get<uint64_t>(piece_, 0),
                          .generation = get<uint64_t>(piece_, 8),
                          .image_addr = get<uint64_t>(piece_, 16),
                          .image_len  = get<uint32_t>(piece_, 24),
                          .image_crc  = get<uint32_t>(piece_, 28)};
    return Status::Ok();
}

Status DirectoryDecoder::next(std::span<const uint8_t> input)
{
    if (error_ != Code::kOk) {
        return finish();
    }
    if (input.size() > logical_bytes_ - position_) {
        error_ = Code::kCorruption;
        return finish();
    }
    while (!input.empty()) {
        const bool   header = position_ < kMappingDirectoryHeaderBytes;
        const size_t length = header ? kMappingDirectoryHeaderBytes : kMappingDirectoryEntryBytes;
        const size_t offset =
            header ? position_ : (position_ - kMappingDirectoryHeaderBytes) % kMappingDirectoryEntryBytes;
        const size_t bytes = std::min(length - offset, input.size());
        std::copy_n(input.data(), bytes, piece_.data() + offset);
        position_ += static_cast<uint32_t>(bytes);
        input = input.subspan(bytes);
        if (offset + bytes == length) {
            const auto status = finish_piece(length);
            if (!status.ok()) {
                error_ = status.code();
                return status;
            }
        }
    }
    return Status::Ok();
}
} // namespace crowdb::tree::snapshot
