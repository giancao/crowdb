// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// Durable Local mapping segment images contain PID-to-page-segment-location entries
// and empty slots. Page segments group the referenced page frame bytes.
// Root catalog encoding and validation are separate metadata operations. Recovery
// validates each word before constructing typed page block descriptors.
//
// A directory records each live mapping segment's generation, image location and CRC.
// The existing on-disk encoding is independent of the mutable mapping test
// model.
#pragma once

#include "crowdb-tree/status.h"

#include <cstdint>
#include <vector>

namespace crowdb::tree
{

// ── Mapping segment image ─────────────────────────────────────────────

inline constexpr uint16_t kMappingFormatVersion        = 3;
inline constexpr size_t   kMappingImageHeaderBytes     = 32;
inline constexpr size_t   kMappingDirectoryHeaderBytes = 12;
inline constexpr size_t   kMappingDirectoryEntryBytes  = 32;

struct MappingSegmentImageHeader
{
    uint16_t format_version = 0;
    uint16_t flags          = 0;
    uint64_t seg_idx        = 0;
    uint64_t generation     = 0;
    uint32_t slot_count     = 0;
    uint32_t live_count     = 0;
};

// Appends the image payload. The enclosing PageIndex frame protects these bytes.
void encode_segment_image(const MappingSegmentImageHeader &hdr, const std::vector<uint64_t> &words,
                          std::vector<uint8_t> *out);

// Decodes the logical image at the start of a potentially IU-padded buffer.
Status decode_segment_image(const uint8_t *buf, size_t len, MappingSegmentImageHeader *hdr_out,
                            std::vector<uint64_t> *words_out);

[[nodiscard]] constexpr size_t segment_image_encoded_size(uint32_t slot_count)
{
    return kMappingImageHeaderBytes + (static_cast<size_t>(slot_count) * sizeof(uint64_t));
}

// ── Mapping segment directory ──────────────────────────────────────────

struct DirEntry
{
    uint64_t seg_idx    = 0;
    uint64_t generation = 0;
    uint64_t image_addr = 0;
    uint32_t image_len  = 0; // logical (unpadded) length of the mapping segment image
    uint32_t image_crc  = 0; // CRC from the image frame footer
};

// Encodes the full directory (every live mapping segment). Appends to `*out`.
void encode_segment_directory(const std::vector<DirEntry> &entries, std::vector<uint8_t> *out);

Status decode_segment_directory(const uint8_t *buf, size_t len, std::vector<DirEntry> *entries_out);

} // namespace crowdb::tree
