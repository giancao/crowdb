// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// Mapping-table persistence implementation.

#include "crowdb-tree/maptable/mapping_persist.h"

#include "crowdb-tree/maptable/mapping_slot.h"

namespace crowdb::tree
{

namespace
{

constexpr uint32_t kSegImageMagic = 0x534D5443; // 'CTMS' little-endian byte order
constexpr uint32_t kSegDirMagic   = 0x44535443; // 'CTSD' little-endian byte order

void put_u16(std::vector<uint8_t> *out, uint16_t v)
{
    out->push_back(static_cast<uint8_t>(v & 0xff));
    out->push_back(static_cast<uint8_t>((v >> 8) & 0xff));
}

void put_u32(std::vector<uint8_t> *out, uint32_t v)
{
    for (int i = 0; i < 4; ++i) {
        out->push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xff));
    }
}

void put_u64(std::vector<uint8_t> *out, uint64_t v)
{
    for (int i = 0; i < 8; ++i) {
        out->push_back(static_cast<uint8_t>((v >> (8 * i)) & 0xff));
    }
}

uint16_t get_u16(const uint8_t *p)
{
    return static_cast<uint16_t>(p[0]) | (static_cast<uint16_t>(p[1]) << 8);
}

uint32_t get_u32(const uint8_t *p)
{
    uint32_t v = 0;
    for (int i = 0; i < 4; ++i) {
        v |= static_cast<uint32_t>(p[i]) << (8 * i);
    }
    return v;
}

uint64_t get_u64(const uint8_t *p)
{
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) {
        v |= static_cast<uint64_t>(p[i]) << (8 * i);
    }
    return v;
}

} // namespace

void encode_segment_image(const MappingSegmentImageHeader &hdr, const std::vector<uint64_t> &words,
                          std::vector<uint8_t> *out)
{
    put_u32(out, kSegImageMagic);
    put_u16(out, kMappingFormatVersion);
    put_u16(out, 0);
    put_u64(out, hdr.seg_idx);
    put_u64(out, hdr.generation);
    put_u32(out, hdr.slot_count);
    put_u32(out, hdr.live_count);
    for (uint64_t w : words) {
        put_u64(out, w);
    }
}

Status decode_segment_image(const uint8_t *buf, size_t len, MappingSegmentImageHeader *hdr_out,
                            std::vector<uint64_t> *words_out)
{
    if (len < kMappingImageHeaderBytes) {
        return Status::corruption("segment image: short header");
    }
    if (get_u32(buf) != kSegImageMagic) {
        return Status::corruption("segment image: bad magic");
    }
    const auto version = get_u16(buf + 4);
    const auto flags   = get_u16(buf + 6);
    if (version != kMappingFormatVersion || flags != 0) {
        return Status::corruption("segment image: unsupported format_version");
    }
    const auto seg_idx    = get_u64(buf + 8);
    const auto generation = get_u64(buf + 16);
    const auto slot_count = get_u32(buf + 24);
    const auto live_count = get_u32(buf + 28);
    if (len < segment_image_encoded_size(slot_count) || live_count > slot_count) {
        return Status::corruption("segment image: invalid size or live count");
    }
    const auto *body = buf + kMappingImageHeaderBytes;

    hdr_out->format_version = version;
    hdr_out->flags          = flags;
    hdr_out->seg_idx        = seg_idx;
    hdr_out->generation     = generation;
    hdr_out->slot_count     = slot_count;
    hdr_out->live_count     = live_count;
    words_out->clear();
    words_out->reserve(slot_count);
    for (uint32_t i = 0; i < slot_count; ++i) {
        const uint64_t word = get_u64(body + (static_cast<size_t>(i) * 8));
        if (!slot_word::is_empty(word) && !slot_word::is_unloaded(word)) {
            return Status::corruption("segment image: invalid durable mapping word");
        }
        words_out->push_back(word);
    }
    return Status::Ok();
}

void encode_segment_directory(const std::vector<DirEntry> &entries, std::vector<uint8_t> *out)
{
    put_u32(out, kSegDirMagic);
    put_u16(out, kMappingFormatVersion);
    put_u16(out, 0); // flags, reserved
    put_u32(out, static_cast<uint32_t>(entries.size()));
    for (const DirEntry &e : entries) {
        put_u64(out, e.seg_idx);
        put_u64(out, e.generation);
        put_u64(out, e.image_addr);
        put_u32(out, e.image_len);
        put_u32(out, e.image_crc);
    }
}

Status decode_segment_directory(const uint8_t *buf, size_t len, std::vector<DirEntry> *entries_out)
{
    if (len < kMappingDirectoryHeaderBytes) {
        return Status::corruption("segment directory: short header");
    }
    if (get_u32(buf) != kSegDirMagic) {
        return Status::corruption("segment directory: bad magic");
    }
    const auto version = get_u16(buf + 4);
    if (version != kMappingFormatVersion || get_u16(buf + 6) != 0) {
        return Status::corruption("segment directory: unsupported format_version");
    }
    uint32_t entry_count = get_u32(buf + 8);

    size_t body_bytes = static_cast<size_t>(entry_count) * kMappingDirectoryEntryBytes;
    if (len < kMappingDirectoryHeaderBytes + body_bytes) {
        return Status::corruption("segment directory: short body");
    }
    const uint8_t *body = buf + kMappingDirectoryHeaderBytes;
    entries_out->clear();
    entries_out->reserve(entry_count);
    for (uint32_t i = 0; i < entry_count; ++i) {
        const uint8_t *e = body + (static_cast<size_t>(i) * kMappingDirectoryEntryBytes);
        DirEntry       d;
        d.seg_idx    = get_u64(e);
        d.generation = get_u64(e + 8);
        d.image_addr = get_u64(e + 16);
        d.image_len  = get_u32(e + 24);
        d.image_crc  = get_u32(e + 28);
        entries_out->push_back(d);
    }
    return Status::Ok();
}

} // namespace crowdb::tree
