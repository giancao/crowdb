// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once
#include "btree/index_summary.h"
#include "crowdb-tree/page_store/page_disk_store.h"
#include "crowdb-tree/page_store/page_store.h"

#include <span>
#include <vector>

namespace crowdb::tree::snapshot
{
constexpr uint32_t kCommitRecordMagic        = 0x52435443; // 'CTCR' little-endian
constexpr uint32_t kRootCatalogMagic         = 0x54525443; // 'CTRT' little-endian
constexpr uint32_t kFormatVersion            = 7;
constexpr uint64_t kCommitRecordSlotBytes    = 4096;
constexpr size_t   kCommitRecordContentBytes = 32;
constexpr size_t   kRootCatalogHeaderBytes   = 8;
constexpr size_t   kRootRecordBytes          = 136;

// One of the two alternating slots that holds the commit record of a sequence.
constexpr uint64_t commit_record_slot(uint64_t commit_seq)
{
    return commit_seq % 2 == 0 ? 1 : 0;
}

// Per-store commit record slot size and the start of the page segment and
// mapping segment storage region (the two commit record slots precede it).
inline uint64_t superblock_slot_bytes(uint32_t iu)
{
    return round_up_to_iu(kCommitRecordSlotBytes, iu);
}

inline uint64_t region_base_for(uint32_t iu)
{
    return superblock_slot_bytes(iu) * 2;
}

// One persistent root. Root records live in the root catalog, never at a
// fixed position.
struct RootRecord
{
    uint64_t                    snapshot_seq      = 0;
    uint64_t                    root_page_id      = 0;
    uint64_t                    last_applied_slot = 0;
    uint64_t                    next_page_id      = 0;
    uint64_t                    min_page_id       = 0; // lowest PID of its frames, kInvalidPageId without frames
    uint64_t                    commit_time_ms    = 0; // committer's wall clock
    uint32_t                    segment_slots     = 0; // kMappingSegmentSize at persist time (format guard)
    uint64_t                    segdir_addr       = 0;
    uint32_t                    segdir_len        = 0;
    uint32_t                    segdir_crc        = 0;
    uint64_t                    leaf_count        = 0; // live leaf pages (O(1) gauge, restored on open)
    uint64_t                    inner_count       = 0; // live inner pages (O(1) gauge, restored on open)
    std::optional<IndexSummary> root_summary      = std::nullopt;
    uint64_t                    summaries_addr    = 0;
    uint32_t                    summaries_len     = 0;
    uint32_t                    summaries_crc     = 0;
};

// The commit point: it names the root catalog of one commit and holds no root.
struct CommitRecord
{
    uint64_t commit_seq   = 0;
    uint64_t catalog_addr = 0;
    uint32_t catalog_len  = 0; // content bytes: header plus root records
    uint32_t catalog_crc  = 0; // CRC32C of the content
};

[[nodiscard]] constexpr uint32_t root_catalog_bytes(size_t roots) noexcept
{
    return roots > (UINT32_MAX - kRootCatalogHeaderBytes) / kRootRecordBytes
             ? 0
             : static_cast<uint32_t>(kRootCatalogHeaderBytes + (roots * kRootRecordBytes));
}

// Fills the whole slot: the record's write frame followed by zero bytes.
Status encode_commit_record_into(const CommitRecord &record, std::span<uint8_t> slot);
// The record inside the write frame of slot `slot`. The frame's owner id
// names the slot, so a record copied to the other slot is not accepted.
// `unsupported` reports a well-formed record of another format version.
bool decode_commit_record(std::span<const uint8_t> input, uint64_t slot, CommitRecord *out,
                          bool *unsupported = nullptr);

void encode_root_catalog_header(uint32_t roots, std::span<uint8_t, kRootCatalogHeaderBytes> output);
bool decode_root_catalog_header(std::span<const uint8_t, kRootCatalogHeaderBytes> input, uint32_t *roots);
void encode_root_record(const RootRecord &root, std::span<uint8_t, kRootRecordBytes> output);
bool decode_root_record(std::span<const uint8_t, kRootRecordBytes> input, RootRecord *out);

// Synchronous inspection of the committed catalog: the roots of the newest
// commit record whose catalog verifies, in ascending sequence. Recovery uses
// the asynchronous LocalRecoveryOperation.
Status read_root_catalog(const PageStore &store, uint32_t iu, std::vector<RootRecord> *out,
                         CommitRecord *record = nullptr);
} // namespace crowdb::tree::snapshot
