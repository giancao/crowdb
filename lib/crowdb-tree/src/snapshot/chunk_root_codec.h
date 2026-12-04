// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "page_store/chunk/chunk_page_block.h"
#include "snapshot/readable_page_catalog.h"

namespace crowdb::tree
{
inline constexpr size_t kChunkMappingSegmentEntryLimit  = 64;
inline constexpr size_t kChunkPageEntryReferenceLimit   = 4096;
inline constexpr size_t kChunkMappingSegmentHeaderBytes = 64;
inline constexpr size_t kChunkPageMarkBytes             = 32;
inline constexpr size_t kChunkPageEntryBytes            = 128;
inline constexpr size_t kChunkRootHeaderBytes           = 240;
inline constexpr size_t kChunkRootEntryBytes            = 96;
inline constexpr size_t kChunkMappingSegmentWindowBytes =
    kChunkMappingSegmentHeaderBytes + 4 + (kChunkMappingSegmentEntryLimit * kChunkPageMarkBytes) +
    (kChunkMappingSegmentEntryLimit * (kChunkPageEntryBytes + (16 * kChunkPageEntryReferenceLimit)));

struct ChunkRootIdentity
{
    uint64_t tree              = 0;
    uint64_t root_generation   = 0;
    uint64_t owner_epoch       = 0;
    uint64_t snapshot_sequence = 0;
    uint64_t page_generation   = 0;
    uint64_t coverage          = 0;
    uint64_t gc_floor          = 0;
    uint64_t root_page_id      = kInvalidPageId;
    uint64_t next_page_id      = 0;
    uint64_t wal_replay_offset = 0;
    // Committer's wall clock; the age of this root for retention. Zero is
    // stamped when the manifest is encoded.
    uint64_t commit_time_ms = 0;
};

// A mapping segment encoded in a PageIndex pack. Its entries locate individual
// page frames in BtreePage packs; page segments group that frame storage.
// The B-tree's own index pages are page data.
struct ChunkMappingSegmentRef
{
    uint64_t                  first_page  = 0;
    uint64_t                  last_page   = 0;
    uint64_t                  frame_count = 0;
    detail::ChunkFixedPackRef pack;
};

struct ChunkRootManifest
{
    explicit ChunkRootManifest(const std::shared_ptr<AllocationBudget> &budget)
        : indexes(detail::ReservationAllocator<ChunkMappingSegmentRef>(budget))
    {
    }

    ChunkRootIdentity                              identity;
    uint64_t                                       frame_count        = 0;
    uint64_t                                       stored_references  = 0;
    uint64_t                                       dependency_entries = 0;
    std::optional<IndexSummary>                    root_summary       = std::nullopt;
    std::optional<detail::ChunkFixedPackRef>       summaries          = std::nullopt;
    detail::ReservedVector<ChunkMappingSegmentRef> indexes;
};

using ChunkMetadataBytes = detail::ReservedVector<uint8_t>;

// Where a page frame was stored. A mapping segment that takes over from the
// one an older root listed records the places that one listed and it no
// longer lists: the pages rewritten elsewhere and the pages that left the
// tree. Once the older root is retired no retained root lists them.
struct ChunkPageMark
{
    detail::ChunkId chunk;
    uint64_t        offset = 0;
    uint32_t        length = 0;

    friend bool operator==(const ChunkPageMark &, const ChunkPageMark &) = default;
};

// The marks of one mapping segment. `known` is false when its writer did not
// have the entries of the segment it took over from; whoever retires the
// older root then compares the two segments itself.
struct ChunkPageMarks
{
    bool                                                      known = true;
    size_t                                                    count = 0;
    std::array<ChunkPageMark, kChunkMappingSegmentEntryLimit> places{};

    [[nodiscard]] std::span<const ChunkPageMark> span() const noexcept
    {
        return std::span(places).first(count);
    }
};

Status encode_chunk_root(const ChunkRootManifest &root, ChunkMetadataBytes *out);
Status decode_chunk_root(std::span<const uint8_t> bytes, uint64_t tree, uint64_t exact_generation,
                         ChunkRootManifest *out);
// Commit time of an encoded root manifest of the current format, read without
// decoding its directory. False when the bytes are not such a manifest.
[[nodiscard]] bool chunk_root_commit_time(std::span<const uint8_t> bytes, uint64_t *commit_time_ms) noexcept;
// The epoch of the writer that committed such a manifest and its durable
// coverage, read the same way.
[[nodiscard]] bool chunk_root_frontier(std::span<const uint8_t> bytes, uint64_t *owner_epoch,
                                       uint64_t *coverage) noexcept;
Status encode_chunk_mapping_segment(const ChunkRootIdentity &identity, uint64_t ordinal,
                                    std::span<const DurableCapturedFrame *const> frames, const ChunkPageMarks &marks,
                                    ChunkMetadataBytes *out);

// Parsing does no I/O or pin registration. Callers acquire exact pack pins on
// the backend lane before turning these records into readable PageBlockRefs.
struct ChunkPageEntry
{
    uint64_t                  page_id        = 0;
    page_type                 type           = page_type::kLeafBase;
    uint32_t                  frame_bytes    = 0;
    uint32_t                  logical_bytes  = 0;
    uint64_t                  next_overflow  = kInvalidPageId;
    uint32_t                  overflow_bytes = 0;
    detail::ChunkFixedPackRef pack;
    std::span<const uint8_t>  stored_reference_words;
};

// `offset` receives where the entries start, behind the marks.
Status decode_chunk_mapping_segment_header(std::span<const uint8_t> bytes, const ChunkRootIdentity &identity,
                                           uint64_t ordinal, uint64_t *count, size_t *offset);
// The marks of a mapping segment and the generation of the root that wrote
// it. The marks describe the segment that root's predecessor listed.
Status decode_chunk_page_marks(std::span<const uint8_t> bytes, uint64_t *generation, ChunkPageMarks *out);
Status decode_chunk_page_entry(std::span<const uint8_t> bytes, size_t *offset, ChunkPageEntry *out);
} // namespace crowdb::tree
