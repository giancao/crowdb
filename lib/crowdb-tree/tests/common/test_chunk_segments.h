// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "common/test_tree_core_chunk.h"
#include "page_store/chunk/chunk_frame.h"
#include "snapshot/chunk_root_codec.h"

#include <map>
#include <set>
#include <tuple>

namespace crowdb::tree::test_chunk
{
// A place in a chunk: the two halves of the chunk id and the offset.
using Place = std::tuple<uint64_t, uint64_t, uint64_t>;

// One mapping segment as it is on storage.
struct StoredSegment
{
    uint64_t        first      = 0;
    uint64_t        last       = 0;
    uint64_t        written_by = 0;
    bool            known      = false;
    std::set<Place> marks;
    std::set<Place> places;
    Place           self;
    // What each listed place and the segment itself take from their chunks.
    std::map<Place, uint64_t> bytes;
    uint64_t                  self_bytes = 0;
};

// Every mapping segment of the root at `generation`, read back from storage.
inline std::vector<StoredSegment> stored_segments(test_chunk::TestCoreChunk &test, uint64_t generation)
{
    auto                      &backend = test.backend;
    const auto                 budget  = backend.credits.credits.reservation();
    ChunkRootManifest          root(budget);
    std::vector<StoredSegment> segments;
    EXPECT_TRUE(decode_chunk_root(backend.catalog->committed_manifest, 19, generation, &root).ok());
    // The fixture replaces its catalog when the tree is reopened.
    backend.domain->catalog = backend.catalog;
    for (size_t ordinal = 0; ordinal < root.indexes.size(); ++ordinal) {
        const auto          &index = root.indexes[ordinal];
        detail::ChunkStageId pin;
        detail::ChunkId      unused;
        EXPECT_TRUE(backend.ids->next(PagePurpose::kPageIndex, &pin, &unused).ok());
        std::shared_ptr<const ChunkPageBlock> pack;
        EXPECT_TRUE(pin_chunk_page_block(backend.domain, index.pack, pin, budget, &pack).ok());
        std::vector<uint8_t> bytes(index.pack.length);
        EXPECT_TRUE(read_chunk_page_block(*pack, bytes, budget).ok());
        StoredSegment segment;
        segment.first = index.first_page;
        segment.last  = index.last_page;
        ChunkPageMarks marks;
        EXPECT_TRUE(decode_chunk_page_marks(bytes, &segment.written_by, &marks).ok());
        segment.known      = marks.known;
        segment.self       = {index.pack.chunk.high, index.pack.chunk.low, index.pack.offset};
        segment.self_bytes = detail::chunk_allocated_length(index.pack.length, PagePurpose::kPageIndex);
        for (const auto &mark : marks.span()) {
            EXPECT_TRUE(segment.marks.emplace(mark.chunk.high, mark.chunk.low, mark.offset).second);
        }
        uint64_t count  = 0;
        size_t   offset = 0;
        EXPECT_TRUE(decode_chunk_mapping_segment_header(bytes, root.identity, ordinal, &count, &offset).ok());
        for (uint64_t entry = 0; entry < count; ++entry) {
            ChunkPageEntry parsed;
            EXPECT_TRUE(decode_chunk_page_entry(bytes, &offset, &parsed).ok());
            EXPECT_TRUE(
                segment.places.emplace(parsed.pack.chunk.high, parsed.pack.chunk.low, parsed.pack.offset).second);
            segment.bytes[{parsed.pack.chunk.high, parsed.pack.chunk.low, parsed.pack.offset}] =
                detail::chunk_allocated_length(parsed.pack.length, PagePurpose::kBtreePage);
        }
        segments.push_back(std::move(segment));
    }
    return segments;
}

// Everything the root at `generation` keeps in chunks, with what each piece
// takes from its chunk: the pages its segments list, the segments
// themselves and its summary pack.
inline std::map<Place, uint64_t> stored_places(test_chunk::TestCoreChunk &test, uint64_t generation)
{
    std::map<Place, uint64_t> all;
    for (const auto &segment : stored_segments(test, generation)) {
        all.insert(segment.bytes.begin(), segment.bytes.end());
        all[segment.self] = segment.self_bytes;
    }
    ChunkRootManifest root(test.backend.credits.credits.reservation());
    EXPECT_TRUE(decode_chunk_root(test.backend.catalog->committed_manifest, 19, generation, &root).ok());
    if (root.summaries) {
        all[{root.summaries->chunk.high, root.summaries->chunk.low, root.summaries->offset}] =
            detail::chunk_allocated_length(root.summaries->length, PagePurpose::kPageIndex);
    }
    return all;
}

// What retiring `older` has to clear when `newer` is the root after it.
inline std::map<Place, uint64_t> dropped_places(const std::map<Place, uint64_t> &older,
                                                const std::map<Place, uint64_t> &newer)
{
    std::map<Place, uint64_t> dropped;
    for (const auto &[place, bytes] : older) {
        if (!newer.contains(place)) {
            dropped.emplace(place, bytes);
        }
    }
    return dropped;
}

// Units of every chunk that are written and not cleared.
inline uint64_t live_units(const TestRootTransport &transport)
{
    uint64_t total = 0;
    for (const auto &[external, internal] : transport.ids) {
        (void)external;
        total += transport.memory.live_units(internal);
    }
    return total;
}
} // namespace crowdb::tree::test_chunk
