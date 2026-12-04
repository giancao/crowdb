// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// Clears what retired roots leave behind on a Chunk page store and has the
// host forget them.

#pragma once

#include "page_store/chunk/chunk_page_block.h"
#include "snapshot/chunk_root_codec.h"

#include <vector>

namespace crowdb::tree
{
struct ChunkRootRetirementResult
{
    // Retired roots the host forgot in this run.
    uint64_t roots_forgotten = 0;
    // Of the roots this run went through, those whose places were cleared.
    uint64_t roots_cleared = 0;
    // Range deletions sent, one per chunk unless a chunk had more ranges
    // than one request carries, and what they covered.
    uint64_t range_deletions = 0;
    uint64_t ranges_cleared  = 0;
    uint64_t bytes_cleared   = 0;
    // Mapping segments read to find the places.
    uint64_t segments_read = 0;
    // Retired roots are left for the next run.
    bool more = false;
};

namespace chunk_retirement
{
// A mapping segment of a retired root that the root after it does not carry
// over, and the segments of that root whose page ranges meet its own: `count`
// of them starting at `newer`.
struct Replaced
{
    size_t older = 0;
    size_t newer = 0;
    size_t count = 0;
};

// How the places such a segment leaves behind are found.
enum class Source : uint8_t {
    // No segment of the newer root meets it: every place it lists.
    kEverything,
    // One segment starts in its range and took over from it: that one's
    // marks, when its writer was the root right after and could tell.
    kMarks,
    // Otherwise what it lists and the meeting segments do not list for the
    // same page.
    kCompare,
};

// The segments of `older` that `newer` does not carry over, in page order.
void replaced_segments(const ChunkRootManifest &older, const ChunkRootManifest &newer, std::vector<Replaced> *out);
[[nodiscard]] Source source(const ChunkRootManifest &older, const ChunkRootManifest &newer,
                            const Replaced &segment) noexcept;
// The bytes a pack occupies in its chunk: whole bitmap units.
[[nodiscard]] detail::ChunkByteRange pack_range(const detail::ChunkFixedPackRef &pack) noexcept;
} // namespace chunk_retirement

// One run over the roots the host retired and still stores. For each of
// them, oldest first, it compares the directory of the root with that of the
// root after it, reads the marks (or the segments themselves where there are
// no marks), and collects the ranges nobody lists any more: the replaced
// mapping segments, the pages they listed and the newer root dropped, and a
// replaced summary pack. The ranges of all the roots of the run are cleared
// with one request per chunk, and only then is the host asked to forget the
// roots: a run that fails or stops leaves their manifests, and the next run
// starts over.
//
// A place is cleared only when the Tree itself cannot still read it: the
// root after the retired one is not later than `caught_up`, the newest root
// the pages this process holds in memory have caught up with. The collection
// does not ask the host to retire past that root, so this only turns away
// roots that someone else retired; such a root is forgotten without
// clearing, and its stages go when their last reference does. A reader that
// holds an older root without a generation pin is not considered: what it
// reads may be cleared under it.
class ChunkRootRetirement : public std::enable_shared_from_this<ChunkRootRetirement>
{
    struct ConstructionKey
    {
    };

  public:
    // Roots one run goes through, and the ranges it collects before it
    // clears and forgets what it has.
    static constexpr size_t kMaxRoots  = 16;
    static constexpr size_t kMaxRanges = 65536;

    ChunkRootRetirement(ConstructionKey /*unused*/, std::shared_ptr<const PageChunkStoreDomain> domain,
                        uint64_t caught_up, std::shared_ptr<AllocationBudget> budget);
    static Status create(std::shared_ptr<const PageChunkStoreDomain> domain, uint64_t caught_up,
                         std::shared_ptr<AllocationBudget> budget, std::shared_ptr<ChunkRootRetirement> *out,
                         SparsePageStrips *candidates = nullptr);
    // One bounded step: one catalog call, one segment read or one range
    // deletion. The caller repeats until done() or a failure.
    void submit_step(bool stopped, AsyncCompletion complete) noexcept;

    [[nodiscard]] bool done() const noexcept
    {
        return phase_ == Phase::kDone;
    }

    [[nodiscard]] const ChunkRootRetirementResult &result() const noexcept
    {
        return result_;
    }

  private:
    enum class Phase : uint8_t { kList, kOlder, kNewer, kSegment, kClear, kForget, kDone };
    using Step = void (ChunkRootRetirement::*)(Status);

    // A range of one chunk that no retained root lists.
    struct Place
    {
        detail::ChunkId        chunk;
        detail::ChunkByteRange range;
    };

    // A page and where a mapping segment keeps it.
    struct Listed
    {
        uint64_t        page = 0;
        detail::ChunkId chunk;
        uint64_t        offset = 0;
        uint32_t        length = 0;
    };

    template <Step step> AsyncCompletion                  then();
    template <Step step> detail::ChunkTransportCompletion transport_then();
    template <Step step> void                             run(Status &status) noexcept;
    template <Step next> void                             read(const ChunkRootManifest &root, size_t index);

    void   step_done(Status status);
    void   fail(Status status);
    void   unreadable(Status status);
    void   listed(Status status);
    void   older_loaded(Status status);
    void   newer_loaded(Status status);
    Status decode_root(uint64_t generation, std::shared_ptr<ChunkRootManifest> *out);
    void   plan();
    void   next_root();
    void   segment();
    void   segment_done();
    void   marks_read(Status status);
    void   meeting_read(Status status);
    void   replaced_read(Status status);
    Status decode_entries(const ChunkRootManifest &root, size_t index, std::vector<Listed> *out);
    void   add(const detail::ChunkFixedPackRef &pack);
    void   clear();
    void   cleared(Status status);
    void   forget();
    void   forgot(Status status);
    void   finish();

    SparsePageStrips                           *candidates_ = nullptr;
    std::shared_ptr<const PageChunkStoreDomain> domain_;
    std::shared_ptr<AllocationBudget>           budget_;
    uint64_t                                    caught_up_ = 0;
    Phase                                       phase_     = Phase::kList;
    AsyncCompletion                             completion_;
    ChunkRootRetirementResult                   result_;

    // The retired roots the host stores are [first_, end_). The run is at
    // generation_; the roots below processed_ are ready to be forgotten and
    // those below floor_ are.
    uint64_t first_      = 0;
    uint64_t end_        = 0;
    uint64_t generation_ = 0;
    uint64_t processed_  = 0;
    uint64_t floor_      = 0;
    uint64_t forgotten_  = 0;
    size_t   roots_      = 0;
    size_t   cleared_    = 0;
    size_t   forgets_    = 0;

    detail::ChunkRootBytes             root_bytes_;
    std::shared_ptr<ChunkRootManifest> older_;
    std::shared_ptr<ChunkRootManifest> newer_;

    // The replaced segments of the root the run is at and the one in work:
    // how many of the segments that meet it are read, and what they list.
    std::vector<chunk_retirement::Replaced> replaced_;
    size_t                                  segment_     = 0;
    size_t                                  meeting_     = 0;
    bool                                    marks_tried_ = false;
    std::vector<Listed>                     kept_;
    detail::ReservedVector<uint8_t>         bytes_;

    // Everything the run collected, and where the current root's part starts.
    std::vector<Place>                  places_;
    size_t                              root_places_ = 0;
    std::vector<detail::ChunkByteRange> ranges_;
    size_t                              clear_at_      = 0;
    size_t                              clear_end_     = 0;
    bool                                chunk_deleted_ = false;
};
} // namespace crowdb::tree
