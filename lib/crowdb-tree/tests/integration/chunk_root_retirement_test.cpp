// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_segments.h"
#include "page_store/chunk/chunk_collection_operation.h"
#include "page_store/chunk/page_chunk_store_state.h"
#include "snapshot/chunk_root_retirement.h"
#include "snapshot/operation_wait.h"
#include "snapshot/snapshot_baseline.h"

namespace crowdb::tree
{
namespace
{
using test_chunk::dropped_places;
using test_chunk::live_units;
using test_chunk::Place;
using test_chunk::stored_places;

struct Outcome
{
    Status                    status;
    ChunkRootRetirementResult result;
    size_t                    steps = 0;
};

// Runs one retirement to its end or its first failure, for a Tree whose
// pages in memory have caught up with the root at `caught_up`.
Outcome retire(const std::shared_ptr<PageChunkStoreDomain> &domain, const std::shared_ptr<AllocationBudget> &budget,
               uint64_t caught_up)
{
    std::shared_ptr<ChunkRootRetirement> retirement;
    Outcome                              outcome;
    outcome.status = ChunkRootRetirement::create(domain, caught_up, budget, &retirement);
    while (outcome.status.ok() && !retirement->done() && outcome.steps < 100000) {
        Status status = Status::internal_error();
        retirement->submit_step(false, {.context = &status, .complete_fn = +[](void *raw, Status result) {
                                            *static_cast<Status *>(raw) = std::move(result);
                                        }});
        outcome.status = std::move(status);
        ++outcome.steps;
    }
    if (retirement) {
        outcome.result = retirement->result();
    }
    return outcome;
}

// A tree that wrote four roots: a large value, a small key beside it, the
// large value again and the small key again. Replacing the large value drops
// about a hundred and fifty overflow pages over three mapping segments.
struct FourRoots
{
    test_chunk::TestCoreChunk                     test{4096};
    std::map<uint64_t, std::map<Place, uint64_t>> stored;

    FourRoots()
    {
        test.backend.catalog->keep_retired  = true;
        test.backend.catalog->retain_newest = 1;
        EXPECT_TRUE(test.open().ok());
        for (uint64_t generation = 1; generation <= 4; ++generation) {
            Status status;
            if (generation % 2 == 1) {
                status = test.put(generation, large(generation));
            }
            else {
                const Batch batch{.ops = {{.key = "other", .kind = OpKind::kPut, .value = "small"}}};
                status = test.tree->apply(generation, batch);
            }
            EXPECT_TRUE(status.ok()) << status.to_string();
            const auto flushed = test.tree->flush_with_persistent();
            EXPECT_TRUE(flushed.ok()) << flushed.to_string();
            // Each checkpoint installed what it wrote, so the pages in
            // memory have caught up with the root it committed.
            EXPECT_EQ(state()->caught_up_generation.load(), generation);
            stored[generation] = stored_places(test, generation);
        }
        test.backend.domain->catalog = test.backend.catalog;
    }

    static std::string large(uint64_t generation)
    {
        std::string value(600000 + generation, static_cast<char>('a' + generation));
        return value;
    }

    // What retiring the roots [first, last] has to clear, and how many
    // chunks that touches.
    [[nodiscard]] std::map<Place, uint64_t> dropped(uint64_t first, uint64_t last) const
    {
        std::map<Place, uint64_t> all;
        for (auto generation = first; generation <= last; ++generation) {
            const auto part = dropped_places(stored.at(generation), stored.at(generation + 1));
            all.insert(part.begin(), part.end());
        }
        return all;
    }

    static uint64_t units(const std::map<Place, uint64_t> &places)
    {
        uint64_t total = 0;
        for (const auto &[place, bytes] : places) {
            (void)place;
            total += bytes / detail::kChunkBitmapUnitBytes;
        }
        return total;
    }

    static size_t chunks(const std::map<Place, uint64_t> &places)
    {
        std::set<std::pair<uint64_t, uint64_t>> ids;
        for (const auto &[place, bytes] : places) {
            (void)bytes;
            ids.emplace(std::get<0>(place), std::get<1>(place));
        }
        return ids.size();
    }

    [[nodiscard]] Outcome retire(uint64_t caught_up)
    {
        return crowdb::tree::retire(test.backend.domain, test.backend.credits.credits.reservation(), caught_up);
    }

    [[nodiscard]] std::shared_ptr<PageChunkStoreState> state() const
    {
        return std::dynamic_pointer_cast<PageChunkStoreState>(TreeCoreAccess::get(*test.tree)->page_chunk_store());
    }

    void expect_latest_readable()
    {
        test.tree.reset();
        const auto reopened = test.open();
        ASSERT_TRUE(reopened.ok()) << reopened.to_string();
        EXPECT_EQ(test.tree->get_view("key").value().to_string(), large(3));
        EXPECT_EQ(test.tree->get_view("other").value().to_string(), "small");
    }
};
} // namespace

TEST(ChunkRootRetirementPlan, ASegmentTheNewerRootKeepsIsLeftAndAReplacedOneIsPairedByItsPageRange)
{
    const auto        budget = std::shared_ptr<AllocationBudget>{};
    ChunkRootManifest older(budget);
    ChunkRootManifest newer(budget);
    const auto        pack = [](uint64_t chunk, uint64_t offset) {
        return detail::ChunkFixedPackRef{.stage    = {},
                                         .chunk    = detail::ChunkId(uint64_t{3} << 56U, chunk),
                                         .offset   = offset,
                                         .length   = 9000,
                                         .checksum = 0,
                                         .purpose  = PagePurpose::kPageIndex};
    };
    // Four segments. The newer root keeps the first, rewrote the second in
    // place, lost every page of the third and wrote the last one from
    // scratch as two segments that do not line up with it.
    older.indexes.push_back({.first_page = 0, .last_page = 63, .frame_count = 64, .pack = pack(1, 0)});
    older.indexes.push_back({.first_page = 64, .last_page = 127, .frame_count = 64, .pack = pack(1, 12288)});
    older.indexes.push_back({.first_page = 128, .last_page = 191, .frame_count = 64, .pack = pack(1, 24576)});
    older.indexes.push_back({.first_page = 192, .last_page = 255, .frame_count = 64, .pack = pack(1, 36864)});
    newer.indexes.push_back({.first_page = 0, .last_page = 63, .frame_count = 64, .pack = pack(1, 0)});
    newer.indexes.push_back({.first_page = 70, .last_page = 127, .frame_count = 50, .pack = pack(2, 0)});
    newer.indexes.push_back({.first_page = 192, .last_page = 220, .frame_count = 29, .pack = pack(2, 12288)});
    newer.indexes.push_back({.first_page = 221, .last_page = 300, .frame_count = 64, .pack = pack(2, 24576)});

    std::vector<chunk_retirement::Replaced> replaced;
    chunk_retirement::replaced_segments(older, newer, &replaced);
    ASSERT_EQ(replaced.size(), 3U);
    EXPECT_EQ(replaced[0].older, 1U);
    EXPECT_EQ(replaced[0].newer, 1U);
    EXPECT_EQ(replaced[0].count, 1U);
    EXPECT_EQ(chunk_retirement::source(older, newer, replaced[0]), chunk_retirement::Source::kMarks);
    EXPECT_EQ(replaced[1].older, 2U);
    EXPECT_EQ(replaced[1].count, 0U);
    EXPECT_EQ(chunk_retirement::source(older, newer, replaced[1]), chunk_retirement::Source::kEverything);
    EXPECT_EQ(replaced[2].older, 3U);
    EXPECT_EQ(replaced[2].newer, 2U);
    EXPECT_EQ(replaced[2].count, 2U);
    EXPECT_EQ(chunk_retirement::source(older, newer, replaced[2]), chunk_retirement::Source::kCompare);

    // One segment that meets the replaced one but starts before it did not
    // take over from it.
    newer.indexes[1].first_page = 60;
    newer.indexes[0].last_page  = 59;
    newer.indexes[0].pack       = pack(2, 36864);
    chunk_retirement::replaced_segments(older, newer, &replaced);
    ASSERT_EQ(replaced.size(), 4U);
    EXPECT_EQ(replaced[0].count, 2U);
    EXPECT_EQ(chunk_retirement::source(older, newer, replaced[0]), chunk_retirement::Source::kCompare);
    EXPECT_EQ(replaced[1].count, 1U);
    EXPECT_EQ(chunk_retirement::source(older, newer, replaced[1]), chunk_retirement::Source::kCompare);

    // A pack takes whole bitmap units: its frames, rounded up.
    const auto range = chunk_retirement::pack_range(pack(1, 12288));
    EXPECT_EQ(range.offset, 12288U);
    EXPECT_EQ(range.length, detail::chunk_allocated_length(9000, PagePurpose::kPageIndex));
    EXPECT_EQ(range.length % detail::kChunkBitmapUnitBytes, 0U);
}

TEST(ChunkRootRetirement, DroppedPlacesAreClearedWithOneRequestPerChunkBeforeTheRootsAreForgotten)
{
    FourRoots roots;
    auto     &catalog   = *roots.test.backend.catalog;
    auto     &transport = *roots.test.backend.transport;
    EXPECT_EQ(catalog.reclaim_before(19, 4), 3U);
    ASSERT_EQ(catalog.retired_manifests.size(), 3U);
    const auto dropped   = roots.dropped(1, 3);
    const auto live      = live_units(transport);
    const auto deletions = transport.range_deletions;
    ASSERT_GT(dropped.size(), kChunkMappingSegmentEntryLimit);

    const auto outcome = roots.retire(4);
    ASSERT_TRUE(outcome.status.ok()) << outcome.status.to_string();
    // Every place the three roots listed and their successors did not is
    // cleared, and nothing else.
    EXPECT_EQ(live - live_units(transport), FourRoots::units(dropped));
    // The ranges of the three roots went out together: one request for each
    // chunk they fall in.
    EXPECT_EQ(transport.range_deletions - deletions, FourRoots::chunks(dropped));
    EXPECT_EQ(outcome.result.range_deletions, FourRoots::chunks(dropped));
    EXPECT_EQ(outcome.result.bytes_cleared, FourRoots::units(dropped) * detail::kChunkBitmapUnitBytes);
    EXPECT_EQ(outcome.result.roots_cleared, 3U);
    // The host was asked to forget only after that, once, up to the oldest
    // root it keeps.
    EXPECT_EQ(catalog.forget_requests, (std::vector<uint64_t>{4}));
    EXPECT_EQ(outcome.result.roots_forgotten, 3U);
    EXPECT_FALSE(outcome.result.more);
    EXPECT_TRUE(catalog.retired_manifests.empty());
    // Marks spared most reads: a replaced segment with a successor costs one
    // read, one without costs one read of itself.
    EXPECT_GT(outcome.result.segments_read, 0U);

    // A second run finds nothing, and the root that is kept reads back.
    const auto again = roots.retire(4);
    ASSERT_TRUE(again.status.ok());
    EXPECT_EQ(again.result.range_deletions, 0U);
    EXPECT_EQ(catalog.forget_requests.size(), 1U);
    roots.expect_latest_readable();
}

TEST(ChunkRootRetirement, SharedPagesAndIndexPacksRetireWithTheirLastGeneration)
{
    FourRoots roots;
    auto     &test      = roots.test;
    auto     &transport = *test.backend.transport;
    // Compare individual bitmap units even when retirement coalesces adjacent packs.
    const auto expect_cleared = [&](uint64_t generation) {
        std::set<Place> expected;
        const auto      retained = test.backend.catalog->generations();
        for (const auto &[place, length] : roots.stored.at(generation)) {
            if (std::ranges::any_of(retained, [&](uint64_t kept) { return roots.stored.at(kept).contains(place); })) {
                continue;
            }
            const auto &[high, low, offset] = place;
            for (uint64_t byte = 0; byte < length; byte += detail::kChunkBitmapUnitBytes) {
                expected.emplace(high, low, offset + byte);
            }
        }
        std::set<Place> cleared;
        for (const auto &[id, ranges] : transport.cleared_ranges) {
            for (const auto &range : ranges) {
                for (uint64_t byte = 0; byte < range.length; byte += detail::kChunkBitmapUnitBytes) {
                    cleared.emplace(id[0], id[1], range.offset + byte);
                }
            }
        }
        EXPECT_EQ(cleared, expected);
        transport.cleared_ranges.clear();
    };
    // At least one page and one index pack survived the first rewrite and lose
    // their last reference when generation 2 retires.
    std::set<PagePurpose> shared;
    for (const auto &[place, length] : roots.dropped(2, 2)) {
        if (roots.stored.at(1).contains(place)) {
            shared.insert(detail::chunk_purpose({std::get<0>(place), std::get<1>(place)}));
        }
    }
    ASSERT_TRUE(shared.contains(PagePurpose::kBtreePage));
    ASSERT_TRUE(shared.contains(PagePurpose::kPageIndex));

    const auto reopen = [&](uint64_t generation) {
        test.tree.reset();
        const auto status            = test.open(generation);
        test.backend.domain->catalog = test.backend.catalog;
        return status;
    };
    ASSERT_TRUE(test.backend.catalog->pin_generation(19, 1, 2, 2).ok());
    ASSERT_EQ(test.backend.catalog->reclaim_before(19, 3), 1U);
    ASSERT_TRUE(roots.retire(4).status.ok());
    expect_cleared(1);
    ASSERT_TRUE(reopen(2).ok());
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), FourRoots::large(1));
    EXPECT_EQ(test.tree->get_view("other").value().to_string(), "small");
    const auto root_frame = [&] {
        const auto  root = TreeCoreAccess::get(*test.tree)->capture();
        const auto &pack = root->snapshot_baseline->pages->frames.at(root->root_page_id).page_block->chunk->pack;
        return std::pair{
            root->root_page_id, Place{pack.chunk.high, pack.chunk.low, pack.offset}
        };
    };
    const auto [old_pid, old_place] = root_frame();

    ASSERT_TRUE(test.backend.catalog->unpin_generation(19, 1, 2).ok());
    ASSERT_EQ(test.backend.catalog->reclaim_before(19, 3), 1U);
    ASSERT_TRUE(roots.retire(4).status.ok());
    expect_cleared(2);
    EXPECT_EQ(reopen(2).code(), Code::kNotFound);
    ASSERT_TRUE(reopen(3).ok());
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), FourRoots::large(3));
    const auto [new_pid, new_place] = root_frame();
    EXPECT_EQ(new_pid, old_pid);
    EXPECT_NE(new_place, old_place);
    EXPECT_TRUE(roots.dropped(2, 2).contains(old_place));
}

TEST(ChunkRootRetirement, ARootRetiredPastWhatTheTreeHasCaughtUpWithIsForgottenWithoutClearing)
{
    FourRoots roots;
    auto     &catalog   = *roots.test.backend.catalog;
    auto     &transport = *roots.test.backend.transport;
    EXPECT_EQ(catalog.reclaim_before(19, 4), 3U);
    const auto live = live_units(transport);

    // Someone retired three roots, but the pages in memory have only caught
    // up with root 2: they may still read what root 3 and root 4 dropped.
    const auto outcome = roots.retire(2);
    ASSERT_TRUE(outcome.status.ok()) << outcome.status.to_string();
    EXPECT_EQ(live - live_units(transport), FourRoots::units(roots.dropped(1, 1)));
    EXPECT_EQ(outcome.result.roots_cleared, 1U);
    // The other two are forgotten all the same: keeping them would keep
    // their stages too.
    EXPECT_EQ(outcome.result.roots_forgotten, 3U);
    EXPECT_TRUE(catalog.retired_manifests.empty());
    roots.expect_latest_readable();
}

TEST(ChunkRootRetirement, AFailedRunForgetsNothingAndTheNextOneStartsOver)
{
    FourRoots roots;
    auto     &catalog   = *roots.test.backend.catalog;
    auto     &transport = *roots.test.backend.transport;
    EXPECT_EQ(catalog.reclaim_before(19, 4), 3U);
    const auto dropped = roots.dropped(1, 3);
    const auto live    = live_units(transport);

    // The range deletion fails.
    transport.fail_range_deletions = 1;
    auto outcome                   = roots.retire(4);
    EXPECT_EQ(outcome.status.code(), Code::kUnavailable);
    EXPECT_TRUE(outcome.result.more);
    EXPECT_TRUE(catalog.forget_requests.empty());
    EXPECT_EQ(catalog.retired_manifests.size(), 3U);

    // The host cannot forget: the places are cleared, the roots stay.
    catalog.forget_failure = Status::unavailable();
    outcome                = roots.retire(4);
    EXPECT_EQ(outcome.status.code(), Code::kUnavailable);
    EXPECT_EQ(live - live_units(transport), FourRoots::units(dropped));
    EXPECT_EQ(catalog.retired_manifests.size(), 3U);

    // Clearing again changes nothing, and now the roots go.
    catalog.forget_failure = Status::Ok();
    outcome                = roots.retire(4);
    ASSERT_TRUE(outcome.status.ok()) << outcome.status.to_string();
    EXPECT_EQ(live - live_units(transport), FourRoots::units(dropped));
    EXPECT_EQ(outcome.result.roots_forgotten, 3U);
    EXPECT_TRUE(catalog.retired_manifests.empty());
    roots.expect_latest_readable();
}

TEST(ChunkRootRetirement, AHostThatForgetsAsItRetiresHasNothingForTheRun)
{
    FourRoots roots;
    auto     &catalog    = *roots.test.backend.catalog;
    catalog.keep_retired = false;
    const auto deletions = roots.test.backend.transport->range_deletions;
    EXPECT_EQ(catalog.reclaim_before(19, 4), 3U);
    const auto outcome = roots.retire(4);
    ASSERT_TRUE(outcome.status.ok());
    EXPECT_EQ(outcome.steps, 1U);
    EXPECT_EQ(roots.test.backend.transport->range_deletions, deletions);
    EXPECT_TRUE(catalog.forget_requests.empty());
}

// Through the Tree: a collection asks the host to retire only below the
// root the pages in memory have caught up with, clears what those roots
// dropped and has the host forget them. The catalog of this fixture cannot
// list candidates, so the sweep that follows the retirement ends each
// collection with "not supported"; the test looks at what came before it.
TEST(ChunkRootRetirement, ACollectionRetiresOnlyBelowTheRootTheTreeHasCaughtUpWith)
{
    {
        // A page that kept an older place holds the bound where it was.
        FourRoots  roots;
        const auto state = roots.state();
        state->pages_installed(3);
        EXPECT_EQ(state->caught_up_generation.load(), 4U);
        state->caught_up_generation.store(2);
        state->pages_installed(1);
        EXPECT_EQ(state->caught_up_generation.load(), 2U);

        std::shared_ptr<ChunkCollectionOperation> operation;
        ASSERT_TRUE(TreeCoreAccess::get(*roots.test.tree)->prepare_chunk_collection(&operation).ok());
        const auto status = detail::wait_snapshot_operation(operation);
        ASSERT_EQ(status.code(), Code::kNotSupported) << status.to_string();
        // Only root 1 lies below root 2.
        EXPECT_EQ(operation->result().roots_retired, 1U);
        EXPECT_EQ(operation->retirement().roots_forgotten, 1U);
        EXPECT_EQ(operation->retirement().roots_cleared, 1U);
        EXPECT_EQ(operation->retirement().bytes_cleared,
                  FourRoots::units(roots.dropped(1, 1)) * detail::kChunkBitmapUnitBytes);
        EXPECT_EQ(roots.test.backend.catalog->generations(), (std::vector<uint64_t>{2, 3, 4}));
        operation.reset();

        // Once nothing is left behind the next collection takes the rest.
        state->pages_installed(0);
        EXPECT_EQ(state->caught_up_generation.load(), 4U);
        ASSERT_TRUE(TreeCoreAccess::get(*roots.test.tree)->prepare_chunk_collection(&operation).ok());
        ASSERT_EQ(detail::wait_snapshot_operation(operation).code(), Code::kNotSupported);
        EXPECT_EQ(operation->result().roots_retired, 2U);
        EXPECT_EQ(operation->retirement().roots_cleared, 2U);
        EXPECT_EQ(operation->retirement().bytes_cleared,
                  FourRoots::units(roots.dropped(2, 3)) * detail::kChunkBitmapUnitBytes);
        operation.reset();
        EXPECT_EQ(roots.test.tree->get_view("key").value().to_string(), FourRoots::large(3));
        EXPECT_EQ(roots.test.tree->get_view("other").value().to_string(), "small");
    }
    // A store that reopens has caught up with the root it opened with.
    FourRoots roots;
    roots.test.tree.reset();
    const auto reopened = roots.test.open();
    ASSERT_TRUE(reopened.ok()) << reopened.to_string();
    EXPECT_EQ(roots.state()->caught_up_generation.load(), 4U);
    std::shared_ptr<ChunkCollectionOperation> operation;
    ASSERT_TRUE(TreeCoreAccess::get(*roots.test.tree)->prepare_chunk_collection(&operation).ok());
    const auto status = detail::wait_snapshot_operation(operation);
    ASSERT_EQ(status.code(), Code::kNotSupported) << status.to_string();
    EXPECT_EQ(operation->result().roots_retired, 3U);
    EXPECT_EQ(operation->retirement().roots_forgotten, 3U);
    EXPECT_EQ(operation->retirement().roots_cleared, 3U);
    EXPECT_EQ(operation->retirement().bytes_cleared,
              FourRoots::units(roots.dropped(1, 3)) * detail::kChunkBitmapUnitBytes);
    operation.reset();
    EXPECT_EQ(roots.test.tree->get_view("key").value().to_string(), FourRoots::large(3));
    EXPECT_EQ(roots.test.tree->get_view("other").value().to_string(), "small");
}
} // namespace crowdb::tree
