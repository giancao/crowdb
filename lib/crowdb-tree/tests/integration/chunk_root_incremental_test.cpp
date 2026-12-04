// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_root.h"
#include "common/test_chunk_segments.h"
#include "snapshot/chunk_root_codec.h"
#include "snapshot/chunk_root_retirement.h"

namespace crowdb::tree
{
namespace
{
std::shared_ptr<ChunkRootCommit> finish(std::shared_ptr<ChunkRootCommit> operation)
{
    for (size_t step = 0; step < 1000 && !operation->done(); ++step) {
        (void)operation->step();
    }
    EXPECT_TRUE(operation->done());
    EXPECT_TRUE(operation->status().ok()) << operation->status().to_string();
    EXPECT_TRUE(operation->committed());
    return operation;
}

std::shared_ptr<ChunkRootCommit> next(test_chunk::TestRootPageStore                     &test,
                                      const std::shared_ptr<const CapturedDurablePages> &pages,
                                      const std::shared_ptr<const CapturedDurablePages> &baseline,
                                      const std::shared_ptr<const ChunkRootManifest> &previous, uint64_t wal = 4096)
{
    auto identity = previous->identity;
    ++identity.root_generation;
    ++identity.snapshot_sequence;
    identity.root_page_id      = pages->root_page_id;
    identity.next_page_id      = pages->next_page_id;
    identity.owner_epoch       = test.domain->epoch;
    identity.wal_replay_offset = wal;
    std::shared_ptr<ChunkRootCommit> operation;
    const auto                       status =
        ChunkRootCommit::create(pages, test.domain, test.ids, identity, test.credits.credits.reservation(),
                                test.credits.credits.reservation(), &operation, previous, baseline);
    EXPECT_TRUE(status.ok()) << status.to_string();
    return status.ok() ? finish(std::move(operation)) : nullptr;
}

std::shared_ptr<CapturedDurablePages> inherit(test_chunk::TestRootPageStore &test, const CapturedDurablePages &source)
{
    auto pages = detail::reserved_shared<CapturedDurablePages>(test.credits.credits.reservation(),
                                                               test.credits.credits.reservation());
    pages->frames.inherit(source.frames);
    pages->page_store_id = source.page_store_id;
    pages->generation    = source.generation;
    pages->coverage      = source.coverage;
    pages->root_page_id  = source.root_page_id;
    pages->next_page_id  = source.next_page_id;
    return pages;
}

// Adds the page ids [first, last] that a later flush allocated.
void append(CapturedDurablePages &pages, const CapturedDurablePages &source, uint64_t first, uint64_t last)
{
    for (auto pid = first; pid <= last; ++pid) {
        pages.frames.insert_or_assign(pid, source.frames.at(pid));
    }
    pages.next_page_id = last + 1;
}

// How many entries the mapping segment at `ordinal` of `root` holds on storage.
uint64_t stored_entries(test_chunk::TestRootPageStore &test, const ChunkRootManifest &root, size_t ordinal)
{
    detail::ChunkStageId pin;
    detail::ChunkId      unused;
    EXPECT_TRUE(test.ids->next(PagePurpose::kPageIndex, &pin, &unused).ok());
    std::shared_ptr<const ChunkPageBlock> pack;
    EXPECT_TRUE(
        pin_chunk_page_block(test.domain, root.indexes[ordinal].pack, pin, test.credits.credits.reservation(), &pack)
            .ok());
    std::vector<uint8_t> bytes(pack->pack.length);
    EXPECT_TRUE(read_chunk_page_block(*pack, bytes, test.credits.credits.reservation()).ok());
    uint64_t count  = 0;
    size_t   offset = 0;
    EXPECT_TRUE(decode_chunk_mapping_segment_header(bytes, root.identity, ordinal, &count, &offset).ok());
    return count;
}

// The marks the mapping segment at `ordinal` of `root` holds on storage.
ChunkPageMarks stored_marks(test_chunk::TestRootPageStore &test, const ChunkRootManifest &root, size_t ordinal)
{
    detail::ChunkStageId pin;
    detail::ChunkId      unused;
    EXPECT_TRUE(test.ids->next(PagePurpose::kPageIndex, &pin, &unused).ok());
    std::shared_ptr<const ChunkPageBlock> pack;
    EXPECT_TRUE(
        pin_chunk_page_block(test.domain, root.indexes[ordinal].pack, pin, test.credits.credits.reservation(), &pack)
            .ok());
    std::vector<uint8_t> bytes(pack->pack.length);
    EXPECT_TRUE(read_chunk_page_block(*pack, bytes, test.credits.credits.reservation()).ok());
    ChunkPageMarks marks;
    uint64_t       written_by = 0;
    EXPECT_TRUE(decode_chunk_page_marks(bytes, &written_by, &marks).ok());
    // A segment names the root that wrote it; a reused one names an older root.
    EXPECT_LE(written_by, root.identity.root_generation);
    return marks;
}

// Where `pages` keeps the frame of `pid`.
ChunkPageMark place_of(const CapturedDurablePages &pages, uint64_t pid)
{
    const auto &pack = pages.frames.at(pid).page_block->chunk->pack;
    return {.chunk = pack.chunk, .offset = pack.offset, .length = pack.length};
}
} // namespace

TEST(ChunkRootIncremental, ARewrittenSegmentMarksThePlacesItNoLongerLists)
{
    test_chunk::TestRootPageStore test;
    const auto                    original = test.pages(129);
    const auto                    prior    = finish(test.commit(original))->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 3U);
    // The fixture's first root is generation 7 and was written without the
    // root before it, so its segments say that their writer could not tell.
    for (size_t ordinal = 0; ordinal < 3; ++ordinal) {
        const auto marks = stored_marks(test, *prior, ordinal);
        EXPECT_FALSE(marks.known);
        EXPECT_EQ(marks.count, 0U);
    }
    // Pages 0 and 1 are written elsewhere and page 5 leaves the tree.
    auto       pages        = inherit(test, *original);
    const auto replacements = test.pages(2);
    pages->frames.insert_or_assign(0, replacements->frames.at(0));
    pages->frames.insert_or_assign(1, replacements->frames.at(1));
    pages->frames.erase(5);
    const auto second = next(test, pages, original, prior);
    ASSERT_TRUE(second);
    const auto root = second->manifest();
    ASSERT_TRUE(root);
    ASSERT_EQ(root->indexes.size(), 3U);
    ASSERT_NE(root->indexes[0].pack.stage, prior->indexes[0].pack.stage);
    // The new copy of the first segment names the three old places, in page
    // order; the places it still lists are not among them.
    const auto marks = stored_marks(test, *root, 0);
    EXPECT_TRUE(marks.known);
    ASSERT_EQ(marks.count, 3U);
    EXPECT_EQ(marks.places[0], place_of(*original, 0));
    EXPECT_EQ(marks.places[1], place_of(*original, 1));
    EXPECT_EQ(marks.places[2], place_of(*original, 5));
    EXPECT_NE(marks.places[0], place_of(*pages, 0));
    // The other segments are the copies the first root wrote.
    EXPECT_EQ(root->indexes[1].pack.stage, prior->indexes[1].pack.stage);
    EXPECT_EQ(root->indexes[2].pack.stage, prior->indexes[2].pack.stage);
}

TEST(ChunkRootIncremental, ASegmentWrittenWithoutThePreviousEntriesSaysItCouldNotTell)
{
    test_chunk::TestRootPageStore test;
    const auto                    original = test.pages(70);
    const auto                    prior    = finish(test.commit(original))->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 2U);
    auto       pages       = inherit(test, *original);
    const auto replacement = test.pages(1);
    pages->frames.insert_or_assign(0, replacement->frames.at(0));
    // No baseline: the writer does not hold what the previous root listed.
    const auto second = next(test, pages, nullptr, prior);
    ASSERT_TRUE(second);
    const auto root = second->manifest();
    ASSERT_EQ(root->indexes.size(), 2U);
    for (size_t ordinal = 0; ordinal < 2; ++ordinal) {
        EXPECT_NE(root->indexes[ordinal].pack.stage, prior->indexes[ordinal].pack.stage);
        const auto marks = stored_marks(test, *root, ordinal);
        EXPECT_FALSE(marks.known);
        EXPECT_EQ(marks.count, 0U);
    }
}

TEST(ChunkRootIncremental, ABaselineThatIsNotThePreviousRootYieldsNoMarks)
{
    test_chunk::TestRootPageStore test;
    const auto                    all      = test.pages(71);
    auto                          original = inherit(test, *all);
    original->frames.erase(40);
    const auto prior = finish(test.commit(original))->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 2U);
    ASSERT_EQ(prior->indexes[0].last_page, 64U);
    auto       pages       = inherit(test, *original);
    const auto replacement = test.pages(1);
    pages->frames.insert_or_assign(0, replacement->frames.at(0));
    pages->frames.erase(70);
    // A baseline with as many pages as the previous root and the same page id
    // bound, but another set of them: one more in the range of the first
    // segment, one fewer in the range of the second.
    auto other = inherit(test, *all);
    other->frames.erase(66);
    const auto second = next(test, pages, other, prior);
    ASSERT_TRUE(second);
    const auto root = second->manifest();
    ASSERT_EQ(root->indexes.size(), 2U);
    for (size_t ordinal = 0; ordinal < 2; ++ordinal) {
        EXPECT_NE(root->indexes[ordinal].pack.stage, prior->indexes[ordinal].pack.stage);
        const auto marks = stored_marks(test, *root, ordinal);
        EXPECT_FALSE(marks.known);
        EXPECT_EQ(marks.count, 0U);
    }
}

TEST(ChunkRootIncremental, TheFirstRootOfATreeHasNothingToMark)
{
    test_chunk::TestRootPageStore test;
    test.catalog->current_generation       = 0; // A tree that has no root yet.
    const auto                       pages = test.pages(70);
    const ChunkRootIdentity          identity{.tree              = 19,
                                              .root_generation   = 1,
                                              .owner_epoch       = test.domain->epoch,
                                              .snapshot_sequence = 1,
                                              .page_generation   = pages->generation,
                                              .coverage          = pages->coverage,
                                              .gc_floor          = 0,
                                              .root_page_id      = pages->root_page_id,
                                              .next_page_id      = pages->next_page_id,
                                              .wal_replay_offset = 4096};
    std::shared_ptr<ChunkRootCommit> operation;
    ASSERT_TRUE(ChunkRootCommit::create(pages, test.domain, test.ids, identity, test.credits.credits.reservation(),
                                        test.credits.credits.reservation(), &operation)
                    .ok());
    const auto root = finish(std::move(operation))->manifest();
    ASSERT_TRUE(root);
    ASSERT_EQ(root->indexes.size(), 2U);
    for (size_t ordinal = 0; ordinal < 2; ++ordinal) {
        const auto marks = stored_marks(test, *root, ordinal);
        EXPECT_TRUE(marks.known);
        EXPECT_EQ(marks.count, 0U);
    }
}

TEST(ChunkRootIncremental, PagesThatJoinTheLastSegmentLeaveNoMark)
{
    test_chunk::TestRootPageStore test;
    const auto                    all      = test.pages(12);
    auto                          original = inherit(test, *all);
    for (uint64_t pid = 10; pid < 12; ++pid) {
        original->frames.erase(pid);
    }
    original->next_page_id = 10;
    const auto prior       = finish(test.commit(original))->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 1U);
    auto pages = inherit(test, *original);
    append(*pages, *all, 10, 11);
    const auto second = next(test, pages, original, prior);
    ASSERT_TRUE(second);
    const auto root = second->manifest();
    ASSERT_EQ(root->indexes.size(), 1U);
    EXPECT_EQ(root->indexes[0].frame_count, 12U);
    const auto marks = stored_marks(test, *root, 0);
    EXPECT_TRUE(marks.known);
    EXPECT_EQ(marks.count, 0U);
}

TEST(ChunkRootIncremental, TwoUpdatesInOneSegmentWriteItOnceAndReuseOtherSegments)
{
    test_chunk::TestRootPageStore test;
    const auto                    original = test.pages(129);
    const auto                    first    = finish(test.commit(original));
    const auto                    prior    = first->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 3U);
    auto       pages        = inherit(test, *original);
    const auto replacements = test.pages(2);
    pages->frames.insert_or_assign(0, replacements->frames.at(0));
    pages->frames.insert_or_assign(1, replacements->frames.at(1));
    const auto allocations = test.transport->ids.size();
    const auto second      = next(test, pages, original, prior);
    ASSERT_TRUE(second);
    const auto root = second->manifest();
    ASSERT_TRUE(root);
    EXPECT_EQ(test.transport->ids.size() - allocations, 1U);
    EXPECT_NE(root->indexes[0].pack.stage, prior->indexes[0].pack.stage);
    EXPECT_EQ(root->indexes[1].pack.stage, prior->indexes[1].pack.stage);
    EXPECT_EQ(root->indexes[2].pack.stage, prior->indexes[2].pack.stage);
    EXPECT_EQ(root->indexes[1].pack.checksum, prior->indexes[1].pack.checksum);
    EXPECT_EQ(root->indexes[1].pack.offset, prior->indexes[1].pack.offset);
    EXPECT_EQ(prior->identity.root_generation, 7U);
    EXPECT_EQ(test.catalog->retained_roots.size(), 2U);
}

TEST(ChunkRootIncremental, DeletingAWholeSegmentKeepsLaterPackIdentityAndBirthOrdinal)
{
    test_chunk::TestRootPageStore test;
    const auto                    original = test.pages(129);
    const auto                    prior    = finish(test.commit(original))->manifest();
    auto                          pages    = inherit(test, *original);
    for (uint64_t pid = 0; pid < 64; ++pid) {
        pages->frames.erase(pid);
    }
    pages->root_page_id    = 64;
    const auto allocations = test.transport->ids.size();
    const auto operation   = next(test, pages, original, prior);
    ASSERT_TRUE(operation);
    const auto root = operation->manifest();
    ASSERT_EQ(root->indexes.size(), 2U);
    EXPECT_EQ(test.transport->ids.size(), allocations);
    EXPECT_EQ(root->indexes[0].pack.stage, prior->indexes[1].pack.stage);
    detail::ChunkStageId pin;
    detail::ChunkId      unused;
    ASSERT_TRUE(test.ids->next(PagePurpose::kPageIndex, &pin, &unused).ok());
    std::shared_ptr<const ChunkPageBlock> pack;
    ASSERT_TRUE(
        pin_chunk_page_block(test.domain, root->indexes[0].pack, pin, test.credits.credits.reservation(), &pack).ok());
    std::vector<uint8_t> bytes(pack->pack.length);
    ASSERT_TRUE(read_chunk_page_block(*pack, bytes, test.credits.credits.reservation()).ok());
    uint64_t count  = 0;
    size_t   offset = 0;
    ASSERT_TRUE(decode_chunk_mapping_segment_header(bytes, root->identity, 0, &count, &offset).ok());
    EXPECT_EQ(count, 64U);
    ChunkPageEntry frame;
    ASSERT_TRUE(decode_chunk_page_entry(bytes, &offset, &frame).ok());
    EXPECT_EQ(frame.page_id, 64U);
    auto wrong = root->identity;
    wrong.tree++;
    EXPECT_EQ(decode_chunk_mapping_segment_header(bytes, wrong, 0, &count, &offset).code(), Code::kCorruption);
    wrong                 = root->identity;
    wrong.root_generation = 6;
    EXPECT_EQ(decode_chunk_mapping_segment_header(bytes, wrong, 0, &count, &offset).code(), Code::kCorruption);
}

TEST(ChunkRootIncremental, UnchangedRootIsZeroMutationButWalChangeCommitsWithReusedIndexes)
{
    test_chunk::TestRootPageStore test;
    const auto                    pages       = test.pages(65);
    const auto                    prior       = finish(test.commit(pages))->manifest();
    const auto                    writes      = test.transport->writes;
    const auto                    allocations = test.transport->ids.size();
    const auto                    begins      = test.catalog->begin_calls;
    const auto                    prepares    = test.catalog->prepare_calls;
    const auto                    acquires    = test.catalog->acquire_calls;
    const auto                    unchanged   = next(test, pages, pages, prior);
    ASSERT_TRUE(unchanged);
    EXPECT_EQ(unchanged->manifest(), prior);
    EXPECT_EQ(unchanged->identity().snapshot_sequence, prior->identity.snapshot_sequence);
    EXPECT_EQ(unchanged->identity().root_generation, prior->identity.root_generation);
    EXPECT_EQ(test.transport->writes, writes);
    EXPECT_EQ(test.transport->ids.size(), allocations);
    EXPECT_EQ(test.catalog->begin_calls, begins);
    EXPECT_EQ(test.catalog->prepare_calls, prepares);
    EXPECT_EQ(test.catalog->acquire_calls, acquires);
    test.catalog->lose_commit = true;
    const auto scalar         = next(test, pages, pages, prior, 8192);
    ASSERT_TRUE(scalar);
    EXPECT_EQ(scalar->identity().snapshot_sequence, prior->identity.snapshot_sequence + 1);
    EXPECT_EQ(scalar->identity().wal_replay_offset, 8192U);
    EXPECT_EQ(test.transport->writes, writes);
    EXPECT_EQ(test.transport->ids.size(), allocations);
    EXPECT_EQ(test.catalog->begin_calls, begins + 1);
    EXPECT_GT(test.catalog->prepare_calls, prepares);
    EXPECT_EQ(scalar->manifest()->indexes[0].pack.stage, prior->indexes[0].pack.stage);
}

TEST(ChunkRootIncremental, OwnerTakeoverCommitsANewRootWhileReusingOldEpochPacks)
{
    test_chunk::TestRootPageStore test;
    const auto                    pages  = test.pages(65);
    const auto                    prior  = finish(test.commit(pages))->manifest();
    const auto                    writes = test.transport->writes;
    test.domain                          = std::make_shared<PageChunkStoreDomain>(*test.domain);
    test.domain->epoch                   = 2;
    test.ids                             = std::make_shared<detail::ChunkRuntimeIds>(2, 23, uint64_t{46} << 32U);
    const auto takeover                  = next(test, pages, pages, prior);
    ASSERT_TRUE(takeover);
    EXPECT_EQ(takeover->identity().owner_epoch, 2U);
    EXPECT_EQ(takeover->identity().root_generation, 8U);
    EXPECT_EQ(takeover->identity().snapshot_sequence, 5U);
    EXPECT_EQ(test.transport->writes, writes);
    EXPECT_EQ(takeover->manifest()->indexes[0].pack.stage, prior->indexes[0].pack.stage);
    EXPECT_EQ(test.catalog->begin_calls, 2U);
}

TEST(ChunkRootIncremental, PageIdsAllocatedLaterFillTheLastSegmentBeforeANewOneStarts)
{
    test_chunk::TestRootPageStore test(1024);
    const auto                    source   = test.pages(140);
    const auto                    original = test.pages(129);
    const auto                    prior    = finish(test.commit(original))->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 3U);
    ASSERT_EQ(prior->indexes[2].frame_count, 1U);
    auto pages = inherit(test, *original);
    append(*pages, *source, 129, 139);
    const auto operation = next(test, pages, original, prior);
    ASSERT_TRUE(operation);
    const auto root = operation->manifest();
    ASSERT_TRUE(root);
    // The eleven new page ids joined the segment that held one entry.
    ASSERT_EQ(root->indexes.size(), 3U);
    EXPECT_EQ(root->indexes[2].first_page, 128U);
    EXPECT_EQ(root->indexes[2].last_page, 139U);
    EXPECT_EQ(root->indexes[2].frame_count, 12U);
    EXPECT_EQ(stored_entries(test, *root, 2), 12U);
    EXPECT_NE(root->indexes[2].pack.stage, prior->indexes[2].pack.stage);
    // The full segments before it are the previous root's own.
    EXPECT_EQ(root->indexes[0].pack.stage, prior->indexes[0].pack.stage);
    EXPECT_EQ(root->indexes[1].pack.stage, prior->indexes[1].pack.stage);
    // The previous root keeps its own last segment.
    EXPECT_EQ(prior->indexes[2].last_page, 128U);
    EXPECT_EQ(stored_entries(test, *prior, 2), 1U);
}

TEST(ChunkRootIncremental, AFullLastSegmentIsReusedAndLaterPageIdsKeepFillingTheOneAfterIt)
{
    test_chunk::TestRootPageStore test(1024);
    const auto                    source   = test.pages(133);
    const auto                    original = test.pages(128);
    const auto                    prior    = finish(test.commit(original))->manifest();
    ASSERT_EQ(prior->indexes.size(), 2U);
    auto second = inherit(test, *original);
    append(*second, *source, 128, 130);
    const auto grown = next(test, second, original, prior)->manifest();
    ASSERT_EQ(grown->indexes.size(), 3U);
    EXPECT_EQ(grown->indexes[1].pack.stage, prior->indexes[1].pack.stage);
    EXPECT_EQ(grown->indexes[2].first_page, 128U);
    EXPECT_EQ(grown->indexes[2].frame_count, 3U);
    auto third = inherit(test, *second);
    append(*third, *source, 131, 132);
    const auto again = next(test, third, second, grown)->manifest();
    // Two commits allocated pages; they share one segment.
    ASSERT_EQ(again->indexes.size(), 3U);
    EXPECT_EQ(again->indexes[2].last_page, 132U);
    EXPECT_EQ(again->indexes[2].frame_count, 5U);
    EXPECT_EQ(stored_entries(test, *again, 2), 5U);
}

TEST(ChunkRootIncremental, PageIdsBeyondTheCapacityOfTheLastSegmentStartANewOne)
{
    test_chunk::TestRootPageStore test(1024);
    const auto                    source   = test.pages(134);
    const auto                    original = test.pages(124);
    const auto                    prior    = finish(test.commit(original))->manifest();
    ASSERT_EQ(prior->indexes.size(), 2U);
    ASSERT_EQ(prior->indexes[1].frame_count, 60U);
    auto pages = inherit(test, *original);
    append(*pages, *source, 124, 133);
    const auto root = next(test, pages, original, prior)->manifest();
    ASSERT_EQ(root->indexes.size(), 3U);
    EXPECT_EQ(root->indexes[1].last_page, 127U);
    EXPECT_EQ(root->indexes[1].frame_count, kChunkMappingSegmentEntryLimit);
    EXPECT_EQ(root->indexes[2].first_page, 128U);
    EXPECT_EQ(root->indexes[2].frame_count, 6U);
}

// A root whose successor was written without its entries carries no marks.
// Retiring it reads both copies of each segment and clears what the older
// one lists and the newer one does not.
TEST(ChunkRootIncremental, ARootWhoseSuccessorCouldNotTellIsRetiredByComparingTheirSegments)
{
    test_chunk::TestRootPageStore test(1024);
    const auto                    original = test.pages(129);
    const auto                    prior    = finish(test.commit(original))->manifest();
    ASSERT_TRUE(prior);
    ASSERT_EQ(prior->indexes.size(), 3U);
    auto       pages        = inherit(test, *original);
    const auto replacements = test.pages(2);
    pages->frames.insert_or_assign(0, replacements->frames.at(0));
    pages->frames.insert_or_assign(1, replacements->frames.at(1));
    pages->frames.erase(5);
    const auto second = next(test, pages, nullptr, prior);
    ASSERT_TRUE(second);
    // Written from scratch, the 128 pages fill two segments that do not line
    // up with the three of the first root: 0..64 and 65..128.
    ASSERT_EQ(second->manifest()->indexes.size(), 2U);
    EXPECT_EQ(second->manifest()->indexes[0].last_page, 64U);
    for (size_t ordinal = 0; ordinal < 2; ++ordinal) {
        ASSERT_FALSE(stored_marks(test, *second->manifest(), ordinal).known);
    }

    // The host retired the first root and still stores it. The fixture's
    // catalog starts at generation 6 without a root.
    auto &catalog         = *test.catalog;
    catalog.keep_retired  = true;
    catalog.retain_newest = 1;
    catalog.retained_roots.erase(6);
    ASSERT_EQ(catalog.reclaim_before(19, 8), 1U);
    const auto live = test_chunk::live_units(*test.transport);

    std::shared_ptr<ChunkRootRetirement> retirement;
    ASSERT_TRUE(ChunkRootRetirement::create(test.domain, 8, test.credits.credits.reservation(), &retirement).ok());
    for (size_t step = 0; step < 1000 && !retirement->done(); ++step) {
        Status status = Status::internal_error();
        retirement->submit_step(false, {.context = &status, .complete_fn = +[](void *raw, Status result) {
                                            *static_cast<Status *>(raw) = std::move(result);
                                        }});
        ASSERT_TRUE(status.ok()) << status.to_string();
    }
    ASSERT_TRUE(retirement->done());
    // The old places of the two rewritten pages and of the page that left
    // the tree, two units each, and the three old copies of the segments.
    uint64_t expected = 3 * 2;
    for (const auto &index : prior->indexes) {
        expected +=
            detail::chunk_allocated_length(index.pack.length, PagePurpose::kPageIndex) / detail::kChunkBitmapUnitBytes;
    }
    EXPECT_EQ(live - test_chunk::live_units(*test.transport), expected);
    // The first old segment is met by one new segment that starts in its
    // range and could not tell: two reads. The second is met by both new
    // segments: three. The third is met by one that starts before it: two.
    EXPECT_EQ(retirement->result().segments_read, 7U);
    EXPECT_EQ(retirement->result().roots_cleared, 1U);
    EXPECT_EQ(retirement->result().roots_forgotten, 1U);
    EXPECT_EQ(catalog.forget_requests, (std::vector<uint64_t>{8}));
}
} // namespace crowdb::tree
