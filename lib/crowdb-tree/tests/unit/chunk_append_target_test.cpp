// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "page_store/chunk/chunk_append_target.h"

#include <gtest/gtest.h>

#include <array>

namespace crowdb::tree::detail
{
namespace
{
constexpr uint64_t kStep  = kChunkAppendStepBytes;
constexpr uint64_t kLimit = 4 * kStep;
constexpr auto     kPage  = PagePurpose::kBtreePage;
constexpr auto     kIndex = PagePurpose::kPageIndex;

ChunkId chunk(uint64_t low)
{
    return {uint64_t{2} << 56, low};
}

// Places a batch on pipe 0 and reports it written.
ChunkAppendPlace append(ChunkAppendTargets &targets, uint64_t bytes, ChunkId fresh, PagePurpose purpose = kPage)
{
    const auto place = targets.place(0, purpose, bytes, fresh, kLimit);
    targets.written(0, purpose, place, bytes);
    return place;
}

using Pending = ChunkAppendTargets::Pending;

std::vector<ChunkAppendTargets::Open> pending(const ChunkAppendTargets &targets, Pending which)
{
    std::array<ChunkAppendTargets::Open, 8> out;
    const auto                              count = targets.pending(which, out);
    return {out.begin(), out.begin() + count};
}
} // namespace

TEST(ChunkAppendTargets, BatchesOfAPipeGoBehindOneAnotherAndGrowTheChunkByWholeSteps)
{
    ChunkAppendTargets targets;
    // The first batch creates the chunk with the strips it needs.
    auto place = append(targets, 8192, chunk(1));
    EXPECT_EQ(place.chunk, chunk(1));
    EXPECT_EQ(place.base, 0U);
    EXPECT_EQ(place.allocate, kStep);
    // The next one goes behind it. The id it brought along is not used.
    place = append(targets, 4096, chunk(2));
    EXPECT_EQ(place.chunk, chunk(1));
    EXPECT_EQ(place.base, 8192U);
    EXPECT_EQ(place.allocate, 0U);
    EXPECT_EQ(place.grow, 0U);
    // One that does not fit asks for strips first; only the new ones need a fence.
    place = append(targets, kStep, chunk(3));
    EXPECT_EQ(place.chunk, chunk(1));
    EXPECT_EQ(place.base, 12288U);
    EXPECT_EQ(place.grow, kStep);
    EXPECT_EQ(place.fence_from, kStep);
    // The strips asked for are remembered: this one fits again.
    place = append(targets, kStep - 12288, chunk(4));
    EXPECT_EQ(place.base, kStep + 12288);
    EXPECT_EQ(place.grow, 0U);
}

TEST(ChunkAppendTargets, AFullChunkIsReplacedAndWaitsToBeSealedWhereItsWritingStopped)
{
    ChunkAppendTargets targets;
    append(targets, 3 * kStep, chunk(1));
    // More than the chunk may still take: a new one takes the batch.
    const auto place = append(targets, 2 * kStep, chunk(2));
    EXPECT_EQ(place.chunk, chunk(2));
    EXPECT_EQ(place.base, 0U);
    EXPECT_EQ(place.allocate, 2 * kStep);
    const auto replaced = pending(targets, Pending::kReplaced);
    ASSERT_EQ(replaced.size(), 1U);
    EXPECT_EQ(replaced[0].chunk, chunk(1));
    EXPECT_EQ(replaced[0].written, 3 * kStep);
    // A batch that fills the chunk exactly still goes into it.
    ChunkAppendTargets exact;
    append(exact, 3 * kStep, chunk(1));
    EXPECT_EQ(append(exact, kStep, chunk(2)).chunk, chunk(1));
    EXPECT_EQ(append(exact, 4096, chunk(3)).chunk, chunk(3));
}

TEST(ChunkAppendTargets, EachPipeAndPurposeKeepsItsOwnChunk)
{
    ChunkAppendTargets targets;
    append(targets, 4096, chunk(1));
    append(targets, 4096, chunk(2), kIndex);
    const auto other = targets.place(1, kPage, 4096, chunk(3), kLimit);
    targets.written(1, kPage, other, 4096);
    EXPECT_EQ(other.chunk, chunk(3));
    EXPECT_EQ(other.base, 0U);
    EXPECT_EQ(append(targets, 4096, chunk(4)).chunk, chunk(1));
    EXPECT_EQ(append(targets, 4096, chunk(5), kIndex).chunk, chunk(2));
    EXPECT_EQ(pending(targets, Pending::kAll).size(), 3U);
    EXPECT_TRUE(pending(targets, Pending::kReplaced).empty());
}

TEST(ChunkAppendTargets, AFailedBatchEndsItsChunkWhereTheLastGoodBatchStopped)
{
    ChunkAppendTargets targets;
    append(targets, 8192, chunk(1));
    auto place = targets.place(0, kPage, 4096, chunk(2), kLimit);
    targets.failed(0, kPage, place);
    // Nothing goes behind a batch that may be partly on disk: the chunk ends
    // where the last good batch stopped.
    place = append(targets, 4096, chunk(3));
    EXPECT_EQ(place.chunk, chunk(3));
    auto replaced = pending(targets, Pending::kReplaced);
    ASSERT_EQ(replaced.size(), 1U);
    EXPECT_EQ(replaced[0].chunk, chunk(1));
    EXPECT_EQ(replaced[0].written, 8192U);

    // A chunk whose first batch failed holds nothing: it is given up.
    ChunkAppendTargets fresh;
    place = fresh.place(0, kPage, 4096, chunk(1), kLimit);
    fresh.failed(0, kPage, place);
    EXPECT_EQ(append(fresh, 4096, chunk(2)).chunk, chunk(2));
    replaced = pending(fresh, Pending::kReplaced);
    ASSERT_EQ(replaced.size(), 1U);
    EXPECT_EQ(replaced[0].chunk, chunk(1));
    EXPECT_EQ(replaced[0].written, 0U);
}

TEST(ChunkAppendTargets, AnOpenChunkIsNotListedForARootAndAReplacedOneIsUntilItIsSealed)
{
    ChunkAppendTargets targets;
    append(targets, 3 * kStep, chunk(1));
    // A root has nothing to do for a chunk that stays open.
    EXPECT_TRUE(pending(targets, Pending::kReplaced).empty());
    EXPECT_EQ(pending(targets, Pending::kAll).size(), 1U);
    append(targets, 2 * kStep, chunk(2));
    // The replaced one waits for its seal where its writing stopped, and a
    // close meets both.
    auto replaced = pending(targets, Pending::kReplaced);
    ASSERT_EQ(replaced.size(), 1U);
    EXPECT_EQ(replaced[0].chunk, chunk(1));
    EXPECT_TRUE(replaced[0].replaced);
    EXPECT_EQ(replaced[0].written, 3 * kStep);
    EXPECT_EQ(pending(targets, Pending::kAll).size(), 2U);
    targets.closed(chunk(1));
    EXPECT_TRUE(pending(targets, Pending::kReplaced).empty());
    EXPECT_EQ(pending(targets, Pending::kAll).size(), 1U);
}

TEST(ChunkAppendTargets, AClosedChunkLeavesItsPipeWithoutOne)
{
    ChunkAppendTargets targets;
    append(targets, 8192, chunk(1));
    targets.closed(chunk(1));
    EXPECT_TRUE(pending(targets, Pending::kAll).empty());
    // The next batch starts a chunk, and nothing is left to replace.
    EXPECT_EQ(append(targets, 4096, chunk(2)).chunk, chunk(2));
    EXPECT_TRUE(pending(targets, Pending::kReplaced).empty());
}
} // namespace crowdb::tree::detail
