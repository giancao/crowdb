// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "recovered_state_test_support.h"

namespace crowdb::tree
{
using namespace test_read;

TEST(RecoveredState, BuildsColdMappingAndExactLeafMetricsThroughBoundedSteps)
{
    TestRecoveredGraph test;
    test.balanced();
    ASSERT_TRUE(test.prepare({.max_step_entries = 1}).ok());
    Completion done;
    test.run(&done);
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    const auto &result = test.operation->result();
    ASSERT_NE(result.state, nullptr);
    EXPECT_EQ(result.pages, 3U);
    EXPECT_EQ(result.loads, 3U);
    EXPECT_GT(result.cpu_steps, 12U);
    EXPECT_EQ(result.state->generation, 3U);
    EXPECT_EQ(result.state->coverage, 10U);
    EXPECT_EQ(result.state->sources->floor, 10U);
    EXPECT_TRUE(result.state->sources->tables.empty());
    EXPECT_EQ(result.state->next_page_id, 3U);
    EXPECT_EQ(result.state->stats.leaf_pages, 2U);
    EXPECT_EQ(result.state->stats.inner_pages, 1U);
    EXPECT_EQ(result.state->stats.kv_known_count, 2U);
    EXPECT_EQ(result.state->stats.kv_known_bytes, 8U);
    EXPECT_EQ(result.state->stats.kv_unknown_pages, 0U);
    EXPECT_EQ(result.state->stats.page_size_unknown_pages, 1U);
    EXPECT_EQ(result.state->stats.dirty_pages, 0U);
    EXPECT_EQ(result.state->mapping.get(0)->level, 1U);
    EXPECT_FALSE(result.state->mapping.get(0)->inner);
    EXPECT_TRUE(result.state->mapping.get(0)->inner_page_block);
    for (uint64_t pid : {1, 2}) {
        const auto &base = result.state->mapping.get(pid)->leaf->bases.front();
        EXPECT_FALSE(base.resident);
        EXPECT_EQ(base.max_slot, 10U);
        EXPECT_EQ(base.page_block, test.pages->frames.at(pid).page_block);
    }
    std::shared_ptr<PublishedGet> request;
    ASSERT_TRUE(PublishedGet::create(result.state, test.loader, "z", {}, &request).ok());
    test.complete(request->sender());
    EXPECT_TRUE(request->result().found);
    EXPECT_EQ(request->result().cell.value, Slice("two"));
}

// The traversal reaches every frame of the root it validates, so the lowest
// PID it meets is the exact minimum of that root, whatever PID the root page
// itself has.
TEST(RecoveredState, GivesTheLowestReachedPidAsTheMinimumOfTheRoot)
{
    TestRecoveredGraph test;
    test.pages->root_page_id = 9;
    test.index(9, {4, 6}, {"m"}, std::pair{4, 6});
    test.leaf(4, {
                     {.key = "a", .slot = 2, .value = "one"}
    });
    test.leaf(6, {
                     {.key = "z", .slot = 4, .value = "two"}
    });
    ASSERT_TRUE(test.prepare().ok());
    Completion done;
    test.run(&done);
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    ASSERT_NE(test.operation->result().state, nullptr);
    EXPECT_EQ(test.operation->result().state->min_page_id, 4U);
    EXPECT_EQ(test.operation->result().state->next_page_id, 10U);
}

// A catalog may name a bound of its own. The traversal accepts one at or
// below the lowest PID it reached and takes a higher one for corruption.
TEST(RecoveredState, ACatalogBoundAboveAReachedPidIsCorruption)
{
    for (const uint64_t bound : {uint64_t{4}, uint64_t{5}}) {
        TestRecoveredGraph test;
        test.pages->root_page_id = 9;
        test.pages->min_page_id  = bound;
        test.index(9, {4, 6}, {"m"}, std::pair{4, 6});
        test.leaf(4, {
                         {.key = "a", .slot = 2, .value = "one"}
        });
        test.leaf(6, {
                         {.key = "z", .slot = 4, .value = "two"}
        });
        ASSERT_TRUE(test.prepare().ok());
        Completion done;
        test.run(&done);
        if (bound == 4) {
            ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
            EXPECT_EQ(test.operation->result().state->min_page_id, 4U);
        }
        else {
            EXPECT_EQ(done.values.load(), 0U);
            EXPECT_EQ(test.operation->result().status.code(), Code::kCorruption);
        }
    }
}

TEST(RecoveredState, ARootWithoutFramesReachesNoPid)
{
    TestRecoveredGraph test;
    test.pages->root_page_id = kInvalidPageId;
    ASSERT_TRUE(test.prepare().ok());
    Completion done;
    test.run(&done);
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    ASSERT_NE(test.operation->result().state, nullptr);
    EXPECT_TRUE(test.operation->result().state->mapping.empty());
    EXPECT_EQ(test.operation->result().state->min_page_id, kInvalidPageId);
}

// A leaf names only the head of an overflow chain. The frames of the chain
// are reached through the catalog and count like the leaf itself, so a chain
// written under PIDs below its leaf lowers the minimum.
TEST(RecoveredState, CountsAnOverflowChainBelowItsLeafInTheMinimumOfTheRoot)
{
    TestRecoveredGraph test;
    const std::string  value(overflow_chunk_cap(4096) + 100, 'v');
    test.pages->root_page_id = 5;
    std::vector<uint8_t> leaf(4096);
    LeafFrameBuilder     builder(leaf.data(), leaf.size());
    const auto           cell = encode_overflow_cell_buf(4, 2, value.size());
    ASSERT_TRUE(builder.try_append_sorted("key", Slice(cell)));
    builder.finish(5);
    test.add(5, leaf);
    size_t written = 0;
    for (uint64_t pid = 2; written != value.size(); ++pid) {
        const auto           count = std::min<size_t>(value.size() - written, overflow_chunk_cap(4096));
        const auto           next  = written + count == value.size() ? kInvalidPageId : pid + 1;
        std::vector<uint8_t> frame(4096);
        overflow_frame_build(frame.data(), frame.size(), pid, next,
                             reinterpret_cast<const uint8_t *>(value.data() + written), count);
        test.add(pid, frame);
        written += count;
    }
    ASSERT_EQ(test.pages->frames.size(), 3U);
    ASSERT_TRUE(test.prepare().ok());
    Completion done;
    test.run(&done);
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    ASSERT_NE(test.operation->result().state, nullptr);
    EXPECT_EQ(test.operation->result().state->min_page_id, 2U);
    EXPECT_EQ(test.operation->result().state->next_page_id, 6U);
}

TEST(RecoveredState, RejectsMissingRepeatedCyclicAndUnevenTreeEdges)
{
    for (size_t scenario = 0; scenario < 4; ++scenario) {
        SCOPED_TRACE(scenario);
        TestRecoveredGraph test;
        test.balanced();
        if (scenario == 0) {
            test.pages->frames.erase(2);
        }
        if (scenario == 1) {
            test.index(0, {1, 1}, {"m"});
        }
        if (scenario == 2) {
            test.index(0, {0, 2}, {"m"});
        }
        if (scenario == 3) {
            test.index(2, {3}, {});
            test.leaf(1, {
                             {.key = "a", .value = "one"}
            });
            test.leaf(3, {
                             {.key = "z", .value = "two"}
            });
        }
        ASSERT_TRUE(test.prepare().ok());
        Completion done;
        test.run(&done);
        EXPECT_EQ(done.errors.load(), 1U);
        EXPECT_EQ(done.status.code(), Code::kCorruption);
        EXPECT_FALSE(test.operation->result().state);
    }
}

TEST(RecoveredState, RejectsBadFencesOutOfRangeKeysAndUnreachableFrames)
{
    for (size_t scenario = 0; scenario < 3; ++scenario) {
        SCOPED_TRACE(scenario);
        TestRecoveredGraph test;
        test.balanced();
        if (scenario == 0) {
            test.index(0, {1, 2}, {"m"}, std::pair{2, 1});
        }
        if (scenario == 1) {
            test.leaf(1, {
                             {.key = "m", .value = "out"}
            });
        }
        if (scenario == 2) {
            test.leaf(3, {});
        }
        ASSERT_TRUE(test.prepare().ok());
        Completion done;
        test.run(&done);
        EXPECT_EQ(done.errors.load(), 1U);
        EXPECT_EQ(done.status.code(), Code::kCorruption);
        EXPECT_FALSE(test.operation->result().state);
    }
}

TEST(RecoveredState, RejectsMissingStoredDependencyProofAndEnforcesBounds)
{
    for (size_t scenario = 0; scenario < 5; ++scenario) {
        SCOPED_TRACE(scenario);
        TestRecoveredGraph test;
        test.balanced();
        RecoveredStateLimits limits;
        if (scenario == 0) {
            test.pages->frames.at(1).stored_overflow.reset();
        }
        if (scenario == 1) {
            limits.max_depth = 1;
        }
        if (scenario == 2) {
            limits.max_children = 1;
        }
        if (scenario == 3) {
            limits.max_leaf_entries = 1;
        }
        if (scenario == 4) {
            limits.max_key_bytes = 0;
        }
        ASSERT_TRUE(test.prepare(limits).ok());
        Completion done;
        test.run(&done);
        EXPECT_EQ(done.errors.load(), 1U);
        EXPECT_EQ(done.status.code(), scenario == 0 ? Code::kCorruption : Code::kResourceExhausted);
    }
}

TEST(RecoveredState, RejectsDuplicateAndEscapingSeparators)
{
    for (bool duplicate : {false, true}) {
        TestRecoveredGraph test;
        test.balanced();
        if (duplicate) {
            std::vector<uint8_t> raw(4096);
            ASSERT_TRUE(inner_frame_build(raw.data(), raw.size(), 0, {1, 2, 3}, {"m", "m"}));
            encode_durable_page(raw.data(), raw.size(), compress_algo::kNone, &test.store->blobs[0]);
        }
        else {
            test.index(1, {3, 4}, {"z"});
            test.leaf(3, {
                             {.key = "a", .value = "one"}
            });
            test.leaf(4, {});
        }
        ASSERT_TRUE(test.prepare().ok());
        Completion done;
        test.run(&done);
        EXPECT_EQ(done.errors.load(), 1U);
        EXPECT_EQ(done.status.code(), Code::kCorruption);
    }
}

TEST(RecoveredState, ExhaustedAdmissionFailsWithoutStartingIo)
{
    TestRecoveredGraph test;
    test.balanced();
    const auto held = test.credits.credits.reservation()->available();
    ASSERT_TRUE(test.credits.credits.reservation()->claim(held));
    EXPECT_EQ(test.prepare().code(), Code::kResourceExhausted);
    EXPECT_EQ(test.store->reads.load(), 0U);
    EXPECT_FALSE(test.operation);
    test.credits.credits.reservation()->release(held);
    test.loader.reset();
    test.pages.reset();
    test.credits.seal();
    EXPECT_EQ(test.credits.budget.snapshot().allocated[LoadCredits::kBytes], 0U);
}

TEST(RecoveredState, CancelWaitsForAcceptedReadAndReleasesAllChargedMetadata)
{
    TestRecoveredGraph test;
    test.balanced();
    test.store->deferred = true;
    ASSERT_TRUE(test.prepare().ok());
    Completion done;
    auto       connected = stdexec::connect(test.operation->sender(), Receiver{&done});
    stdexec::start(connected);
    test.runtime->drain();
    ASSERT_EQ(test.store->pending.size(), 1U);
    test.operation->request_stop();
    test.runtime->drain();
    EXPECT_EQ(done.stopped.load(), 0U);
    test.store->finish();
    test.runtime->drain();
    EXPECT_EQ(done.stopped.load(), 1U);
    EXPECT_FALSE(test.operation->result().state);
    test.operation.reset();
    test.pages.reset();
    test.loader.reset();
    test.credits.seal();
    EXPECT_EQ(test.credits.budget.snapshot().allocated[LoadCredits::kBytes], 0U);
    EXPECT_EQ(test.credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
}
} // namespace crowdb::tree
