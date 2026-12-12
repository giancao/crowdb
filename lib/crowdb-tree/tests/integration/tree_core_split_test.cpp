// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core.h"
#include "btree/tree_core_access.h"
#include "split_overlay_test_support.h"

#include <gtest/gtest.h>

#include <chrono>
#include <future>

namespace crowdb::tree
{
namespace
{
class TreeCoreSplit : public testing::Test
{
  protected:
    void SetUp() override
    {
        TreeRuntimeOptions options;
        options.workers = 1;
        ASSERT_TRUE(TreeRuntime::create(options, &config.runtime).ok());
        config.frame_bytes       = 4096;
        config.leaf_split_bytes  = 3000;
        config.buffer_pool_bytes = 4 * 1024 * 1024;
        parent                   = std::make_unique<Crowdbtree>(config);
    }

    std::unique_ptr<Crowdbtree> child(KeyRange range = KeyRange::unbounded())
    {
        auto options      = config;
        options.key_range = std::move(range);
        return std::make_unique<Crowdbtree>(options);
    }

    static Status put(Crowdbtree &tree, uint64_t slot, std::string key, std::string value)
    {
        return tree.apply(slot,
                          Batch{.ops = {{.key = std::move(key), .kind = OpKind::kPut, .value = std::move(value)}}});
    }

    Config                      config;
    std::unique_ptr<Crowdbtree> parent;
};

TEST_F(TreeCoreSplit, ContinuingParentKeepsChildPrefixAndIndependentFutureWrites)
{
    auto                         destination = child();
    test_split::TestSplitOverlay overlay;
    auto                         status = overlay.arm(*parent, *destination);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(put(*parent, 1, "x", "inherited").ok());
    ASSERT_TRUE(put(*parent, 2, "a", "apple").ok());
    status = overlay.install(0, 2);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(destination->last_applied_slot(), 0U);
    EXPECT_EQ(destination->contiguous_slot(), 2U);
    EXPECT_EQ(destination->get_view("x").value().to_string(), "inherited");
    EXPECT_FALSE(destination->flush().ok());
    EXPECT_FALSE(destination->clear_split_memtable_overlay(*parent).ok());
    ASSERT_TRUE(put(*destination, 3, "x", "child").ok());
    ASSERT_TRUE(put(*parent, 3, "a", "banana").ok());
    const auto generation = overlay.installed.generation;
    status = test_split::publish_installed_split(*parent, generation, 2, *destination, KeyRange::unbounded());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(destination->last_applied_slot(), 2U);
    EXPECT_EQ(destination->contiguous_slot(), 3U);
    EXPECT_EQ(destination->get_view("x").value().to_string(), "child");
    EXPECT_EQ(destination->get_view("a").value().to_string(), "apple");
    ASSERT_TRUE(destination->clear_split_memtable_overlay(*parent).ok());
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
    ASSERT_TRUE(destination->flush().ok());
    EXPECT_EQ(destination->last_applied_slot(), 3U);
    ASSERT_TRUE(parent->flush().ok());
    EXPECT_EQ(parent->get_view("a").value().to_string(), "banana");
}

// A split hands its prefix to one child. Each half is taken from its own
// parent, which holds a key on either side of the boundary.
TEST_F(TreeCoreSplit, ChildrenPublishOnlyTheirHalfOpenRanges)
{
    struct Half
    {
        KeyRange    range;
        const char *own;
        const char *value;
        const char *other;
    };

    for (const auto &half : {
             Half{.range = KeyRange::bounded({},  "m"), .own = "a", .value = "left",  .other = "m"},
             Half{.range = KeyRange::bounded("m", {}),  .own = "m", .value = "right", .other = "a"}
    }) {
        Crowdbtree                   source(config);
        auto                         destination = child(half.range);
        test_split::TestSplitOverlay overlay;
        ASSERT_TRUE(overlay.arm(source, *destination).ok());
        ASSERT_TRUE(put(source, 1, "a", "left").ok());
        ASSERT_TRUE(put(source, 2, "m", "right").ok());
        ASSERT_TRUE(overlay.install(0, 2).ok());
        const auto generation = overlay.installed.generation;
        const auto status     = test_split::publish_installed_split(source, generation, 2, *destination, half.range);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(destination->get_view(half.own).value().to_string(), half.value);
        EXPECT_FALSE(destination->get_view(half.other).found());
        ASSERT_TRUE(source.release_split_memtable_view(generation).ok());
        ASSERT_TRUE(source.flush().ok());
    }
}

TEST_F(TreeCoreSplit, InheritedVersionsAndReverseScanSurviveSourceDestruction)
{
    auto                         destination = child();
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    ASSERT_TRUE(put(*parent, 4, "x", "future-parent").ok());
    ASSERT_TRUE(put(*parent, 1, "x", "inherited").ok());
    ASSERT_TRUE(put(*parent, 2, "a", "first").ok());
    ASSERT_TRUE(overlay.install(0, 2).ok());
    overlay.token.reset();
    parent.reset();
    EXPECT_EQ(destination->get_view("x").value().to_string(), "inherited");
    for (bool reverse : {false, true}) {
        std::vector<scan_entry> entries;
        bool                    truncated = false;
        const auto              status =
            TreeCoreAccess::get(*destination)
                ->scan({.prefix = {}, .start = {}, .end = {}, .begin = {}, .limit = 8, .reverse = reverse}, &entries,
                       &truncated);
        ASSERT_TRUE(status.ok()) << status.to_string();
        ASSERT_EQ(entries.size(), 2U);
        EXPECT_FALSE(truncated);
        EXPECT_EQ(entries[reverse ? 0 : 1].key, "x");
        EXPECT_EQ(entries[reverse ? 0 : 1].slot, 1U);
    }
}

TEST_F(TreeCoreSplit, InvalidSessionAndRangeLeaveDestinationUntouched)
{
    const auto                   range       = KeyRange::bounded("a", "z");
    auto                         destination = child(range);
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    ASSERT_TRUE(put(*parent, 1, "x", "value").ok());
    ASSERT_TRUE(overlay.install(0, 1).ok());
    const auto generation = overlay.installed.generation;
    const auto installed  = TreeCoreAccess::get(*destination)->capture();
    EXPECT_FALSE(test_split::publish_installed_split(*parent, generation + 1, 1, *destination, range).ok());
    EXPECT_FALSE(
        test_split::publish_installed_split(*parent, generation, 1, *destination, KeyRange::bounded("a", "m")).ok());
    EXPECT_EQ(TreeCoreAccess::get(*destination)->capture(), installed);
    EXPECT_EQ(destination->last_applied_slot(), 0U);
    const auto status = test_split::publish_installed_split(*parent, generation, 1, *destination, range);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(destination->last_applied_slot(), 1U);
    ASSERT_TRUE(destination->clear_split_memtable_overlay(*parent).ok());
    EXPECT_FALSE(parent->release_split_memtable_view(generation + 1).ok());
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
}

TEST_F(TreeCoreSplit, ExistingDestinationCannotCreditAMissingParentPrefix)
{
    auto destination = child();
    ASSERT_TRUE(put(*destination, 1, "own", "destination").ok());
    ASSERT_TRUE(destination->flush().ok());
    const auto before = TreeCoreAccess::get(*destination)->capture();
    ASSERT_TRUE(put(*parent, 1, "old", "committed-parent").ok());
    ASSERT_TRUE(put(*parent, 2, "other", "second-parent").ok());
    ASSERT_TRUE(parent->flush().ok());
    ASSERT_TRUE(put(*parent, 3, "new", "source-only").ok());
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    EXPECT_EQ(overlay.start, 3U);
    // The child holds one slot of its own, not the three the parent had
    // applied when the overlay was armed.
    const auto status = overlay.token->prepare(1);
    EXPECT_EQ(status.code(), Code::kInvalidArgument) << status.to_string();
    EXPECT_FALSE(overlay.token->try_install(3, &overlay.installed).ok());
    EXPECT_EQ(TreeCoreAccess::get(*destination)->capture(), before);
    EXPECT_EQ(destination->contiguous_slot(), 1U);
    EXPECT_EQ(destination->get_view("own").value().to_string(), "destination");
    EXPECT_FALSE(destination->get_view("old").found());
}

TEST_F(TreeCoreSplit, CompletedPrefixCanBeRetriedWithoutDuplicateHandoff)
{
    auto                         destination = child();
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    ASSERT_TRUE(put(*parent, 1, "x", "value").ok());
    ASSERT_TRUE(overlay.install(0, 1).ok());
    const auto generation = overlay.installed.generation;
    auto status = test_split::publish_installed_split(*parent, generation, 1, *destination, KeyRange::unbounded());
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto sequence = TreeCoreAccess::get(*destination)->capture()->commit_seq;
    status = test_split::publish_installed_split(*parent, generation, 1, *destination, KeyRange::unbounded());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(TreeCoreAccess::get(*destination)->capture()->commit_seq, sequence);
    ASSERT_TRUE(destination->clear_split_memtable_overlay(*parent).ok());
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
}

TEST_F(TreeCoreSplit, PartialCoverageFailureRetriesTheSameBatchAndKeepsChildWrites)
{
    auto                         destination = child();
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    ASSERT_TRUE(put(*parent, 1, "x", "inherited").ok());
    ASSERT_TRUE(overlay.install(0, 1).ok());
    const auto generation   = overlay.installed.generation;
    auto      &publisher    = TreeCoreAccess::get(*destination)->publisher();
    const auto before       = publisher.capture();
    size_t     publications = 0;
    publisher.set_before_root_for_tests([&] {
        ++publications;
        if (publisher.capture()->pending_handoff) {
            throw std::bad_alloc();
        }
    });
    const auto failed =
        test_split::publish_installed_split(*parent, generation, 1, *destination, KeyRange::unbounded());
    publisher.set_before_root_for_tests({});
    EXPECT_FALSE(failed.ok());
    EXPECT_EQ(publications, 2U);
    EXPECT_EQ(destination->last_applied_slot(), 0U);
    const auto after_failure = publisher.capture();
    EXPECT_TRUE(after_failure->pending_handoff);
    EXPECT_TRUE(after_failure->mapping.same_root(before->mapping));
    EXPECT_EQ(after_failure->coverage, before->coverage);
    EXPECT_EQ(destination->get_view("x").value().to_string(), "inherited");
    ASSERT_TRUE(put(*destination, 2, "x", "child").ok());
    const auto status =
        test_split::publish_installed_split(*parent, generation, 1, *destination, KeyRange::unbounded());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(destination->last_applied_slot(), 1U);
    EXPECT_EQ(destination->get_view("x").value().to_string(), "child");
    ASSERT_TRUE(destination->clear_split_memtable_overlay(*parent).ok());
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
    ASSERT_TRUE(destination->flush().ok());
}

TEST_F(TreeCoreSplit, UnwrittenEmptyPrefixNeedsNoInheritedSourceOrCoverageMutation)
{
    auto                         destination = child();
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    EXPECT_EQ(overlay.start, 0U);
    ASSERT_TRUE(overlay.install(0, 0).ok());
    const auto generation = overlay.installed.generation;
    EXPECT_FALSE(TreeCoreAccess::get(*destination)->capture()->sources->inheritance);
    const auto sequence = TreeCoreAccess::get(*destination)->capture()->commit_seq;
    const auto status =
        test_split::publish_installed_split(*parent, generation, 0, *destination, KeyRange::unbounded());
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(TreeCoreAccess::get(*destination)->capture()->commit_seq, sequence);
    EXPECT_FALSE(TreeCoreAccess::get(*destination)->capture()->sources->inheritance);
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
    ASSERT_TRUE(put(*destination, 1, "x", "first").ok());
}

TEST_F(TreeCoreSplit, ChildWriterCanCompleteWhileInheritedCoverageIsPublishing)
{
    auto                         destination = child();
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    ASSERT_TRUE(put(*parent, 1, "x", "inherited").ok());
    ASSERT_TRUE(overlay.install(0, 1).ok());
    const auto         generation = overlay.installed.generation;
    std::promise<void> coverage;
    std::promise<void> resume;
    auto               boundary  = coverage.get_future();
    auto               resumed   = resume.get_future();
    auto              &publisher = TreeCoreAccess::get(*destination)->publisher();
    publisher.set_before_root_for_tests([&] {
        if (publisher.capture()->pending_handoff) {
            coverage.set_value();
            resumed.wait();
        }
    });
    auto       published = std::async(std::launch::async, [&] {
        return test_split::publish_installed_split(*parent, generation, 1, *destination, KeyRange::unbounded());
    });
    const bool ready     = boundary.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    const auto written   = ready ? put(*destination, 2, "x", "concurrent-child") : Status::unavailable();
    resume.set_value();
    const auto status = published.get();
    publisher.set_before_root_for_tests({});
    ASSERT_TRUE(ready);
    ASSERT_TRUE(written.ok()) << written.to_string();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(destination->last_applied_slot(), 1U);
    EXPECT_EQ(destination->contiguous_slot(), 2U);
    EXPECT_EQ(destination->get_view("x").value().to_string(), "concurrent-child");
    ASSERT_TRUE(destination->clear_split_memtable_overlay(*parent).ok());
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
    ASSERT_TRUE(destination->flush().ok());
}

// A split over a parent whose handoff failed part way neither completes nor
// disturbs that handoff: the parent's own retry finishes it afterwards.
TEST_F(TreeCoreSplit, ParentPartialHandoffWaitsForItsNormalRetryAcrossASplit)
{
    auto destination = child();
    ASSERT_TRUE(put(*parent, 1, "x", "inherited").ok());
    ASSERT_TRUE(put(*destination, 1, "x", "inherited").ok());
    auto &publisher = TreeCoreAccess::get(*parent)->publisher();
    publisher.set_before_root_for_tests([&] {
        if (publisher.capture()->pending_handoff) {
            throw std::bad_alloc();
        }
    });
    const auto failed = parent->flush();
    publisher.set_before_root_for_tests({});
    ASSERT_FALSE(failed.ok());
    const auto repairing_metrics = publisher.work_metrics()->totals();
    EXPECT_EQ(repairing_metrics[static_cast<size_t>(TreeStage::FlushRepair)].inflight, 1U);
    EXPECT_EQ(repairing_metrics[static_cast<size_t>(TreeStage::FlushRepair)].count, 0U);
    ASSERT_TRUE(TreeCoreAccess::get(*parent)->capture()->pending_handoff);
    const auto                   sequence = TreeCoreAccess::get(*parent)->capture()->commit_seq;
    test_split::TestSplitOverlay overlay;
    ASSERT_TRUE(overlay.arm(*parent, *destination).ok());
    EXPECT_EQ(overlay.start, 1U);
    ASSERT_TRUE(put(*parent, 2, "y", "tail").ok());
    const auto installed = overlay.install(1, 2);
    ASSERT_TRUE(installed.ok()) << installed.to_string();
    EXPECT_EQ(TreeCoreAccess::get(*parent)->capture()->commit_seq, sequence);
    EXPECT_EQ(parent->last_applied_slot(), 0U);
    const auto generation = overlay.installed.generation;
    const auto published =
        test_split::publish_installed_split(*parent, generation, 2, *destination, KeyRange::unbounded());
    ASSERT_TRUE(published.ok()) << published.to_string();
    ASSERT_TRUE(destination->clear_split_memtable_overlay(*parent).ok());
    ASSERT_TRUE(parent->release_split_memtable_view(generation).ok());
    ASSERT_TRUE(parent->flush().ok());
    EXPECT_EQ(parent->last_applied_slot(), 2U);
    EXPECT_EQ(destination->get_view("x").value().to_string(), "inherited");
    EXPECT_EQ(destination->get_view("y").value().to_string(), "tail");
    const auto repaired_metrics = publisher.work_metrics()->totals();
    EXPECT_EQ(repaired_metrics[static_cast<size_t>(TreeStage::FlushRepair)].inflight, 0U);
    EXPECT_EQ(repaired_metrics[static_cast<size_t>(TreeStage::FlushRepair)].count, 1U);
}
} // namespace
} // namespace crowdb::tree
