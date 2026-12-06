// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_access.h"
#include "crowdb-tree/snapshot/local_roots.h"
#include "snapshot/local_root_request.h"
#include "snapshot/root_catalog.h"

#include <gtest/gtest.h>

namespace crowdb::tree
{
namespace
{
class LocalRootSelection : public ::testing::Test
{
  protected:
    PageMemStore                mem{4096};
    FaultyPageStore             store{&mem};
    Config                      config;
    std::unique_ptr<Crowdbtree> tree;
    std::vector<LocalRootInfo>  roots;

    void SetUp() override
    {
        config.page_store = &store;
        ASSERT_TRUE(list_local_roots(config, &roots).ok());
        ASSERT_TRUE(roots.empty());
        ASSERT_EQ(set_latest_local_root(config, 1).code(), Code::kNotFound);
        ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
        for (uint64_t slot = 1; slot <= 3; ++slot) {
            ASSERT_TRUE(
                tree->apply(slot, Batch{.ops = {{.key = "key", .kind = OpKind::kPut, .value = std::to_string(slot)}}})
                    .ok());
            ASSERT_TRUE(tree->flush_with_persistent().ok());
        }
        ASSERT_EQ(set_latest_local_root(config, 1).code(), Code::kUnavailable);
        tree.reset();
        ASSERT_TRUE(list_local_roots(config, &roots).ok());
        ASSERT_EQ(roots.size(), 3U);
    }
};

TEST_F(LocalRootSelection, ExplicitSelectionKeepsCoverageAndDoesNotReuseDiscardedSequence)
{
    const auto writes = store.write_count();
    const auto syncs  = store.sync_count();
    for (const auto &root : roots) {
        EXPECT_TRUE(check_local_root(config, root.snapshot_seq).ok());
    }
    ASSERT_EQ(set_latest_local_root(config, 9999).code(), Code::kNotFound);
    ASSERT_TRUE(set_latest_local_root(config, roots.back().snapshot_seq).ok());
    EXPECT_EQ(store.write_count(), writes);
    EXPECT_EQ(store.sync_count(), syncs + 1);
    const auto chosen  = roots[1];
    const auto old_tip = roots.back().snapshot_seq;
    ASSERT_TRUE(set_latest_local_root(config, chosen.snapshot_seq).ok());
    EXPECT_EQ(store.write_count(), writes + 2);
    EXPECT_EQ(store.sync_count(), syncs + 3);
    ASSERT_TRUE(set_latest_local_root(config, chosen.snapshot_seq).ok());
    EXPECT_EQ(store.write_count(), writes + 2);
    EXPECT_EQ(store.sync_count(), syncs + 4);
    ASSERT_TRUE(list_local_roots(config, &roots).ok());
    ASSERT_EQ(roots.size(), 2U);
    EXPECT_EQ(roots.back().snapshot_seq, chosen.snapshot_seq);
    EXPECT_EQ(roots.back().commit_time_ms, chosen.commit_time_ms);
    EXPECT_EQ(check_local_root(config, old_tip).code(), Code::kNotFound);
    ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
    EXPECT_EQ(tree->durable_coverage(), 2U);
    GetView read;
    ASSERT_TRUE(TreeCoreAccess::get(*tree)->get("key", &read).ok());
    ASSERT_TRUE(read.found());
    EXPECT_EQ(read.value().to_string(), "2");
    read = {};
    ASSERT_TRUE(tree->apply(3, Batch{.ops = {{.key = "key", .kind = OpKind::kPut, .value = "replayed"}}}).ok());
    uint64_t sequence = 0;
    ASSERT_TRUE(tree->flush_with_persistent(nullptr, &sequence).ok());
    EXPECT_GT(sequence, old_tip);
    tree.reset();
    ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
    ASSERT_TRUE(TreeCoreAccess::get(*tree)->get("key", &read).ok());
    ASSERT_TRUE(read.found());
    EXPECT_EQ(read.value().to_string(), "replayed");
}

TEST_F(LocalRootSelection, DamagedLatestRootFailsUntilOperatorSelectsHealthyRoot)
{
    std::vector<snapshot::RootRecord> catalog;
    ASSERT_TRUE(snapshot::read_root_catalog(mem, 4096, &catalog).ok());
    ASSERT_NE(catalog[1].segdir_addr, catalog[2].segdir_addr);
    uint8_t byte = 0;
    ASSERT_TRUE(mem.read_at(catalog[2].segdir_addr, &byte, 1).ok());
    byte ^= 1;
    ASSERT_TRUE(mem.write_at(catalog[2].segdir_addr, &byte, 1).ok());
    auto writes = store.write_count();
    ASSERT_TRUE(list_local_roots(config, &roots).ok());
    EXPECT_EQ(roots.size(), 3U);
    EXPECT_EQ(Crowdbtree::open(config, &tree).code(), Code::kCorruption);
    EXPECT_EQ(check_local_root(config, roots[2].snapshot_seq).code(), Code::kCorruption);
    EXPECT_EQ(set_latest_local_root(config, roots[2].snapshot_seq).code(), Code::kCorruption);
    EXPECT_TRUE(check_local_root(config, roots[1].snapshot_seq).ok());
    EXPECT_EQ(store.write_count(), writes);
    ASSERT_TRUE(set_latest_local_root(config, roots[1].snapshot_seq).ok());
    ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
    EXPECT_EQ(tree->durable_coverage(), 2U);
}

TEST_F(LocalRootSelection, FailedCatalogBarrierPreservesOldCommitAndAllowsRetry)
{
    store.arm_sync_fault(store.sync_count(), FaultyPageStore::Fault::kFail);
    EXPECT_EQ(set_latest_local_root(config, roots[0].snapshot_seq).code(), Code::kIoError);
    ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
    EXPECT_EQ(tree->durable_coverage(), 3U);
    tree.reset();
    ASSERT_TRUE(set_latest_local_root(config, roots[0].snapshot_seq).ok());
    ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
    EXPECT_EQ(tree->durable_coverage(), 1U);
}

TEST_F(LocalRootSelection, LiveInspectionReadsTheSelectedRootAndLeavesTheTreeServing)
{
    ASSERT_TRUE(Crowdbtree::open(config, &tree).ok());
    auto                             &core = *TreeCoreAccess::get(*tree);
    std::vector<snapshot::RootRecord> catalog;
    ASSERT_TRUE(snapshot::read_root_catalog(mem, 4096, &catalog).ok());
    ASSERT_EQ(catalog.size(), 3U);
    ASSERT_NE(catalog[0].segdir_addr, catalog[2].segdir_addr);
    uint8_t byte = 0;
    ASSERT_TRUE(mem.read_at(catalog[0].segdir_addr, &byte, 1).ok());
    byte ^= 1;
    ASSERT_TRUE(mem.write_at(catalog[0].segdir_addr, &byte, 1).ok());

    const auto                 writes = store.write_count();
    const auto                 syncs  = store.sync_count();
    std::vector<LocalRootInfo> listed;
    LocalRootRequest           list{.listing = &listed};
    ASSERT_TRUE(inspect_local_roots(core, list).ok());
    ASSERT_EQ(listed.size(), 3U);
    LocalRootRequest historical{.sequence = listed.front().snapshot_seq};
    EXPECT_EQ(inspect_local_roots(core, historical).code(), Code::kCorruption);
    LocalRootRequest latest{.sequence = listed.back().snapshot_seq};
    EXPECT_TRUE(inspect_local_roots(core, latest).ok());
    EXPECT_EQ(store.write_count(), writes);
    EXPECT_EQ(store.sync_count(), syncs);
    GetView read;
    ASSERT_TRUE(core.get("key", &read).ok());
    ASSERT_TRUE(read.found());
    EXPECT_EQ(read.value().to_string(), "3");
}

TEST_F(LocalRootSelection, RetryingAfterUncertainCommitConfirmsTheBarrier)
{
    store.arm_sync_fault(store.sync_count() + 1, FaultyPageStore::Fault::kFail);
    EXPECT_EQ(set_latest_local_root(config, roots[0].snapshot_seq).code(), Code::kIoError);
    const auto writes = store.write_count();
    store.arm_sync_fault(store.sync_count(), FaultyPageStore::Fault::kFail);
    EXPECT_EQ(set_latest_local_root(config, roots[0].snapshot_seq).code(), Code::kIoError);
    ASSERT_TRUE(set_latest_local_root(config, roots[0].snapshot_seq).ok());
    EXPECT_EQ(store.write_count(), writes);
}
} // namespace
} // namespace crowdb::tree
