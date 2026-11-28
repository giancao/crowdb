// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_access.h"
#include "common/test_metadata_frame.h"
#include "local_checkpoint_test_support.h"
#include "native_import_test_support.h"
#include "snapshot/root_catalog.h"
#include "snapshot/snapshot_baseline.h"

#include <array>

namespace crowdb::tree
{
namespace
{
struct TestBackend
{
    std::shared_ptr<PageMemStore>   device = std::make_shared<PageMemStore>(4096);
    test_write::TestCheckpointStore store;

    TestBackend()
    {
        store.device = device;
    }
};

struct TestDurableTree
{
    std::shared_ptr<TestBackend> backend = std::make_shared<TestBackend>();
    Config                       config;
    std::unique_ptr<Crowdbtree>  tree;

    TestDurableTree()
    {
        EXPECT_TRUE(TreeRuntime::create({}, &config.runtime).ok());
        config.page_store       = backend->device.get();
        config.async_page_store = &backend->store;
        config.page_store_owner = backend;
        config.frame_bytes      = 4096;
        config.max_inline_value = 64;
    }

    Status open()
    {
        tree.reset();
        return Crowdbtree::open(config, &tree);
    }

    [[nodiscard]] std::shared_ptr<const TreeRoot> root() const
    {
        return TreeCoreAccess::get(*tree)->capture();
    }
};

// Lowest PID among the frames of the durable image a root was written as,
// kInvalidPageId when the image has no frame.
uint64_t lowest_durable_pid(const TreeRoot &root)
{
    if (!root.snapshot_baseline || !root.snapshot_baseline->pages || root.snapshot_baseline->pages->frames.empty()) {
        return kInvalidPageId;
    }
    return root.snapshot_baseline->pages->frames.begin()->first;
}

// The root records of the committed catalog, oldest first.
std::vector<snapshot::RootRecord> durable_roots(const TestDurableTree &test)
{
    std::vector<snapshot::RootRecord> roots;
    const auto                        status = snapshot::read_root_catalog(*test.backend->device, 4096, &roots);
    EXPECT_TRUE(status.ok()) << status.to_string();
    return roots;
}

std::string make_key(int i)
{
    std::array<char, 16> buffer{};
    snprintf(buffer.data(), buffer.size(), "key%05d", i);
    return buffer.data();
}
} // namespace

// The value of a live root only has to stay at or below its lowest frame.
// It becomes exact when the root is opened again.
TEST(MinPageIdReopen, ALiveRootKeepsItsBoundAndAReopenedRootHasTheExactValue)
{
    TestDurableTree test;
    ASSERT_TRUE(test.open().ok());
    const std::string value(9000, 'c');
    auto              status = test.tree->install_snapshot_native(test_import::overflow_tree_at(5, 2, value), 5, 7, 6);
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    auto root = test.root();
    EXPECT_EQ(root->min_page_id, 2U);
    EXPECT_EQ(lowest_durable_pid(*root), 2U);
    ASSERT_FALSE(durable_roots(test).empty());
    EXPECT_EQ(durable_roots(test).back().min_page_id, 2U);

    // Replacing the large value leaves its chain without a reference. The
    // live root keeps its bound although its lowest frame is now the leaf,
    // and the record of the new image names that leaf.
    ASSERT_TRUE(test.tree->put("key", "small").ok());
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    root = test.root();
    EXPECT_EQ(root->min_page_id, 2U);
    EXPECT_EQ(lowest_durable_pid(*root), 5U);
    EXPECT_EQ(durable_roots(test).back().min_page_id, 5U);

    ASSERT_TRUE(test.open().ok());
    root = test.root();
    EXPECT_EQ(root->min_page_id, 5U);
    EXPECT_EQ(lowest_durable_pid(*root), 5U);
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), "small");
}

// A record whose bound lies above one of its own frames would let a reader
// take that frame for unreachable. Such a root is dropped and the previous
// one opens; when no root is left the store does not open.
TEST(MinPageIdReopen, ARecordAboveItsLowestFrameIsDroppedAndTheOlderRootOpens)
{
    TestDurableTree test;
    ASSERT_TRUE(test.open().ok());
    const std::string value(9000, 'c');
    auto              status = test.tree->install_snapshot_native(test_import::overflow_tree_at(5, 2, value), 5, 7, 6);
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(test.tree->put("other", "later").ok());
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    test.tree.reset();

    auto roots = durable_roots(test);
    ASSERT_EQ(roots.size(), 2U);
    for (const auto &record : roots) {
        EXPECT_EQ(record.root_page_id, 5U);
        EXPECT_EQ(record.min_page_id, 2U);
    }
    // Four is not above the root page, so only the frames show it is wrong.
    roots[1].min_page_id = 4;
    ASSERT_TRUE(test_metadata::rewrite_root(*test.backend->device, 4096, roots[1]).ok());
    ASSERT_TRUE(test.open().ok());
    EXPECT_EQ(test.root()->min_page_id, 2U);
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), value);
    EXPECT_FALSE(test.tree->get_view("other").found());
    test.tree.reset();

    roots[0].min_page_id = 4;
    ASSERT_TRUE(test_metadata::rewrite_root(*test.backend->device, 4096, roots[0]).ok());
    EXPECT_EQ(test.open().code(), Code::kCorruption);
}

// Splits give new pages higher PIDs, merges leave frames under PIDs that are
// no longer mapped, and large values add overflow frames. Through all of it
// the value stays at or below the lowest frame of the durable image, and
// every reopen returns exactly that frame's PID.
TEST(MinPageIdReopen, StaysAtOrBelowTheLowestFrameThroughSplitsMergesAndLargeValues)
{
    TestDurableTree test;
    test.config.max_delta_len    = 0;
    test.config.leaf_split_bytes = 200;
    test.config.leaf_merge_bytes = 60;
    ASSERT_TRUE(test.open().ok());
    // The namespace starts above PID 0, so a value of zero would not satisfy
    // the bound, and the lowest frame belongs to the chain of "key", the
    // first key of the tree.
    const std::string seed(9000, 's');
    auto              status = test.tree->install_snapshot_native(test_import::overflow_tree_at(5, 2, seed), 5, 7, 6);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_EQ(test.root()->min_page_id, 2U);

    // A reopened root has the exact value; a live one may lie below it.
    uint64_t   lowest = kInvalidPageId;
    const auto check  = [&test, &lowest](bool reopened) {
        const auto root = test.root();
        lowest          = lowest_durable_pid(*root);
        ASSERT_NE(lowest, kInvalidPageId);
        EXPECT_GE(lowest, 2U);
        if (reopened) {
            EXPECT_EQ(root->min_page_id, lowest);
        }
        else {
            EXPECT_LE(root->min_page_id, lowest);
        }
    };
    const auto persist = [&test, &check] {
        const auto flushed = test.tree->flush_with_persistent();
        ASSERT_TRUE(flushed.ok()) << flushed.to_string();
        check(false);
    };

    const int count = 200;
    for (int i = 0; i < count; ++i) {
        SCOPED_TRACE(i);
        const auto value = i % 16 == 3 ? std::string(9000, static_cast<char>('a' + (i % 26))) : "payload" + make_key(i);
        ASSERT_TRUE(test.tree->put(make_key(i), value).ok());
        if (i % 20 == 19) {
            persist();
        }
    }
    EXPECT_GT(test.tree->leaf_count(), 40U);
    ASSERT_TRUE(test.open().ok());
    check(true);
    EXPECT_EQ(lowest, 2U);

    // Every numbered key goes away: the pages that held them are merged into
    // their neighbours and their large values lose their chains.
    test.tree->set_gc_watermark(1000000, 1000000);
    for (int i = 0; i < count; ++i) {
        SCOPED_TRACE(i);
        ASSERT_TRUE(test.tree->del(make_key(i)).ok());
        if (i % 20 == 19) {
            persist();
        }
    }
    EXPECT_EQ(test.tree->leaf_count(), 1U);
    ASSERT_TRUE(test.open().ok());
    check(true);
    EXPECT_EQ(lowest, 2U);

    // The chain of "key" was the lowest frame. Once nothing refers to it the
    // live root still carries its PID, and the reopened root does not.
    ASSERT_TRUE(test.tree->put("key", "small").ok());
    persist();
    EXPECT_GT(lowest, 2U);
    EXPECT_EQ(test.root()->min_page_id, 2U);
    ASSERT_TRUE(test.open().ok());
    check(true);
    EXPECT_GT(lowest, 2U);
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), "small");
    EXPECT_FALSE(test.tree->get_view(make_key(0)).found());
}
} // namespace crowdb::tree
