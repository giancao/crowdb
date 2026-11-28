// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_access.h"
#include "common/test_tree_core_chunk.h"
#include "native_import_test_support.h"
#include "page_store/chunk/page_chunk_store_state.h"

namespace crowdb::tree
{
namespace
{
using test_chunk::TestCoreChunk;

std::shared_ptr<const TreeRoot> root_of(const TestCoreChunk &test)
{
    return TreeCoreAccess::get(*test.tree)->capture();
}

// The bound in the manifest of the root the store last committed or opened.
uint64_t manifest_min_page_id(const TestCoreChunk &test)
{
    const auto backend =
        std::dynamic_pointer_cast<PageChunkStoreState>(TreeCoreAccess::get(*test.tree)->page_chunk_store());
    const auto manifest = backend ? backend->committed_root.load(std::memory_order_acquire) : nullptr;
    EXPECT_TRUE(manifest);
    return manifest ? manifest->identity.min_page_id : 0;
}
} // namespace

// A Chunk root manifest names the lowest frame of the image it commits, and
// the root opened from it has that value.
TEST(MinPageIdChunk, TheManifestNamesTheLowestFrameAndAReopenedRootHasIt)
{
    TestCoreChunk test;
    auto          status = test.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    const std::string value(9000, 'c');
    status = test.tree->install_snapshot_native(test_import::overflow_tree_at(5, 2, value), 5, 7, 6);
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(root_of(test)->min_page_id, 2U);
    EXPECT_EQ(manifest_min_page_id(test), 2U);

    // The chain loses its reference: the live root keeps its bound and the
    // manifest of the new image names the leaf.
    ASSERT_TRUE(test.put(8, "small").ok());
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(root_of(test)->min_page_id, 2U);
    EXPECT_EQ(manifest_min_page_id(test), 5U);

    test.tree.reset();
    status = test.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(root_of(test)->min_page_id, 5U);
    EXPECT_EQ(manifest_min_page_id(test), 5U);
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), "small");
}

// A fresh Chunk tree has its empty leaf at PID 0.
TEST(MinPageIdChunk, AFreshTreeCommitsZero)
{
    TestCoreChunk test;
    auto          status = test.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(test.put(1, std::string(20000, 'v')).ok());
    status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(manifest_min_page_id(test), 0U);
    test.tree.reset();
    status = test.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(root_of(test)->min_page_id, 0U);
}
} // namespace crowdb::tree
