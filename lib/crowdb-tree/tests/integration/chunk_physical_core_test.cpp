// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_tree_core_chunk.h"
#include "page_store/chunk/chunk_purpose.h"

namespace crowdb::tree
{
TEST(ChunkPhysicalCore, SingleIoCheckpointReportsAllPhysicalMirrorAllocationsIncludingIndexPacks)
{
    test_chunk::TestCoreChunk test(4096);
    ASSERT_TRUE(test.open().ok());
    ASSERT_TRUE(test.put(1, std::string(20000, 'x')).ok());
    auto status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    uint64_t expected = 0;
    bool     index    = false;
    for (const auto &[identity, receipt] : test.backend.transport->receipts) {
        (void)identity;
        expected += receipt.physical_bytes;
        index |= detail::chunk_purpose(receipt.chunk) == PagePurpose::kPageIndex;
    }
    ASSERT_TRUE(index);
    ASSERT_GT(expected, 0U);
    EXPECT_EQ(test.tree->tree_state_stats().resources.allocated_page_block_bytes, expected);
    const auto first = expected;
    ASSERT_TRUE(test.put(2, "small").ok());
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    expected = 0;
    for (const auto &[identity, receipt] : test.backend.transport->receipts) {
        (void)identity;
        expected += receipt.physical_bytes;
    }
    // The batches of the second checkpoint went behind earlier ones in the
    // open chunks, whose strips already hold them; only a pipe that had not
    // written yet creates a chunk.
    EXPECT_GE(expected, first);
    EXPECT_LE(test.backend.transport->ids.size(), 4U);
    EXPECT_EQ(test.tree->tree_state_stats().resources.allocated_page_block_bytes, expected);
    // Pages that do not fit get the chunk more strips, and the ledger follows
    // the chunk's new size.
    for (uint64_t sequence = 3; sequence <= 4; ++sequence) {
        ASSERT_TRUE(test.put(sequence, std::string(600000, 'y')).ok());
        ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    }
    EXPECT_GT(test.backend.transport->appends, 0U);
    expected = 0;
    for (const auto &[identity, receipt] : test.backend.transport->receipts) {
        (void)identity;
        expected += receipt.physical_bytes;
    }
    EXPECT_GT(expected, first);
    EXPECT_EQ(test.tree->tree_state_stats().resources.allocated_page_block_bytes, expected);
}
} // namespace crowdb::tree
