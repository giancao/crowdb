// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/overflow_page_block.h"
#include "btree/tree_core_checkpoint_internal.h"
#include "common/test_tree_core_chunk.h"
#include "page_store/checkpoint_page_store.h"
#include "page_store/chunk/chunk_frame.h"
#include "page_store/chunk/chunk_purpose.h"
#include "page_store/chunk/sparse_page_strips.h"
#include "snapshot/operation_wait.h"
#include "snapshot/primary_page_block.h"

namespace crowdb::tree
{
namespace
{
class FaultTransport final : public test_chunk::TestRootTransport
{
  public:
    using TestRootTransport::TestRootTransport;
    PagePurpose fail = PagePurpose::kInvalid;

    Status write_fixed_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, const uint8_t *data, size_t length,
                              detail::ChunkIoContext context) override
    {
        if (detail::chunk_purpose(id) == fail) {
            return Status::unavailable();
        }
        return TestRootTransport::write_fixed_mirror(id, mirror, offset, data, length, context);
    }
};

Status relocate(TreeCore &core)
{
    auto options                 = checkpoint_detail::defaults(core);
    options.with_page_relocation = true;
    std::shared_ptr<CheckpointOperation> operation;
    auto                                 status = core.prepare_checkpoint(options, &operation);
    return status.ok() ? detail::wait_snapshot_operation(operation) : status;
}

void observe_frame(TreeCore &core, bool overflow)
{
    const auto view  = core.capture();
    auto       block = view->mapping.get(view->root_page_id)->primary->frame.page_block;
    if (overflow) {
        ASSERT_TRUE(block->overflow);
        ASSERT_FALSE(block->overflow->pages.empty());
        block = block->overflow->pages.begin()->second.page_block;
    }
    const auto                   &pack = block->chunk->pack;
    const SparsePageStrips::Strip strip{
        .chunk      = pack.chunk,
        .range      = {.offset = pack.offset, .length = detail::chunk_allocated_length(pack.length, pack.purpose)},
        .created_ms = 1
    };
    core.page_chunk_store()->sparse_strips->update({&strip, 1}, [](const auto &) { return false; });
}

TEST(ChunkRelocationRetry, PageAndMappingWriteFailuresLeaveOldRootAndRetryableHint)
{
    const std::string value(20000, 'v');
    for (const auto &[fail, overflow] : {
             std::pair{PagePurpose::kBtreePage, false},
             std::pair{PagePurpose::kPageIndex, false},
             std::pair{PagePurpose::kBtreePage, true },
             std::pair{PagePurpose::kPageIndex, true }
    }) {
        SCOPED_TRACE(overflow);
        SCOPED_TRACE(static_cast<int>(fail));
        test_chunk::TestCoreChunk test;
        auto                      transport = std::make_shared<FaultTransport>(test.backend.catalog);
        test.backend.transport              = transport;
        test.configure_store(0);
        ASSERT_TRUE(test.open().ok());
        ASSERT_TRUE(test.put(1, value).ok());
        test.store->request_wal_offset(4096);
        ASSERT_TRUE(test.tree->flush_with_persistent().ok());
        auto &core = *TreeCoreAccess::get(*test.tree);
        observe_frame(core, overflow);
        transport->fail = fail;
        auto failed     = relocate(core);
        EXPECT_FALSE(failed.ok());
        EXPECT_EQ(test.store->manifest_generation(), 1U);
        EXPECT_EQ(test.tree->get_view("key").value().to_string(), value);
        EXPECT_TRUE(core.page_chunk_store()->sparse_strips->select(0));
        transport->fail = PagePurpose::kInvalid;
        auto status     = relocate(core);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(test.store->manifest_generation(), 2U);
        EXPECT_FALSE(core.page_chunk_store()->sparse_strips->select(0));
        test.tree.reset();
        ASSERT_TRUE(test.open().ok());
        EXPECT_EQ(test.tree->get_view("key").value().to_string(), value);
        EXPECT_EQ(test.store->durable_wal_offset(), 4096U);
    }
}

TEST(ChunkRelocationRetry, UnknownRootCommitRecoversOneGenerationAndReopenStartsEmpty)
{
    test_chunk::TestCoreChunk test;
    ASSERT_TRUE(test.open().ok());
    ASSERT_TRUE(test.put(1, "same").ok());
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    auto &core = *TreeCoreAccess::get(*test.tree);
    observe_frame(core, false);
    test.backend.catalog->lose_commit = true;
    test.backend.catalog->fail_query  = true;
    EXPECT_FALSE(relocate(core).ok());
    EXPECT_FALSE(relocate(core).ok());
    EXPECT_EQ(test.backend.catalog->commit_calls, 2U);
    test.tree.reset();
    test.backend.catalog->fail_query = false;
    ASSERT_TRUE(test.open().ok());
    EXPECT_EQ(test.store->manifest_generation(), 2U);
    auto &opened = *TreeCoreAccess::get(*test.tree);
    EXPECT_FALSE(opened.page_chunk_store()->sparse_strips->due(UINT64_MAX));
    const auto            writes             = test.backend.transport->writes;
    std::atomic<unsigned> reads              = 0;
    test.backend.transport->after_read_async = [&](auto) {
        ++reads;
        return false;
    };
    ASSERT_TRUE(relocate(opened).ok());
    EXPECT_EQ(reads.load(), 0U);
    EXPECT_EQ(test.backend.transport->writes, writes);
    EXPECT_EQ(test.backend.catalog->begin_calls, 0U);
    test.backend.transport->after_read_async = {};
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), "same");
}
} // namespace
} // namespace crowdb::tree
