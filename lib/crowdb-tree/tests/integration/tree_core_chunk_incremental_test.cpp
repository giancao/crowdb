// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/overflow_page_block.h"
#include "btree/tree_core_checkpoint_internal.h"
#include "common/test_chunk_segments.h"
#include "common/test_tree_core_chunk.h"
#include "page_store/checkpoint_page_store.h"
#include "page_store/chunk/sparse_page_strips.h"
#include "snapshot/chunk_root_codec.h"
#include "snapshot/operation_wait.h"
#include "snapshot/primary_page_block.h"

#include <set>
#include <tuple>

namespace crowdb::tree
{
using test_chunk::Place;
using test_chunk::stored_segments;
using test_chunk::StoredSegment;

TEST(TreeCoreChunkIncremental, UnchangedCheckpointHasZeroWritesAndSameSequenceAfterReopen)
{
    test_chunk::TestCoreChunk test;
    ASSERT_TRUE(test.open().ok());
    ASSERT_TRUE(test.put(1, std::string(20000, 'v')).ok());
    test.store->request_wal_offset(4096);
    uint64_t sequence = 0;
    ASSERT_TRUE(test.tree->flush_with_persistent(nullptr, &sequence).ok());
    const auto writes = test.backend.transport->writes;
    const auto begins = test.backend.catalog->begin_calls;
    for (int iteration = 0; iteration < 2; ++iteration) {
        if (iteration != 0) {
            test.tree.reset();
            ASSERT_TRUE(test.open().ok());
        }
        uint64_t   next   = 0;
        const auto status = test.tree->flush_with_persistent(nullptr, &next);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(next, sequence);
        EXPECT_EQ(test.backend.transport->writes, writes);
        EXPECT_EQ(test.backend.catalog->begin_calls, iteration == 0 ? begins : 0U);
        EXPECT_EQ(test.store->manifest_generation(), 1U);
        EXPECT_EQ(test.tree->get_view("key").value().to_string(), std::string(20000, 'v'));
    }
    test.store->request_wal_offset(8192);
    ASSERT_TRUE(test.tree->flush_with_persistent(nullptr, &sequence).ok());
    EXPECT_EQ(sequence, 2U);
    EXPECT_EQ(test.backend.transport->writes, writes);
    EXPECT_EQ(test.store->durable_wal_offset(), 8192U);
    EXPECT_EQ(test.store->manifest_generation(), 2U);
}

TEST(TreeCoreChunkIncremental, IdleRelocationChangesOnlyTheSelectedOverflowFrame)
{
    test_chunk::TestCoreChunk test;
    ASSERT_TRUE(test.open().ok());
    const std::string value(20000, 'v');
    ASSERT_TRUE(test.put(1, value).ok());
    test.store->request_wal_offset(4096);
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    {
        auto *const core        = TreeCoreAccess::get(*test.tree);
        const auto  before      = core->capture();
        const auto  old_primary = before->mapping.get(before->root_page_id)->primary->frame.page_block;
        ASSERT_TRUE(old_primary->overflow);
        ASSERT_GT(old_primary->overflow->pages.size(), 1U);
        const auto &[pid, entry]           = *old_primary->overflow->pages.begin();
        const auto                   &pack = entry.page_block->chunk->pack;
        const SparsePageStrips::Strip hint{
            .chunk      = pack.chunk,
            .range      = {.offset = pack.offset, .length = detail::chunk_allocated_length(pack.length, pack.purpose)},
            .created_ms = 1
        };
        const auto &hints = core->page_chunk_store()->sparse_strips;
        hints->update({&hint, 1}, [](const auto &) { return false; });
        auto options                 = checkpoint_detail::defaults(*core);
        options.with_page_relocation = true;
        std::shared_ptr<CheckpointOperation> operation;
        ASSERT_TRUE(core->prepare_checkpoint(options, &operation).ok());
        const auto status = detail::wait_snapshot_operation(operation);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_FALSE(hints->select(0));
        const auto after = core->capture();
        EXPECT_EQ(after->coverage, before->coverage);
        EXPECT_EQ(after->root_page_id, before->root_page_id);
        const auto new_primary = after->mapping.get(after->root_page_id)->primary->frame.page_block;
        EXPECT_TRUE(same_chunk_page_block(old_primary->chunk, new_primary->chunk));
        ASSERT_TRUE(new_primary->overflow);
        ASSERT_EQ(new_primary->overflow->pages.size(), old_primary->overflow->pages.size());
        for (const auto &[old_pid, page] : old_primary->overflow->pages) {
            const auto found = new_primary->overflow->pages.find(old_pid);
            ASSERT_NE(found, new_primary->overflow->pages.end());
            EXPECT_EQ(same_chunk_page_block(page.page_block->chunk, found->second.page_block->chunk), old_pid != pid);
        }
        EXPECT_EQ(test.store->durable_wal_offset(), 4096U);
        EXPECT_EQ(test.store->manifest_generation(), 2U);
    }
    test.tree.reset();
    ASSERT_TRUE(test.open().ok());
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), value);
}

TEST(TreeCoreChunkIncremental, OneLeafChangeReusesOtherIndexPacksAndOldReader)
{
    test_chunk::TestCoreChunk test(1024);
    ASSERT_TRUE(test.open().ok());
    const std::string large(600000, 'v');
    ASSERT_TRUE(test.put(1, large).ok());
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    auto held = test.tree->get_view("key");
    ASSERT_TRUE(held.found());
    ChunkRootManifest prior(test.backend.credits.credits.reservation());
    ASSERT_TRUE(decode_chunk_root(test.backend.catalog->committed_manifest, 19, 1, &prior).ok());
    ASSERT_GT(prior.indexes.size(), 1U);
    const auto allocations = test.backend.transport->ids.size();
    const auto stages      = test.backend.catalog->records.size();
    ASSERT_TRUE(test.tree->apply(2, Batch{.ops = {{.key = "other", .kind = OpKind::kPut, .value = "small"}}}).ok());
    const auto status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    ChunkRootManifest current(test.backend.credits.credits.reservation());
    ASSERT_TRUE(decode_chunk_root(test.backend.catalog->committed_manifest, 19, 2, &current).ok());
    ASSERT_EQ(current.indexes.size(), prior.indexes.size());
    size_t changed = 0;
    for (size_t i = 0; i < prior.indexes.size(); ++i) {
        changed += current.indexes[i].pack.stage != prior.indexes[i].pack.stage ? 1 : 0;
    }
    EXPECT_EQ(changed, 1U);
    // One batch of pages and one mapping segment were written, each behind
    // the earlier ones in an open chunk: a writer keeps at most one chunk per
    // pipe and purpose, however many batches it writes.
    EXPECT_EQ(test.backend.catalog->records.size() - stages, 2U);
    EXPECT_LE(test.backend.transport->ids.size(), 4U);
    EXPECT_LE(test.backend.transport->ids.size() - allocations, 1U);
    EXPECT_EQ(held.value().to_string(), large);
    test.tree.reset();
    const auto reopened = test.open();
    ASSERT_TRUE(reopened.ok()) << reopened.to_string();
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), large);
    EXPECT_EQ(test.tree->get_view("other").value().to_string(), "small");
    const auto writes = test.backend.transport->writes;
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    EXPECT_EQ(test.backend.transport->writes, writes);
    EXPECT_EQ(held.value().to_string(), large);
}

TEST(TreeCoreChunkIncremental, PagesOfALaterFlushJoinTheLastMappingSegment)
{
    test_chunk::TestCoreChunk test(1024);
    ASSERT_TRUE(test.open().ok());
    ASSERT_TRUE(test.put(1, "small").ok());
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    ChunkRootManifest prior(test.backend.credits.credits.reservation());
    ASSERT_TRUE(decode_chunk_root(test.backend.catalog->committed_manifest, 19, 1, &prior).ok());
    ASSERT_EQ(prior.indexes.size(), 1U);
    const std::string large(20000, 'v');
    ASSERT_TRUE(test.tree->apply(2, Batch{.ops = {{.key = "other", .kind = OpKind::kPut, .value = large}}}).ok());
    const auto status = test.tree->flush_with_persistent();
    ASSERT_TRUE(status.ok()) << status.to_string();
    ChunkRootManifest current(test.backend.credits.credits.reservation());
    ASSERT_TRUE(decode_chunk_root(test.backend.catalog->committed_manifest, 19, 2, &current).ok());
    // The second flush allocated pages, and they fit in the segment the
    // first root already had.
    ASSERT_GT(current.frame_count, prior.frame_count);
    ASSERT_LE(current.frame_count, kChunkMappingSegmentEntryLimit);
    EXPECT_EQ(current.indexes.size(), 1U);
    EXPECT_EQ(current.indexes[0].frame_count, current.frame_count);
    test.tree.reset();
    const auto reopened = test.open();
    ASSERT_TRUE(reopened.ok()) << reopened.to_string();
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), "small");
    EXPECT_EQ(test.tree->get_view("other").value().to_string(), large);
}

// What retiring a root relies on: for a segment of the older root that the
// newer root replaced, the marks of the replacement are exactly the places
// the older segment listed and the newer root does not.
TEST(TreeCoreChunkIncremental, AReplacedSegmentIsFollowedByOneThatMarksExactlyThePlacesTheNewRootDropped)
{
    test_chunk::TestCoreChunk test(4096);
    ASSERT_TRUE(test.open().ok());
    std::vector<StoredSegment> prior;
    size_t                     marked = 0;
    size_t                     gone   = 0;
    for (uint64_t generation = 1; generation <= 5; ++generation) {
        if (generation == 4) {
            test.tree.reset();
            const auto reopened = test.open();
            ASSERT_TRUE(reopened.ok()) << reopened.to_string();
        }
        // The large value takes about a hundred and fifty overflow pages over
        // three segments; replacing it drops all of them.
        Status status;
        if (generation % 2 == 1) {
            status = test.put(generation, std::string(600000 + generation, static_cast<char>('a' + generation)));
        }
        else {
            const Batch batch{.ops = {{.key = "other", .kind = OpKind::kPut, .value = "small"}}};
            status = test.tree->apply(generation, batch);
        }
        ASSERT_TRUE(status.ok()) << status.to_string();
        const auto flushed = test.tree->flush_with_persistent();
        ASSERT_TRUE(flushed.ok()) << flushed.to_string();
        const auto      current = stored_segments(test, generation);
        std::set<Place> listed;
        for (const auto &segment : current) {
            listed.insert(segment.places.begin(), segment.places.end());
            // Only the first root of the tree has nothing before it, and
            // every later one had the entries of the root before it, also
            // the one written after the reopen.
            if (segment.written_by == generation) {
                EXPECT_TRUE(segment.known);
            }
            if (generation == 1) {
                EXPECT_TRUE(segment.marks.empty());
            }
        }
        for (const auto &old : prior) {
            const auto same = std::ranges::find_if(current, [&](const auto &now) { return now.self == old.self; });
            if (same != current.end()) {
                EXPECT_LT(same->written_by, generation);
                continue; // The newer root reuses this segment.
            }
            std::set<Place> dropped;
            std::ranges::set_difference(old.places, listed, std::inserter(dropped, dropped.end()));
            const auto follows = std::ranges::count_if(
                current, [&](const auto &now) { return now.first >= old.first && now.first <= old.last; });
            ASSERT_LE(follows, 1);
            if (follows == 0) {
                // No segment took over: the newer root lists none of its pages.
                EXPECT_EQ(dropped, old.places);
                ++gone;
                continue;
            }
            const auto next = std::ranges::find_if(
                current, [&](const auto &now) { return now.first >= old.first && now.first <= old.last; });
            EXPECT_EQ(next->written_by, generation);
            EXPECT_TRUE(next->known);
            EXPECT_EQ(next->marks, dropped);
            marked += dropped.size();
        }
        prior = current;
    }
    // Both ways a place leaves a root were exercised: replacing the large
    // value empties the first segment into marks, and the later segments go
    // with nothing taking over.
    EXPECT_GT(marked, kChunkMappingSegmentEntryLimit / 2);
    EXPECT_GT(gone, 0U);
    EXPECT_EQ(test.tree->get_view("other").value().to_string(), "small");
}

TEST(TreeCoreChunkIncremental, CheckpointsShareOpenChunksWhichCloseSealsAndAReopenedWriterStartsNewOnes)
{
    test_chunk::TestCoreChunk test(4096);
    ASSERT_TRUE(test.open().ok());
    constexpr uint64_t kCheckpoints = 6;
    for (uint64_t sequence = 1; sequence <= kCheckpoints; ++sequence) {
        ASSERT_TRUE(test.put(sequence, std::string(20000, static_cast<char>('a' + sequence))).ok());
        const auto status = test.tree->flush_with_persistent();
        ASSERT_TRUE(status.ok()) << status.to_string();
    }
    auto &transport = *test.backend.transport;
    // Two pipes and two purposes: at most four chunks however many
    // checkpoints there were, and more batches than chunks.
    const auto chunks = transport.ids.size();
    EXPECT_LE(chunks, 4U);
    EXPECT_GT(test.backend.catalog->records.size(), chunks);
    EXPECT_EQ(transport.seals, 0U);
    // A root commit tells ChunkDB nothing about a chunk that stays open: the
    // writer keeps where it wrote in memory.
    const auto records = test.backend.catalog->records;
    for (const auto &[stage, record] : records) {
        (void)stage;
        detail::ChunkLayout layout;
        if (!transport.query_chunk({record.chunk_high, record.chunk_low}, &layout).ok()) {
            continue;
        }
        EXPECT_FALSE(layout.sealed);
    }
    test.tree.reset();
    // Closing sealed each open chunk where its writing stopped, which is
    // past every batch written into it.
    EXPECT_EQ(transport.seals, chunks);
    for (const auto &[stage, record] : records) {
        (void)stage;
        detail::ChunkLayout layout;
        if (!transport.query_chunk({record.chunk_high, record.chunk_low}, &layout).ok()) {
            continue;
        }
        EXPECT_TRUE(layout.sealed);
        EXPECT_GE(layout.acknowledged_bytes, record.offset + record.capacity);
    }
    ASSERT_TRUE(test.open().ok());
    EXPECT_EQ(test.tree->get_view("key").value().to_string(),
              std::string(20000, static_cast<char>('a' + kCheckpoints)));
    ASSERT_TRUE(test.put(kCheckpoints + 1, std::string(20000, 'z')).ok());
    ASSERT_TRUE(test.tree->flush_with_persistent().ok());
    // The new writer does not continue its predecessor's chunks.
    EXPECT_GT(transport.ids.size(), chunks);
    EXPECT_LE(transport.ids.size(), chunks + 4);
    EXPECT_EQ(test.tree->get_view("key").value().to_string(), std::string(20000, 'z'));
}
} // namespace crowdb::tree
