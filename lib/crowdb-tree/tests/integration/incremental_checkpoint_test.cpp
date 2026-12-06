// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// PT6d: incremental snapshot writes only dirty pages, retains clean pages'
// durable addrs, and reopens to identical state.
#include "crowdb-tree/crowdb-tree.h"
#include "crowdb-tree/page_store/page_store.h"
#include "runtime_tree_access.h"
#include "snapshot/primary_page_block.h"

#include <gtest/gtest.h>

#include <array>
#include <chrono>
#include <map>
#include <memory>
#include <string>
#include <vector>

using namespace crowdb::tree;

namespace
{
Batch put_one(const std::string &k, const std::string &v)
{
    return Batch{{{.key = k, .kind = OpKind::kPut, .value = v}}};
}

std::string key(int i)
{
    std::array<char, 16> buf{};
    snprintf(buf.data(), buf.size(), "key%05d", i);
    return buf.data();
}

// Bounded batches exercise real byte-aware splitting without relying on one
// oversized leaf or a pointer-delta chain.
void fill(Crowdbtree *tree, int count, std::map<std::string, std::string> *oracle)
{
    for (int first = 0; first < count; first += 100) {
        Batch     batch;
        const int last = std::min(first + 100, count);
        for (int index = first; index < last; ++index) {
            auto value = "val" + std::to_string(index);
            batch.ops.push_back({.key = key(index), .kind = OpKind::kPut, .value = value});
            (*oracle)[key(index)] = value;
        }
        ASSERT_TRUE(tree->apply(static_cast<uint64_t>(last), batch).ok());
        tree->force_advance_slot(static_cast<uint64_t>(last));
        ASSERT_TRUE(tree->flush().ok());
    }
}

using DurableLocations = std::map<uint64_t, std::pair<uint64_t, uint64_t>>;

DurableLocations durable_locations(Crowdbtree &tree)
{
    DurableLocations result;
    RuntimeTreeAccess_for_tests::capture(tree)->mapping.visit(
        &result, [](void *raw, uint64_t pid, const std::shared_ptr<const PageEntry> &page) {
            if (page->primary && page->primary->frame.page_block) {
                auto       &out        = *static_cast<DurableLocations *>(raw);
                const auto &page_block = *page->primary->frame.page_block;
                out.emplace(pid, std::pair{page_block.address, page_block.length});
            }
        });
    return result;
}

std::vector<uint64_t> ordered_leaves(Crowdbtree &tree)
{
    const auto            view = RuntimeTreeAccess_for_tests::capture(tree);
    std::vector<uint64_t> result;
    std::vector<uint64_t> pending{view->root_page_id};
    while (!pending.empty()) {
        const auto pid = pending.back();
        pending.pop_back();
        const auto page = view->mapping.get(pid);
        if (page->leaf) {
            result.push_back(pid);
        }
        else {
            pending.insert(pending.end(), page->inner->children.rbegin(), page->inner->children.rend());
        }
    }
    return result;
}

void expect_untouched_locations(const DurableLocations &before, const DurableLocations &after)
{
    size_t reused  = 0;
    size_t changed = 0;
    for (const auto &[pid, location] : before) {
        auto current = after.find(pid);
        if (current != after.end() && current->second == location) {
            ++reused;
        }
        else {
            ++changed;
        }
    }
    EXPECT_GT(reused, 0U);
    EXPECT_GT(changed, 0U);
    EXPECT_LT(changed, before.size());
}
} // namespace

TEST(IncrementalCheckpoint, SecondCheckpointWithoutChangesWritesNothing)
{
    PageMemStore store(1);
    Config       opt;
    opt.page_store       = &store;
    opt.max_delta_len    = 1;
    opt.leaf_split_bytes = 160;
    opt.frame_bytes      = 4096;
    Crowdbtree t(opt);

    std::map<std::string, std::string> oracle;
    fill(&t, 200, &oracle);

    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
    uint64_t first = t.last_snapshot_pages_written();
    EXPECT_GT(first, 1U); // a multi-page tree: everything was dirty

    // No mutations between snapshots -> nothing should be rewritten.
    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
    EXPECT_EQ(t.last_snapshot_pages_written(), 0U);
}

TEST(IncrementalCheckpoint, SingleKeyEditRewritesOnlyItsPath)
{
    PageMemStore store(1);
    Config       opt;
    opt.page_store       = &store;
    opt.max_delta_len    = 1;
    opt.leaf_split_bytes = 160;
    opt.frame_bytes      = 4096;
    Crowdbtree t(opt);

    std::map<std::string, std::string> oracle;
    fill(&t, 200, &oracle);

    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
    uint64_t total = t.last_snapshot_pages_written();
    ASSERT_GT(total, 4U); // several leaves + inner level(s)

    // Touch exactly one key, flush, snapshot again.
    uint64_t slot = t.contiguous_slot() + 1;
    ASSERT_TRUE(t.apply(slot, put_one(key(7), "updated")).ok());
    t.force_advance_slot(slot);
    ASSERT_TRUE(t.flush().ok());
    oracle[key(7)] = "updated";
    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());

    uint64_t rewritten = t.last_snapshot_pages_written();
    EXPECT_GE(rewritten, 1U);    // the touched leaf was folded + written
    EXPECT_LT(rewritten, total); // unchanged leaves/inners were retained
}

TEST(IncrementalCheckpoint, UnchangedCheckpointPreservesExactPageLocations)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 160;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    fill(&tree, 200, &oracle);
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    const auto before = durable_locations(tree);
    ASSERT_GT(before.size(), 4U);
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    EXPECT_EQ(durable_locations(tree), before);
    EXPECT_EQ(tree.last_snapshot_pages_written(), 0U);
    ASSERT_TRUE(tree.apply(tree.contiguous_slot() + 1, put_one(key(7), "updated")).ok());
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    expect_untouched_locations(before, durable_locations(tree));
}

TEST(IncrementalCheckpoint, LargeTreeEditPreservesUntouchedPhysicalPages)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 160;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    fill(&tree, 4096, &oracle);
    const auto work          = RuntimeTreeAccess_for_tests::core(tree).publisher().work_metrics();
    const auto before_splits = work->counters.snapshot()[static_cast<size_t>(TreeWorkCause::Checkpoint)]
                                                        [static_cast<size_t>(TreeWorkCounter::SplitOperations)];
    const auto started       = std::chrono::steady_clock::now();
    const auto initial       = tree.flush_with_persistent();
    const auto elapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
    ASSERT_TRUE(initial.ok()) << initial.to_string();
    const auto windows = work->counters.snapshot()[static_cast<size_t>(TreeWorkCause::Checkpoint)]
                                                  [static_cast<size_t>(TreeWorkCounter::SplitOperations)] -
                         before_splits;
    EXPECT_EQ(windows, 0U);
    RecordProperty("checkpoint_split_transactions", std::to_string(windows));
    RecordProperty("initial_checkpoint_ms", std::to_string(elapsed.count()));
    const auto before = durable_locations(tree);
    ASSERT_GT(before.size(), 1024U);
    ASSERT_TRUE(tree.apply(tree.contiguous_slot() + 1, put_one(key(7), "updated")).ok());
    const auto updated = tree.flush_with_persistent();
    ASSERT_TRUE(updated.ok()) << updated.to_string();
    expect_untouched_locations(before, durable_locations(tree));
    EXPECT_LT(tree.last_snapshot_pages_written(), before.size());
}

TEST(IncrementalCheckpoint, MiddleLeafSplitAndMergeKeepOuterLeafLocations)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 160;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    fill(&tree, 400, &oracle);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    auto leaves = ordered_leaves(tree);
    ASSERT_GT(leaves.size(), 8U);
    const auto middle = leaves.size() / 2;
    const auto left   = leaves[middle - 1];
    const auto target = leaves[middle];
    const auto right  = leaves[middle + 1];
    const auto before = durable_locations(tree);
    const auto lower  = RuntimeTreeAccess_for_tests::capture(tree)->mapping.get(target)->leaf->range.lower;
    if (!lower.has_value()) {
        FAIL() << "the middle leaf has no lower bound";
    }
    const auto first = Slice(*lower).to_string();

    // Grow only the middle leaf until it splits.
    Batch grow;
    for (int index = 0; index < 40; ++index) {
        const auto added = first + "-" + std::to_string(100 + index);
        grow.ops.push_back({.key = added, .kind = OpKind::kPut, .value = "grown"});
        oracle[added] = "grown";
    }
    auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, grow).ok());
    tree.force_advance_slot(slot);
    ASSERT_TRUE(tree.flush().ok());
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    auto split       = ordered_leaves(tree);
    auto split_at    = std::ranges::find(split, left);
    auto split_until = std::ranges::find(split, right);
    ASSERT_NE(split_at, split.end());
    ASSERT_NE(split_until, split.end());
    ASSERT_GT(split_until - split_at, 2);
    ASSERT_GT(split.size(), leaves.size());
    auto after = durable_locations(tree);
    for (const auto pid : leaves) {
        if (pid != target) {
            EXPECT_EQ(after.at(pid), before.at(pid)) << pid;
        }
    }

    // Empty the leaves between the two outer ones. They join the left one in
    // the same persistent round; every leaf beyond that pair stays in place.
    tree.set_gc_watermark(1000000, 1000000);
    Batch shrink;
    for (auto at = split_at + 1; at != split_until; ++at) {
        const auto page = RuntimeTreeAccess_for_tests::capture(tree)->mapping.get(*at);
        for (const auto &[key, value] : oracle) {
            if (page->leaf->range.contains(Slice(key))) {
                shrink.ops.push_back({.key = key, .kind = OpKind::kDelete, .value = {}});
            }
        }
    }
    ASSERT_FALSE(shrink.ops.empty());
    for (const auto &op : shrink.ops) {
        oracle.erase(op.key);
    }
    slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, shrink).ok());
    tree.force_advance_slot(slot);
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    const auto merged = ordered_leaves(tree);
    EXPECT_EQ(merged.size(), leaves.size() - 1);
    const auto joined = std::ranges::find(merged, left);
    ASSERT_NE(joined, merged.end());
    ASSERT_NE(joined + 1, merged.end());
    EXPECT_EQ(*(joined + 1), right);
    after = durable_locations(tree);
    for (const auto pid : leaves) {
        if (pid != target && pid != left) {
            EXPECT_EQ(after.at(pid), before.at(pid)) << pid;
        }
    }

    std::vector<scan_entry> entries;
    bool                    truncated = false;
    ASSERT_TRUE(tree.scan(Slice(), Slice(), Slice(), 0, 0, false, 0, &entries, &truncated).ok());
    ASSERT_EQ(entries.size(), oracle.size());
    auto expected = oracle.begin();
    for (const auto &entry : entries) {
        EXPECT_EQ(entry.key, expected->first);
        EXPECT_EQ(entry.value, expected->second);
        ++expected;
    }
}

// With a durable page store an ordinary flush does not join sibling leaves:
// two adjacent leaves emptied by deletes stay two leaves until a persistent round.
TEST(IncrementalCheckpoint, OrdinaryFlushDoesNotMergeSiblingLeaves)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 1024;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    Batch                              batch;
    for (int index = 0; index < 200; ++index) {
        auto value = std::string(200, static_cast<char>('a' + (index % 26)));
        batch.ops.push_back({.key = key(index), .kind = OpKind::kPut, .value = value});
        oracle[key(index)] = value;
    }
    ASSERT_TRUE(tree.apply(1, batch).ok());
    tree.force_advance_slot(1);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    const auto leaves = ordered_leaves(tree);
    ASSERT_GT(leaves.size(), 8U);
    Batch remove;
    {
        const auto view = RuntimeTreeAccess_for_tests::capture(tree);
        for (const auto at : {leaves.size() / 2, (leaves.size() / 2) + 1}) {
            const auto page = view->mapping.get(leaves[at]);
            for (const auto &[key, value] : oracle) {
                if (page->leaf->range.contains(Slice(key))) {
                    remove.ops.push_back({.key = key, .kind = OpKind::kDelete, .value = {}});
                }
            }
        }
    }
    ASSERT_GT(remove.ops.size(), 2U);
    for (const auto &op : remove.ops) {
        oracle.erase(op.key);
    }
    tree.set_gc_watermark(1000000, 1000000);
    const auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, remove).ok());
    tree.force_advance_slot(slot);
    ASSERT_TRUE(tree.flush().ok());
    EXPECT_EQ(ordered_leaves(tree), leaves);

    std::vector<scan_entry> entries;
    bool                    truncated = false;
    ASSERT_TRUE(tree.scan(Slice(), Slice(), Slice(), 0, 0, false, 0, &entries, &truncated).ok());
    ASSERT_EQ(entries.size(), oracle.size());
    auto expected = oracle.begin();
    for (const auto &entry : entries) {
        EXPECT_EQ(entry.key, expected->first);
        EXPECT_EQ(entry.value, expected->second);
        ++expected;
    }
}

// An ordinary flush empties the first leaf; the persistent round joins it
// with its neighbor and the store reopens.
TEST(IncrementalCheckpoint, PersistentRoundJoinsLeavesAnOrdinaryFlushEmptied)
{
    PageMemStore store(1);
    Config       options;
    options.page_store                       = &store;
    options.leaf_split_bytes                 = 160;
    options.frame_bytes                      = 4096;
    auto                               owner = std::make_unique<Crowdbtree>(options);
    auto                              &tree  = *owner;
    std::map<std::string, std::string> oracle;
    fill(&tree, 400, &oracle);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    const auto leaves = ordered_leaves(tree);
    ASSERT_GT(leaves.size(), 60U);
    Batch remove;
    {
        const auto view = RuntimeTreeAccess_for_tests::capture(tree);
        for (size_t at = 0; at != 1; ++at) {
            const auto page = view->mapping.get(leaves[at]);
            for (const auto &[key, value] : oracle) {
                if (page->leaf->range.contains(Slice(key))) {
                    remove.ops.push_back({.key = key, .kind = OpKind::kDelete, .value = {}});
                }
            }
        }
    }
    ASSERT_FALSE(remove.ops.empty());
    for (const auto &op : remove.ops) {
        oracle.erase(op.key);
    }
    tree.set_gc_watermark(1000000, 1000000);
    const auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, remove).ok());
    tree.force_advance_slot(slot);
    ASSERT_TRUE(tree.flush().ok());
    ASSERT_EQ(ordered_leaves(tree), leaves);
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    EXPECT_EQ(ordered_leaves(tree).size(), leaves.size() - 1);

    owner.reset();
    std::unique_ptr<Crowdbtree> reopened;
    const auto                  status = Crowdbtree::open(options, &reopened);
    ASSERT_TRUE(status.ok()) << status.to_string();
    std::vector<scan_entry> entries;
    bool                    truncated = false;
    ASSERT_TRUE(reopened->scan(Slice(), Slice(), Slice(), 0, 0, false, 0, &entries, &truncated).ok());
    EXPECT_EQ(entries.size(), oracle.size());
}

// A long run of emptied leaves joins in one persistent round.
TEST(IncrementalCheckpoint, ManyAdjacentEmptiedLeavesJoinInOnePersistentRound)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 160;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    fill(&tree, 400, &oracle);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    const auto leaves = ordered_leaves(tree);
    ASSERT_GT(leaves.size(), 90U);
    Batch remove;
    {
        const auto view = RuntimeTreeAccess_for_tests::capture(tree);
        for (size_t at = 5; at != 85; ++at) {
            const auto page = view->mapping.get(leaves[at]);
            for (const auto &[key, value] : oracle) {
                if (page->leaf->range.contains(Slice(key))) {
                    remove.ops.push_back({.key = key, .kind = OpKind::kDelete, .value = {}});
                }
            }
        }
    }
    ASSERT_FALSE(remove.ops.empty());
    for (const auto &op : remove.ops) {
        oracle.erase(op.key);
    }
    tree.set_gc_watermark(1000000, 1000000);
    const auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, remove).ok());
    tree.force_advance_slot(slot);
    const auto flushed = tree.flush_with_persistent();
    ASSERT_TRUE(flushed.ok()) << flushed.to_string();
    EXPECT_EQ(ordered_leaves(tree).size(), leaves.size() - 80);

    std::vector<scan_entry> entries;
    bool                    truncated = false;
    ASSERT_TRUE(tree.scan(Slice(), Slice(), Slice(), 0, 0, false, 0, &entries, &truncated).ok());
    EXPECT_EQ(entries.size(), oracle.size());
}

TEST(IncrementalCheckpoint, EmptiedLeafMergesIntoItsNeighborInTheSamePersistentRound)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 160;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    fill(&tree, 400, &oracle);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    const auto leaves = ordered_leaves(tree);
    ASSERT_GT(leaves.size(), 8U);
    const auto target = leaves[leaves.size() / 2];
    const auto before = durable_locations(tree);
    Batch      remove;
    {
        const auto page = RuntimeTreeAccess_for_tests::capture(tree)->mapping.get(target);
        for (const auto &[key, value] : oracle) {
            if (page->leaf->range.contains(Slice(key))) {
                remove.ops.push_back({.key = key, .kind = OpKind::kDelete, .value = {}});
            }
        }
    }
    ASSERT_FALSE(remove.ops.empty());
    for (const auto &op : remove.ops) {
        oracle.erase(op.key);
    }
    tree.set_gc_watermark(1000000, 1000000);
    const auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, remove).ok());
    tree.force_advance_slot(slot);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    // The neighbors are above the merge target; a leaf without records joins anyway.
    const auto merged = ordered_leaves(tree);
    EXPECT_EQ(merged.size(), leaves.size() - 1);
    const auto view = RuntimeTreeAccess_for_tests::capture(tree);
    for (const auto pid : merged) {
        EXPECT_GT(view->mapping.get(pid)->metrics.page_size_bytes, kFrameHeaderSize + kFrameTrailerSize) << pid;
    }
    const auto after     = durable_locations(tree);
    size_t     rewritten = 0;
    for (const auto pid : merged) {
        if (before.contains(pid) && after.at(pid) != before.at(pid)) {
            ++rewritten;
        }
    }
    EXPECT_LE(rewritten, 1U);

    std::vector<scan_entry> entries;
    bool                    truncated = false;
    ASSERT_TRUE(tree.scan(Slice(), Slice(), Slice(), 0, 0, false, 0, &entries, &truncated).ok());
    ASSERT_EQ(entries.size(), oracle.size());
    auto expected = oracle.begin();
    for (const auto &entry : entries) {
        EXPECT_EQ(entry.key, expected->first);
        EXPECT_EQ(entry.value, expected->second);
        ++expected;
    }
}

TEST(IncrementalCheckpoint, TombstonesAboveTheGcFloorKeepTheLeafUntilTheFloorAdvances)
{
    PageMemStore store(1);
    Config       options;
    options.page_store       = &store;
    options.leaf_split_bytes = 160;
    options.frame_bytes      = 4096;
    Crowdbtree                         tree(options);
    std::map<std::string, std::string> oracle;
    fill(&tree, 400, &oracle);
    ASSERT_TRUE(tree.flush_with_persistent().ok());

    const auto leaves = ordered_leaves(tree);
    ASSERT_GT(leaves.size(), 8U);
    const auto target = leaves[leaves.size() / 2];
    Batch      remove;
    {
        const auto page = RuntimeTreeAccess_for_tests::capture(tree)->mapping.get(target);
        for (const auto &[key, value] : oracle) {
            if (page->leaf->range.contains(Slice(key))) {
                remove.ops.push_back({.key = key, .kind = OpKind::kDelete, .value = {}});
            }
        }
    }
    ASSERT_FALSE(remove.ops.empty());
    const auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, remove).ok());
    tree.force_advance_slot(slot);
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    EXPECT_EQ(ordered_leaves(tree).size(), leaves.size());
    EXPECT_GT(RuntimeTreeAccess_for_tests::capture(tree)->mapping.get(target)->metrics.page_size_bytes,
              kFrameHeaderSize + kFrameTrailerSize);

    tree.set_gc_watermark(1000000, 1000000);
    ASSERT_TRUE(tree.flush_with_persistent().ok());
    EXPECT_EQ(ordered_leaves(tree).size(), leaves.size() - 1);
}

TEST(IncrementalCheckpoint, SpaceIsReusedAcrossManyCheckpoints)
{
    PageMemStore store(1);
    Config       opt;
    // Keep the newest root alone so superseded extents are released as
    // soon as the commit record that names them is overwritten.
    opt.min_retained_roots         = 1;
    opt.root_retention_duration_ms = 0;
    opt.page_store                 = &store;
    opt.max_delta_len              = 1;
    opt.leaf_split_bytes           = 160;
    opt.frame_bytes                = 4096;

    std::map<std::string, std::string> oracle;
    uint64_t                           early = 0;
    {
        Crowdbtree t(opt);
        fill(&t, 100, &oracle);
        ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());

        // Rewrite the SAME small key set every round and snapshot. With durable-page
        // GC, freed extents from two snapshots ago are reused, so the file reaches a
        // steady size instead of growing ~linearly in the number of rounds.
        uint64_t slot = 100000;
        t.force_advance_slot(99999);
        for (int round = 0; round < 50; ++round) {
            for (int i : {1, 2, 3, 4, 5}) {
                std::string v = "r" + std::to_string(round);
                ASSERT_TRUE(t.apply(slot, put_one(key(i), v)).ok());
                ASSERT_TRUE(t.flush().ok());
                oracle[key(i)] = v;
                ++slot;
            }
            ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
            if (round == 9) {
                early = store.size();
            }
        }
        uint64_t late = store.size();
        ASSERT_GT(early, 0U);
        // Steady state: rewriting fixed-size pages reuses exactly-sized freed gaps,
        // so the file barely grows over the last 40 rounds (a small slack covers
        // two-generation retention / manifest jitter).
        EXPECT_LE(late, early + (static_cast<uint64_t>(8) * 4096U));
    }

    std::unique_ptr<Crowdbtree> t2;
    ASSERT_TRUE(Crowdbtree::open(opt, &t2).ok());
    for (const auto &kv : oracle) {
        std::string v;
        uint64_t    s;
        ASSERT_TRUE(t2->get(Slice(kv.first), &s, &v)) << "missing " << kv.first;
        EXPECT_EQ(v, kv.second) << "key " << kv.first;
    }
}

TEST(IncrementalCheckpoint, ReopenAfterIncrementalSeesAllValues)
{
    PageMemStore store(1);
    Config       opt;
    opt.page_store       = &store;
    opt.max_delta_len    = 1;
    opt.leaf_split_bytes = 160;
    opt.frame_bytes      = 4096;

    std::map<std::string, std::string> oracle;
    {
        Crowdbtree t(opt);
        fill(&t, 200, &oracle);
        ASSERT_TRUE(t.flush_with_persistent(nullptr).ok()); // snapshot 1: full image

        // Mutate a spread of keys across different leaves, then snapshot again.
        uint64_t slot = 100000;
        t.force_advance_slot(99999);
        for (int i : {3, 50, 99, 150, 199}) {
            ASSERT_TRUE(t.apply(slot, put_one(key(i), "v2_" + std::to_string(i))).ok());
            ASSERT_TRUE(t.flush().ok());
            oracle[key(i)] = "v2_" + std::to_string(i);
            ++slot;
        }
        ASSERT_TRUE(t.flush_with_persistent(nullptr).ok()); // snapshot 2: incremental
        EXPECT_LT(t.last_snapshot_pages_written(), 200U);   // not a full rewrite
    }

    // Reopen from the incremental snapshot: unchanged keys are read from the
    // first snapshot's region (retained addrs); mutated keys from the second.
    std::unique_ptr<Crowdbtree> t2;
    ASSERT_TRUE(Crowdbtree::open(opt, &t2).ok());
    for (const auto &kv : oracle) {
        std::string v;
        uint64_t    s;
        ASSERT_TRUE(t2->get(Slice(kv.first), &s, &v)) << "missing " << kv.first;
        EXPECT_EQ(v, kv.second) << "key " << kv.first;
    }
}

TEST(IncrementalCheckpoint, SnapshotPagesTotalAccumulates)
{
    PageMemStore store(1);
    Config       opt;
    opt.page_store       = &store;
    opt.max_delta_len    = 1;
    opt.leaf_split_bytes = 160;
    opt.frame_bytes      = 4096;
    Crowdbtree t(opt);
    t.init_metrics("s.0.g.0", "mem");

    std::map<std::string, std::string> oracle;
    fill(&t, 200, &oracle);

    // First snapshot: all pages dirty.
    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
    uint64_t first_written = t.last_snapshot_pages_written();
    uint64_t first_total   = t.stats().snapshot_pages_total;
    EXPECT_GT(first_written, 1U);
    EXPECT_EQ(first_total, first_written);

    // Second snapshot with no changes: per-call stays 0, cumulative persists.
    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
    EXPECT_EQ(t.last_snapshot_pages_written(), 0U);
    EXPECT_EQ(t.stats().snapshot_pages_total, first_total);

    // Touch one key, flush, snapshot again: cumulative increases.
    ASSERT_TRUE(t.apply(t.contiguous_slot() + 1, put_one(key(7), "updated")).ok());
    ASSERT_TRUE(t.flush().ok());
    ASSERT_TRUE(t.flush_with_persistent(nullptr).ok());
    uint64_t third_written = t.last_snapshot_pages_written();
    EXPECT_GE(third_written, 1U);
    EXPECT_EQ(t.stats().snapshot_pages_total, first_total + third_written);
}
