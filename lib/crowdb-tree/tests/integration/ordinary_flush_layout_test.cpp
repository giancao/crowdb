// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// An ordinary flush over a durable store keeps a leaf's route and reads no
// base until the leaf may have reached the ordinary split threshold; the
// persistent round lays the leaf out at the regular size.
#include "crowdb-tree/crowdb-tree.h"
#include "crowdb-tree/page_store/page_store.h"
#include "runtime_tree_access.h"
#include "snapshot/primary_page_block.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

using namespace crowdb::tree;

namespace
{
constexpr size_t kSplitBytes = 1024;
// Ordinary rounds lay a leaf out at eight times the regular split size.
constexpr size_t kOrdinarySplitBytes = 8 * kSplitBytes;

// Records every byte range read back from the store.
class RecordingStore : public PageMemStore
{
  public:
    RecordingStore() : PageMemStore(1)
    {
    }

    Status read_at(uint64_t off, uint8_t *buf, size_t len) const override
    {
        {
            const std::scoped_lock lock(mutex_);
            reads_.emplace_back(off, len);
        }
        return PageMemStore::read_at(off, buf, len);
    }

    [[nodiscard]] size_t read_count() const
    {
        const std::scoped_lock lock(mutex_);
        return reads_.size();
    }

    // Whether a read at or after `first` touched [address, address + length).
    [[nodiscard]] bool read_since(size_t first, uint64_t address, uint64_t length) const
    {
        const std::scoped_lock lock(mutex_);
        return std::ranges::any_of(
            reads_.begin() + static_cast<std::ptrdiff_t>(first), reads_.end(),
            [&](const auto &read) { return read.first < address + length && address < read.first + read.second; });
    }

  private:
    mutable std::mutex                               mutex_;
    mutable std::vector<std::pair<uint64_t, size_t>> reads_;
};

Config durable(PageStore *store)
{
    Config options;
    options.page_store       = store;
    options.leaf_split_bytes = kSplitBytes;
    options.frame_bytes      = 4096;
    return options;
}

std::string key(int index)
{
    std::array<char, 16> buffer{};
    snprintf(buffer.data(), buffer.size(), "key%05d", index);
    return buffer.data();
}

using Oracle = std::map<std::string, std::string>;

void put(Crowdbtree &tree, int first, int count, size_t value_bytes, Oracle *oracle)
{
    Batch batch;
    for (int index = first; index < first + count; ++index) {
        auto value = std::string(value_bytes, static_cast<char>('a' + (index % 26)));
        batch.ops.push_back({.key = key(index), .kind = OpKind::kPut, .value = value});
        (*oracle)[key(index)] = std::move(value);
    }
    const auto slot = tree.contiguous_slot() + 1;
    ASSERT_TRUE(tree.apply(slot, batch).ok());
    tree.force_advance_slot(slot);
}

// Leaves in key order. A reopened Tree has no index page in memory, so the
// order comes from the leaf ranges instead of the routing.
std::vector<std::shared_ptr<const PageEntry>> leaves(Crowdbtree &tree)
{
    std::vector<std::shared_ptr<const PageEntry>> result;
    RuntimeTreeAccess_for_tests::capture(tree)->mapping.visit(
        &result, [](void *raw, uint64_t /*pid*/, const std::shared_ptr<const PageEntry> &page) {
            if (page->leaf) {
                static_cast<std::vector<std::shared_ptr<const PageEntry>> *>(raw)->push_back(page);
            }
        });
    std::ranges::sort(result, [](const auto &left, const auto &right) {
        const auto &a = left->leaf->range.lower;
        const auto &b = right->leaf->range.lower;
        return b && (!a || Slice(*a) < Slice(*b));
    });
    return result;
}

void expect_contents(Crowdbtree &tree, const Oracle &oracle)
{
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
} // namespace

TEST(OrdinaryFlushLayout, LeafBelowTheThresholdKeepsItsRouteAndReadsNoBase)
{
    RecordingStore store;
    const auto     options = durable(&store);
    Oracle         oracle;
    {
        Crowdbtree tree(options);
        put(tree, 0, 200, 200, &oracle);
        ASSERT_TRUE(tree.flush_with_persistent().ok());
    }
    std::unique_ptr<Crowdbtree> tree;
    ASSERT_TRUE(Crowdbtree::open(options, &tree).ok());
    const auto before = leaves(*tree);
    ASSERT_GT(before.size(), 8U);
    const auto reads = store.read_count();

    put(*tree, 100, 1, 200, &oracle);
    ASSERT_TRUE(tree->flush().ok());

    const auto after = leaves(*tree);
    ASSERT_EQ(after.size(), before.size());
    size_t changed = 0;
    for (size_t index = 0; index < after.size(); ++index) {
        if (after[index] == before[index]) {
            continue;
        }
        ++changed;
        EXPECT_TRUE(after[index]->leaf->range.contains(Slice(key(100))));
        ASSERT_TRUE(before[index]->primary && before[index]->primary->frame.page_block);
        const auto &base = *before[index]->primary->frame.page_block;
        EXPECT_FALSE(store.read_since(reads, base.address, base.length));
        EXPECT_TRUE(after[index]->metrics.dirty);
        EXPECT_FALSE(after[index]->metrics.page_size_known);
        EXPECT_FALSE(after[index]->metrics.kv_known);
        EXPECT_FALSE(after[index]->metrics.consolidate_candidate);
        EXPECT_EQ(after[index]->metrics.overlay_runs, 1U);
    }
    EXPECT_EQ(changed, 1U);
    expect_contents(*tree, oracle);
}

TEST(OrdinaryFlushLayout, LeafSplitsOnlyPastTheOrdinaryThreshold)
{
    PageMemStore store(1);
    const auto   options = durable(&store);
    auto         tree    = std::make_unique<Crowdbtree>(options);
    Oracle       oracle;
    int          next = 0;
    // About 1.2 KiB a round: past the regular split size after the first
    // round, below the ordinary threshold for the first five.
    for (int round = 0; round < 5; ++round) {
        put(*tree, next, 10, 100, &oracle);
        next += 10;
        ASSERT_TRUE(tree->flush().ok());
        EXPECT_EQ(leaves(*tree).size(), 1U) << "round " << round;
    }
    for (int round = 0; round < 5; ++round) {
        put(*tree, next, 10, 100, &oracle);
        next += 10;
        ASSERT_TRUE(tree->flush().ok());
    }
    const auto split = leaves(*tree);
    EXPECT_GT(split.size(), kOrdinarySplitBytes / kSplitBytes / 2);
    for (const auto &page : split) {
        if (page->metrics.page_size_known) {
            EXPECT_LT(page->metrics.page_size_bytes, kOrdinarySplitBytes);
        }
        else {
            EXPECT_LT(page->metrics.page_size_estimate_bytes, kOrdinarySplitBytes + kSplitBytes);
        }
    }
    expect_contents(*tree, oracle);

    ASSERT_TRUE(tree->flush_with_persistent().ok());
    tree.reset();
    ASSERT_TRUE(Crowdbtree::open(options, &tree).ok());
    expect_contents(*tree, oracle);
}

TEST(OrdinaryFlushLayout, PersistentRoundLaysOutALeafOrdinaryFlushesLeftLarge)
{
    PageMemStore store(1);
    const auto   options = durable(&store);
    auto         tree    = std::make_unique<Crowdbtree>(options);
    Oracle       oracle;
    for (int round = 0; round < 4; ++round) {
        put(*tree, round * 10, 10, 100, &oracle);
        ASSERT_TRUE(tree->flush().ok());
    }
    ASSERT_EQ(leaves(*tree).size(), 1U);

    ASSERT_TRUE(tree->flush_with_persistent().ok());

    const auto pages = leaves(*tree);
    EXPECT_GE(pages.size(), 4U);
    for (const auto &page : pages) {
        EXPECT_TRUE(page->metrics.page_size_known);
        EXPECT_LE(page->metrics.page_size_bytes, 2 * kSplitBytes);
    }
    expect_contents(*tree, oracle);
    tree.reset();
    ASSERT_TRUE(Crowdbtree::open(options, &tree).ok());
    expect_contents(*tree, oracle);
}

TEST(OrdinaryFlushLayout, MemoryOnlyTreeStillSplitsAtTheRegularSize)
{
    Config options;
    options.leaf_split_bytes = kSplitBytes;
    options.frame_bytes      = 4096;
    Crowdbtree tree(options);
    Oracle     oracle;
    for (int round = 0; round < 4; ++round) {
        put(tree, round * 10, 10, 100, &oracle);
        ASSERT_TRUE(tree.flush().ok());
    }
    EXPECT_GE(leaves(tree).size(), 4U);
    expect_contents(tree, oracle);
}
