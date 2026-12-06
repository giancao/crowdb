// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_root.h"

#include <gtest/gtest.h>

namespace crowdb::tree
{
namespace
{
std::shared_ptr<const PageEntry> entry(uint64_t revision)
{
    auto result      = std::make_shared<PageEntry>();
    result->revision = revision;
    return result;
}

// One page id from the range each directory height first reaches, and the
// highest page id there is.
constexpr std::array<uint64_t, 9> kPageIds{
    0,
    (uint64_t{1} << 30) - 1,
    uint64_t{1} << 30,
    (uint64_t{1} << 36) + 5,
    (uint64_t{1} << 42) + 70,
    (uint64_t{1} << 48) + 4097,
    uint64_t{1} << 60,
    uint64_t{1} << 63,
    MappingTable::kPageLimit - 1,
};

MappingTable put(const MappingTable &mapping, uint64_t page_id, std::shared_ptr<const PageEntry> page,
                 MappingTable::CopyStats *copied = nullptr)
{
    MappingTable::CopyStats stats;
    const PageReplacement   change{.page_id = page_id, .expected = {}, .replacement = std::move(page)};
    auto                    next = mapping.replace({&change, 1}, stats);
    if (copied != nullptr) {
        *copied = stats;
    }
    return next;
}

std::vector<uint64_t> visited(const MappingTable &mapping)
{
    std::vector<uint64_t> ids;
    mapping.visit(
        &ids, +[](void *raw, uint64_t page_id, const std::shared_ptr<const PageEntry> &) {
            static_cast<std::vector<uint64_t> *>(raw)->push_back(page_id);
        });
    return ids;
}

// The page ids a walk of sixteen slots a step reports, and where it ended.
// It gives up, with what it has, when the walk does not end.
std::vector<uint64_t> walked(const MappingTable &mapping, uint64_t *end)
{
    std::vector<uint64_t> ids;
    uint64_t              next = 0;
    for (size_t calls = 0; calls < 100000; ++calls) {
        const bool done = mapping.visit_from(
            next, 16, &ids, +[](void *raw, uint64_t page_id, const std::shared_ptr<const PageEntry> &) {
                static_cast<std::vector<uint64_t> *>(raw)->push_back(page_id);
            });
        if (done) {
            break;
        }
    }
    *end = next;
    return ids;
}
} // namespace

TEST(MappingTablePageId, EveryPageIdButTheInvalidOneIsStoredAndFound)
{
    MappingTable                                  mapping;
    std::vector<std::shared_ptr<const PageEntry>> pages;
    for (size_t i = 0; i < kPageIds.size(); ++i) {
        pages.push_back(entry(i + 1));
        mapping = put(mapping, kPageIds[i], pages.back());
        // Growing the directory keeps every page id stored before.
        for (size_t j = 0; j <= i; ++j) {
            EXPECT_EQ(mapping.get(kPageIds[j]), pages[j]) << "after " << kPageIds[i] << " looking for " << kPageIds[j];
        }
    }
    EXPECT_FALSE(mapping.get(1));
    EXPECT_FALSE(mapping.get((uint64_t{1} << 30) + 1));
    EXPECT_FALSE(mapping.get(MappingTable::kPageLimit - 2));
    EXPECT_FALSE(mapping.get(kInvalidPageId));
    EXPECT_EQ(visited(mapping), std::vector<uint64_t>(kPageIds.begin(), kPageIds.end()));
    EXPECT_THROW((void)put(mapping, kInvalidPageId, entry(99)), std::invalid_argument);
}

TEST(MappingTablePageId, ALowDirectoryDoesNotReachAHighPageId)
{
    const auto mapping = put(MappingTable{}, 7, entry(1));
    // Each of these would land in the slot of page id 7 if only the low
    // thirty bits chose the path.
    EXPECT_FALSE(mapping.get((uint64_t{1} << 30) + 7));
    EXPECT_FALSE(mapping.get((uint64_t{1} << 36) + 7));
    EXPECT_FALSE(mapping.get((uint64_t{1} << 63) + 7));
    EXPECT_TRUE(mapping.get(7));
}

TEST(MappingTablePageId, ASmallTreeKeepsFourDirectoryLevelsAndATallOneStaysWithinTheBound)
{
    MappingTable::CopyStats copied;
    auto                    mapping = put(MappingTable{}, 7, entry(1), &copied);
    EXPECT_EQ(copied.directories, 4U);
    EXPECT_EQ(copied.segments, 1U);
    // One level on top of the four, then the path to the new page id.
    mapping = put(mapping, uint64_t{1} << 30, entry(2), &copied);
    EXPECT_EQ(copied.directories, 1U + 5U);
    mapping = put(mapping, MappingTable::kPageLimit - 1, entry(3), &copied);
    EXPECT_LE(copied.directories, 2 * MappingTable::kMaxDirectoryLevels);
    // A page id in a directory as tall as it gets copies one path.
    mapping = put(mapping, MappingTable::kPageLimit - 2, entry(4), &copied);
    EXPECT_EQ(copied.directories, MappingTable::kMaxDirectoryLevels);
    EXPECT_EQ(copied.segments, 1U);
    EXPECT_LE(copied.bytes, MappingTable::path_copy_bound());
}

TEST(MappingTablePageId, RemovingPageIdsLeavesTheOthersAndEmptiesTheMapping)
{
    MappingTable mapping;
    for (const auto page_id : kPageIds) {
        mapping = put(mapping, page_id, entry(page_id & 0xff));
    }
    mapping = put(mapping, MappingTable::kPageLimit - 1, nullptr);
    EXPECT_FALSE(mapping.get(MappingTable::kPageLimit - 1));
    EXPECT_TRUE(mapping.get(uint64_t{1} << 63));
    EXPECT_TRUE(mapping.get(0));
    for (const auto page_id : kPageIds) {
        mapping = put(mapping, page_id, nullptr);
    }
    EXPECT_TRUE(mapping.empty());
    EXPECT_TRUE(visited(mapping).empty());
}

TEST(MappingTablePageId, ABoundedWalkResumesAndEndsAtTheEndOfThePageIdSpace)
{
    MappingTable mapping;
    for (const auto page_id : kPageIds) {
        mapping = put(mapping, page_id, entry(1));
    }
    uint64_t end = 0;
    EXPECT_EQ(walked(mapping, &end), std::vector<uint64_t>(kPageIds.begin(), kPageIds.end()));
    EXPECT_EQ(end, MappingTable::kPageLimit);
    // A walk over a low directory ends without stepping through the page
    // ids it does not reach.
    EXPECT_EQ(walked(put(MappingTable{}, 7, entry(1)), &end), std::vector<uint64_t>{7});
    EXPECT_EQ(end, MappingTable::kPageLimit);
    // The highest page id is not the last one of the space: the walk passes
    // the empty slots after it and ends there, it does not start over.
    const auto high = put(put(MappingTable{}, 7, entry(1)), uint64_t{1} << 63, entry(2));
    EXPECT_EQ(walked(high, &end), (std::vector<uint64_t>{7, uint64_t{1} << 63}));
    EXPECT_EQ(end, MappingTable::kPageLimit);
}
} // namespace crowdb::tree
