// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_tree_core_chunk.h"
#include "crowdb-tree/maptable/compressor.h"
#include "crowdb-tree/maptable/frame_page.h"
#include "crowdb-tree/page_store/page_disk_store.h"
#include "crowdb-tree/page_store/page_store.h"
#include "test_tmp.h"

#include <gtest/gtest.h>

#include <map>

namespace crowdb::tree
{
namespace
{
struct StoredPage
{
    std::vector<uint8_t> durable;
    std::vector<uint8_t> page;
    DurablePageId        owner;
};

// Every page a store holds, by page id.
using StoredPages = std::map<uint64_t, StoredPage>;

// Pages start at a unit boundary or directly after the previous page.
void collect_pages(std::span<const uint8_t> bytes, uint32_t unit, StoredPages *pages)
{
    size_t at = 0;
    while (at < bytes.size()) {
        const auto           rest    = bytes.subspan(at);
        const auto           durable = durable_blob_logical_len(rest.data(), rest.size());
        std::vector<uint8_t> page(durable == 0 ? 0 : durable_blob_raw_len(rest.data(), rest.size()));
        DurablePageId        owner;
        if (durable == 0 || !decode_durable_page(rest.data(), durable, page.data(), page.size(), &owner).ok()) {
            at = ((at / unit) + 1) * unit;
            continue;
        }
        const auto id = frame_u64(page.data(), fh::kSelfpage_id);
        EXPECT_TRUE(
            pages
                ->emplace(
                    id,
                    StoredPage{
                        .durable = {rest.begin(), rest.begin() + durable},
                          .page = std::move(page), .owner = owner
        })
                .second)
            << "page " << id << " is stored twice";
        at += durable;
    }
}

StoredPages local_pages(const PageStore &store)
{
    const auto           unit = store.iu_size();
    std::vector<uint8_t> bytes(store.size());
    for (uint64_t at = 0; at + unit <= bytes.size(); at += unit) {
        // A unit nothing was written to reads as not found and stays zero.
        if (!store.read_at(at, bytes.data() + at, unit).ok()) {
            std::fill_n(bytes.begin() + static_cast<std::ptrdiff_t>(at), unit, uint8_t{0});
        }
    }
    StoredPages pages;
    collect_pages(bytes, unit, &pages);
    return pages;
}

StoredPages chunk_pages(const test_chunk::TestCoreChunk &chunk)
{
    StoredPages pages;
    for (const auto &[stage, record] : chunk.backend.catalog->records) {
        (void)stage;
        if (record.purpose != static_cast<uint32_t>(PagePurpose::kBtreePage)) {
            continue;
        }
        const detail::ChunkId id(record.chunk_high, record.chunk_low);
        for (const auto &pack : record.packs) {
            // A member of a pack starts on a bitmap unit of its chunk.
            EXPECT_EQ(pack.offset % chunk.store->iu_size(), 0U);
            std::vector<uint8_t> bytes(pack.length);
            EXPECT_TRUE(chunk.backend.transport->read_mirror(id, 0, pack.offset, bytes.data(), bytes.size()).ok());
            StoredPages members;
            collect_pages(bytes, chunk.store->iu_size(), &members);
            for (auto &[page, stored] : members) {
                EXPECT_EQ(stored.owner, (DurablePageId{.high = id.high, .low = id.low}));
                EXPECT_TRUE(pages.emplace(page, std::move(stored)).second) << "page " << page << " is stored twice";
            }
        }
    }
    return pages;
}

// A value LZ4 shrinks and one it cannot, so both stored forms of a page occur.
std::map<std::string, std::string> records()
{
    std::string noise(6000, '\0');
    uint32_t    state = 0x9E3779B9U;
    for (auto &byte : noise) {
        state = (state * 1664525U) + 1013904223U;
        byte  = static_cast<char>(state >> 24U);
    }
    return {
        {"flat", std::string(20000, 'v')},
        {"noise", std::move(noise)},
        {"small", "value"}
    };
}

Status write_records(Crowdbtree &tree)
{
    uint64_t slot = 0;
    for (const auto &[key, value] : records()) {
        auto status = tree.apply(++slot, Batch{.ops = {{.key = key, .kind = OpKind::kPut, .value = value}}});
        if (!status.ok()) {
            return status;
        }
    }
    return tree.flush_with_persistent();
}

void expect_records(Crowdbtree &tree)
{
    for (const auto &[key, value] : records()) {
        const auto found = tree.get_view(key);
        ASSERT_TRUE(found.found()) << key;
        EXPECT_EQ(found.value().to_string(), value) << key;
    }
}

struct LocalTree
{
    Config                      config;
    std::shared_ptr<PageStore>  store;
    std::unique_ptr<Crowdbtree> tree;

    LocalTree(const Config &like, std::shared_ptr<PageStore> page_store) : store(std::move(page_store))
    {
        EXPECT_TRUE(TreeRuntime::create({.workers = 1, .backend_workers = 1}, &config.runtime).ok());
        config.page_store                           = store.get();
        config.page_store_owner                     = store;
        config.frame_bytes                          = like.frame_bytes;
        config.leaf_split_bytes                     = like.leaf_split_bytes;
        config.max_inline_value                     = like.max_inline_value;
        config.compression                          = like.compression;
        config.runtime_binding.limits.io_operations = like.runtime_binding.limits.io_operations;
    }

    ~LocalTree()
    {
        tree.reset();
        config.page_store_owner.reset();
        store.reset();
        config.runtime.reset();
    }

    Status open()
    {
        tree.reset();
        return Crowdbtree::open(config, &tree);
    }
};

// The same records flushed to a store of each kind leave the same pages: a
// page's durable bytes differ only in the id and the write time of its
// footer, which no CRC covers.
void expect_same_pages(const StoredPages &expected, const StoredPages &stored, bool on_chunk)
{
    ASSERT_EQ(stored.size(), expected.size());
    for (const auto &[id, page] : stored) {
        const auto found = expected.find(id);
        ASSERT_NE(found, expected.end()) << "page " << id;
        ASSERT_EQ(page.durable.size(), found->second.durable.size()) << "page " << id;
        // One frame holds a page of this size: header, stored page, CRC, id, time.
        ASSERT_LE(page.durable.size(), kDurablePageOverhead + kDurablePagePayload);
        const auto covered = static_cast<std::ptrdiff_t>(page.durable.size() - kDurablePageFooter + 4);
        EXPECT_TRUE(std::equal(page.durable.begin(), page.durable.begin() + covered, found->second.durable.begin()))
            << "page " << id;
        EXPECT_EQ(page.page, found->second.page) << "page " << id;
        if (!on_chunk) {
            EXPECT_EQ(page.owner, local_page_id(id));
            EXPECT_EQ(page.owner, found->second.owner);
        }
    }
}

class DurablePageStores : public ::testing::TestWithParam<compress_algo>
{
};

TEST_P(DurablePageStores, MemoryDiskAndChunkHoldTheSamePageBytesApartFromTheFooterId)
{
    if (GetParam() == compress_algo::kLz4 && !lz4_available()) {
        GTEST_SKIP() << "LZ4 is not linked";
    }
    test_chunk::TestCoreChunk chunk;
    chunk.config.compression = GetParam();
    auto status              = chunk.open();
    ASSERT_TRUE(status.ok()) << status.to_string();

    LocalTree memory(chunk.config, std::make_shared<PageMemStore>(chunk.store->iu_size()));
    status = memory.open();
    ASSERT_TRUE(status.ok()) << status.to_string();

    tree_test::TempDir directory("page_stores_");
    ASSERT_FALSE(directory.path.empty());
    std::unique_ptr<PageDiskStore> files;
    status = PageDiskStore::open_blocks(directory.path, 1, 2, 8 * 1024 * 1024, chunk.store->iu_size(), &files);
    ASSERT_TRUE(status.ok()) << status.to_string();
    LocalTree disk(chunk.config, std::shared_ptr<PageStore>(std::move(files)));
    status = disk.open();
    ASSERT_TRUE(status.ok()) << status.to_string();

    for (auto *tree : {chunk.tree.get(), memory.tree.get(), disk.tree.get()}) {
        status = write_records(*tree);
        ASSERT_TRUE(status.ok()) << status.to_string();
    }

    const auto in_memory = local_pages(*memory.store);
    ASSERT_GT(in_memory.size(), 1U);
    if (GetParam() == compress_algo::kLz4) {
        // Some pages shrink and are followed by padding, some are stored as written.
        const auto raw = static_cast<size_t>(std::count_if(in_memory.begin(), in_memory.end(), [](const auto &item) {
            return durable_page_is_raw(item.second.durable);
        }));
        EXPECT_GT(raw, 0U);
        EXPECT_LT(raw, in_memory.size());
    }
    expect_same_pages(in_memory, local_pages(*disk.store), false);
    expect_same_pages(in_memory, chunk_pages(chunk), true);

    // Each store gives the records back to a tree that holds none of them in memory.
    chunk.tree.reset();
    status = chunk.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = memory.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    status = disk.open();
    ASSERT_TRUE(status.ok()) << status.to_string();
    for (auto *tree : {chunk.tree.get(), memory.tree.get(), disk.tree.get()}) {
        expect_records(*tree);
    }
}

INSTANTIATE_TEST_SUITE_P(Codecs, DurablePageStores, ::testing::Values(compress_algo::kNone, compress_algo::kLz4));
} // namespace
} // namespace crowdb::tree
