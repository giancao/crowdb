// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-tree/crowdb-tree.h"
#include "crowdb-tree/page_store/page_disk_store.h"
#include "crowdb-tree/page_store/page_store.h"
#include "snapshot/metadata_frame.h"
#include "snapshot/root_catalog.h"
#include "test_tmp.h"

#include <gtest/gtest.h>

namespace crowdb::tree
{
namespace
{
class TestUnavailableAnchorStore : public PageMemStore
{
  public:
    uint64_t unavailable_slots = 0;
    bool     io_error          = false;

    Status read_at(uint64_t off, uint8_t *buf, size_t len) const override
    {
        if (off < 8192 && (unavailable_slots & (uint64_t{1} << (off / 4096))) != 0) {
            if (io_error) {
                return Status::io_error("anchor medium read failed");
            }
            return Status::unavailable("anchor mirror is temporarily unavailable");
        }
        return PageMemStore::read_at(off, buf, len);
    }
};

TEST(Persist, UnavailableAnchorCannotBecomeAnEmptyOrOlderTree)
{
    TestUnavailableAnchorStore store;
    Config                     opt;
    opt.page_store = &store;
    {
        Crowdbtree tree(opt);
        ASSERT_TRUE(tree.apply(1, Batch{{{.key = "retained", .kind = OpKind::kPut, .value = "first"}}}).ok());
        ASSERT_TRUE(tree.flush().ok());
        ASSERT_TRUE(tree.flush_with_persistent(nullptr).ok());
        ASSERT_TRUE(tree.apply(2, Batch{{{.key = "retained", .kind = OpKind::kPut, .value = "latest"}}}).ok());
        ASSERT_TRUE(tree.flush().ok());
        ASSERT_TRUE(tree.flush_with_persistent(nullptr).ok());
    }
    for (bool io_error : {false, true}) {
        for (uint64_t mask : {uint64_t{1}, uint64_t{2}, uint64_t{3}}) {
            SCOPED_TRACE(mask);
            store.unavailable_slots = mask;
            store.io_error          = io_error;
            std::unique_ptr<Crowdbtree> recovered;
            const auto                  status = Crowdbtree::open(opt, &recovered);
            EXPECT_EQ(status.code(), io_error ? Code::kIoError : Code::kUnavailable) << status.to_string();
            EXPECT_EQ(recovered, nullptr);
        }
    }
    store.unavailable_slots = 0;
    std::unique_ptr<Crowdbtree> recovered;
    ASSERT_TRUE(Crowdbtree::open(opt, &recovered).ok());
    std::string value;
    uint64_t    slot = 0;
    ASSERT_TRUE(recovered->get(Slice("retained"), &slot, &value));
    EXPECT_EQ(slot, 2U);
    EXPECT_EQ(value, "latest");
}

TEST(Persist, ReopensBothCheckpointGenerationsWithNonzeroMetadataTails)
{
    constexpr size_t               iu = 4096;
    crowdb::tree_test::TempDir     dir("checkpoint_tails_");
    std::unique_ptr<PageDiskStore> store;
    const auto open_store = [&] { return PageDiskStore::open_blocks(dir.path, 0, 0, 8 * 1024 * 1024, iu, &store); };
    ASSERT_TRUE(open_store().ok());
    Config opt;
    opt.page_store = store.get();
    {
        Crowdbtree tree(opt);
        for (uint64_t seq : {1U, 2U}) {
            ASSERT_TRUE(
                tree.apply(seq, Batch{{{.key = "key", .kind = OpKind::kPut, .value = std::to_string(seq)}}}).ok());
            ASSERT_TRUE(tree.flush().ok());
            ASSERT_TRUE(tree.flush_with_persistent(nullptr).ok());
        }
    }
    std::array<uint8_t, iu> block{};
    const auto              poison_tail = [&](uint64_t address, size_t framed) {
        ASSERT_LT(framed, block.size());
        ASSERT_TRUE(store->read_at(address, block.data(), block.size()).ok());
        std::ranges::fill(std::span(block).subspan(framed), uint8_t{0xa5});
        ASSERT_TRUE(store->write_at(address, block.data(), block.size()).ok());
    };
    uint64_t newest_seq     = 0;
    uint64_t newest_address = 0;
    for (size_t slot = 0; slot < 2; ++slot) {
        const auto address = slot * iu;
        ASSERT_TRUE(store->read_at(address, block.data(), block.size()).ok());
        snapshot::CommitRecord record;
        ASSERT_TRUE(snapshot::decode_commit_record(block, slot, &record));
        if (record.commit_seq > newest_seq) {
            newest_seq     = record.commit_seq;
            newest_address = address;
        }
        poison_tail(address, snapshot::metadata_framed_bytes(snapshot::kCommitRecordContentBytes));
        poison_tail(record.catalog_addr, snapshot::metadata_framed_bytes(record.catalog_len));
    }
    for (uint64_t expected : {2U, 1U}) {
        ASSERT_TRUE(store->sync().ok());
        store.reset();
        ASSERT_TRUE(open_store().ok());
        opt.page_store = store.get();
        {
            std::unique_ptr<Crowdbtree> tree;
            ASSERT_TRUE(Crowdbtree::open(opt, &tree).ok());
            uint64_t    slot = 0;
            std::string value;
            ASSERT_TRUE(tree->get(Slice("key"), &slot, &value));
            EXPECT_EQ(slot, expected);
            EXPECT_EQ(value, std::to_string(expected));
        }
        if (expected == 2) {
            // Force fallback to the other slot, whose padding was poisoned independently.
            ASSERT_TRUE(store->read_at(newest_address, block.data(), block.size()).ok());
            block[0] ^= 1;
            ASSERT_TRUE(store->write_at(newest_address, block.data(), block.size()).ok());
        }
    }
}
} // namespace
} // namespace crowdb::tree
