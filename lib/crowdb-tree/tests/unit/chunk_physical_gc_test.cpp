// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_physical.h"
#include "common/test_page_chunk_store_stage.h"
#include "common/test_page_member.h"
#include "page_store/chunk/chunk_stage_gc.h"

namespace crowdb::tree
{
namespace
{
using namespace test_chunk;
using namespace detail;

ChunkStageRecord retired()
{
    return {.tree_id             = 17,
            .id                  = TestPhysicalHost::stage,
            .revision            = 2,
            .chunk_high          = TestPhysicalHost::chunk.high,
            .chunk_low           = TestPhysicalHost::chunk.low,
            .capacity            = 4096,
            .manifest_generation = 0,
            .purpose             = 2,
            .state               = ChunkStageState::Retired,
            .packs               = {}};
}

TEST(ChunkPhysicalGc, ALostRangeDeletionReplyKeepsThePhysicalChargeUntilTheRetrySeesTheChunkGone)
{
    TestPhysicalHost host;
    auto             catalog = std::make_shared<TestStageCatalog>();
    catalog->record          = retired();
    TestFixedTransport transport(catalog);
    transport.unknown_delete      = true;
    transport.absent_after_delete = true;
    auto result =
        reclaim_retired_stage(*catalog, transport, 17, 1, TestPhysicalHost::stage, host.budget, host.registry);
    EXPECT_FALSE(result.status.ok());
    EXPECT_FALSE(result.deletion_acknowledged);
    EXPECT_TRUE(transport.physically_deleted);
    if (!catalog->record) {
        FAIL() << "expected protected stage";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Deleting);
    EXPECT_EQ(host.registry->page_block_metrics()->snapshot().allocated_page_block_bytes, 8192U);
    transport.unknown_delete = false;
    result = reclaim_retired_stage(*catalog, transport, 17, 1, TestPhysicalHost::stage, host.budget, host.registry);
    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_TRUE(result.deletion_acknowledged);
    EXPECT_EQ(transport.range_deletions, 2U);
    EXPECT_EQ(transport.deletions, 0U);
    EXPECT_EQ(host.registry->page_block_metrics()->snapshot().allocated_page_block_bytes, 0U);
}

TEST(ChunkPhysicalGc, AChunkThatKeepsOtherStagesKeepsItsPhysicalCharge)
{
    TestPhysicalHost host;
    auto             catalog = std::make_shared<TestStageCatalog>();
    catalog->record          = retired();
    TestFixedTransport transport(catalog);
    transport.ranges_leave_chunk = true;
    const auto result =
        reclaim_retired_stage(*catalog, transport, 17, 1, TestPhysicalHost::stage, host.budget, host.registry);
    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_FALSE(result.deletion_acknowledged);
    // The ledger entry is the chunk's, and the chunk is still there.
    EXPECT_EQ(host.registry->page_block_metrics()->snapshot().allocated_page_block_bytes, 8192U);
}

TEST(ChunkPhysicalGc, ReusedChunkEpochCannotAuthorizeDeleteOrRemoveItsPhysicalCharge)
{
    TestPhysicalHost host;
    auto             catalog = std::make_shared<TestStageCatalog>();
    catalog->record          = retired();
    TestFixedTransport transport(catalog);
    transport.physical_epoch = 2;
    auto stage               = TestPhysicalHost::stage;
    ++stage.owner_epoch;
    auto receipt = TestPhysicalHost::receipt;
    ++receipt.owner_epoch;
    std::shared_ptr<ChunkPhysicalPack> pack;
    ASSERT_TRUE(host.registry->prepare(stage, TestPhysicalHost::chunk, host.budget, &pack).ok());
    ASSERT_TRUE(host.registry->observe(pack, receipt, host.budget).ok());
    const auto result =
        reclaim_retired_stage(*catalog, transport, 17, 2, TestPhysicalHost::stage, host.budget, host.registry);
    EXPECT_EQ(result.status.code(), Code::kUnavailable);
    EXPECT_EQ(transport.deletions, 0U);
    EXPECT_EQ(host.registry->page_block_metrics()->snapshot().allocated_page_block_bytes, 8192U);
}

TEST(ChunkPhysicalGc, UnknownAllocateReplyAlreadyAccountsTheExactMirrorsWhileStageRemainsReserved)
{
    TestPhysicalHost host;
    auto             catalog    = std::make_shared<TestStageCatalog>();
    auto             transport  = std::make_shared<TestFixedTransport>(catalog);
    transport->unknown_allocate = true;
    ChunkFixedPackStore                store(17, 1, 2, catalog, transport, host.registry);
    const auto                         input = test_page::member<64>();
    ChunkFixedPackRef                  output;
    std::shared_ptr<ChunkPhysicalPack> physical;
    const auto status = store.write(TestPhysicalHost::stage, TestPhysicalHost::chunk, PagePurpose::kBtreePage, input,
                                    host.budget, &output, &physical);
    EXPECT_EQ(status.code(), Code::kUnavailable);
    if (!catalog->record) {
        FAIL() << "expected protected stage";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Reserved);
    EXPECT_EQ(transport->allocations, 1U);
    EXPECT_NE(catalog->record->capacity, 8192U);
    EXPECT_EQ(host.registry->page_block_metrics()->snapshot().allocated_page_block_bytes, 8192U);
    EXPECT_EQ(output.length, 0U);
}

TEST(ChunkPhysicalGc, MissingCommandCreditRejectsBeforeExternalAllocation)
{
    TestPhysicalHost    host;
    auto                catalog   = std::make_shared<TestStageCatalog>();
    auto                transport = std::make_shared<TestFixedTransport>(catalog);
    ChunkFixedPackStore store(17, 1, 2, catalog, transport, host.registry);
    host.budget->reject                      = true;
    const auto                         input = test_page::member<64>();
    ChunkFixedPackRef                  output;
    std::shared_ptr<ChunkPhysicalPack> physical;
    EXPECT_EQ(store
                  .write(TestPhysicalHost::stage, TestPhysicalHost::chunk, PagePurpose::kBtreePage, input, host.budget,
                         &output, &physical)
                  .code(),
              Code::kResourceExhausted);
    EXPECT_EQ(transport->allocations, 0U);
    EXPECT_FALSE(catalog->record);
    host.budget->reject = false;
}
} // namespace

TEST(ChunkPhysicalGc, AdvertisedWriteBoundPaysCanonicalOwnersAtTheHardLimit)
{
    TestPhysicalHost    host;
    auto                catalog   = std::make_shared<TestStageCatalog>();
    auto                transport = std::make_shared<TestFixedTransport>(catalog);
    ChunkFixedPackStore store(17, 1, 2, catalog, transport, host.registry);
    const auto          input = test_page::member<4096>();
    const auto          bound = ChunkFixedPackStore::write_allocation_bound(input.size());
    if (!bound) {
        FAIL() << "expected bounded admission";
        return;
    }
    auto credit   = std::make_shared<TestPhysicalBudget>();
    credit->queue = host.queue;
    credit->limit = *bound;
    ChunkFixedPackRef                  output;
    std::shared_ptr<ChunkPhysicalPack> physical;
    const auto status = store.write(TestPhysicalHost::stage, TestPhysicalHost::chunk, PagePurpose::kBtreePage, input,
                                    credit, &output, &physical);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_LE(credit->claimed.load(), *bound);
    EXPECT_EQ(host.registry->page_block_stats().allocated_bytes, 8192U);
    ASSERT_TRUE(host.registry->deleted(TestPhysicalHost::stage, TestPhysicalHost::chunk, {}, credit).ok());
    physical.reset();
    catalog->record.reset();
    host.lane->drain();
    EXPECT_EQ(credit->claimed.load(), 0U);
}

TEST(ChunkPhysicalGc, RejectedStageReturnsAllPreallocatedRegistryMetadataWithoutAllocatingRollback)
{
    TestPhysicalHost host;
    auto             catalog      = std::make_shared<TestStageCatalog>();
    catalog->record               = retired();
    auto                transport = std::make_shared<TestFixedTransport>(catalog);
    ChunkFixedPackStore store(17, 1, 2, catalog, transport, host.registry);
    auto                credit               = std::make_shared<TestPhysicalBudget>();
    credit->queue                            = host.queue;
    const auto                         input = test_page::member<64>();
    ChunkFixedPackRef                  output;
    std::shared_ptr<ChunkPhysicalPack> physical;
    const auto status = store.write(TestPhysicalHost::stage, TestPhysicalHost::chunk, PagePurpose::kBtreePage, input,
                                    credit, &output, &physical);
    EXPECT_EQ(status.code(), Code::kUnavailable);
    EXPECT_EQ(transport->allocations, 0U);
    credit->reject = true;
    physical.reset();
    host.lane->drain();
    EXPECT_EQ(credit->claimed.load(), 0U);
    credit->reject = false;
}

TEST(ChunkPhysicalGc, AReclaimedStageIsErasedWithoutTouchingTheLedgerOfItsChunk)
{
    TestPhysicalHost host;
    auto             pack = host.prepare();
    ASSERT_TRUE(host.registry->observe(pack, TestPhysicalHost::receipt, host.budget).ok());
    auto catalog              = std::make_shared<TestStageCatalog>();
    catalog->record           = retired();
    catalog->record->state    = ChunkStageState::Reclaimed;
    catalog->record->revision = 4;
    TestFixedTransport transport(catalog);
    transport.physically_deleted  = true;
    transport.absent_after_delete = true;
    const auto result =
        reclaim_retired_stage(*catalog, transport, 17, 1, TestPhysicalHost::stage, host.budget, host.registry);
    ASSERT_TRUE(result.status.ok()) << result.status.to_string();
    EXPECT_TRUE(result.stage_removed);
    EXPECT_EQ(transport.deletions, 0U);
    EXPECT_EQ(transport.range_deletions, 0U);
    // Reclaimed says the stage's range is marked deleted. Whether the chunk
    // went with it was recorded when the range was marked.
    EXPECT_EQ(host.registry->page_block_metrics()->snapshot().allocated_page_block_bytes, 8192U);
}
} // namespace crowdb::tree
