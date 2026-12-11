// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_page_chunk_store_stage.h"
#include "common/test_page_member.h"
#include "page_store/chunk/chunk_frame.h"

#include <array>

namespace crowdb::tree::detail
{
namespace
{
struct TestPackBudget
{
    static constexpr ResourceBudget::Limits  limits{1U << 20, 1U << 20, 1U << 20, 1U << 20, 1U << 20, 16};
    ResourceBudget                           host{limits, 4};
    std::shared_ptr<ResourceBudget::Account> account = host.make_account(limits);

    [[nodiscard]] std::shared_ptr<AllocationReservation> bytes(size_t count = 1U << 20) const
    {
        auto value = ResourceBudget::try_reserve(account, BudgetClass::kHandoff, count);
        if (!value) {
            throw std::bad_alloc();
        }
        return AllocationReservation::create(std::move(*value));
    }
};

constexpr ChunkId      fixed{uint64_t{2} << 56, 1};
constexpr ChunkStageId operation{.owner_epoch = 1, .operation_high = 10, .operation_low = 20};
} // namespace

TEST(ChunkFixedPack, UnknownAllocateRetainsPreexistingStageIdentity)
{
    auto catalog                = std::make_shared<TestStageCatalog>();
    auto transport              = std::make_shared<TestFixedTransport>(catalog);
    transport->unknown_allocate = true;
    ChunkFixedPackStore store(17, 1, 2, catalog, transport);
    TestPackBudget      budget;
    auto                credit = budget.bytes();
    const auto          input  = test_page::member<64>();
    ChunkFixedPackRef   output;
    EXPECT_FALSE(store.write(operation, fixed, PagePurpose::kBtreePage, input, credit, &output).ok());
    if (!catalog->record.has_value()) {
        FAIL() << "durable stage missing";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Reserved);
    EXPECT_EQ(catalog->record->chunk_low, fixed.low);
    EXPECT_EQ(transport->allocations, 1U);
    EXPECT_EQ(output.length, 0U);
    ChunkLayout physical;
    EXPECT_TRUE(transport->query_chunk(fixed, &physical).ok());
}

TEST(ChunkFixedPack, UnsupportedReadFenceRetainsAllocationWithoutPublishingPageBlock)
{
    auto catalog          = std::make_shared<TestStageCatalog>();
    auto transport        = std::make_shared<TestFixedTransport>(catalog);
    transport->fail_fence = true;
    ChunkFixedPackStore store(17, 1, 2, catalog, transport);
    TestPackBudget      budget;
    auto                credit = budget.bytes();
    const auto          input  = test_page::member<64>();
    ChunkFixedPackRef   output;
    EXPECT_EQ(store.write(operation, fixed, PagePurpose::kBtreePage, input, credit, &output).code(),
              Code::kNotSupported);
    if (!catalog->record.has_value()) {
        FAIL() << "durable stage missing";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Reserved);
    EXPECT_EQ(transport->allocations, 1U);
    EXPECT_EQ(output.length, 0U);
    ChunkLayout physical;
    EXPECT_TRUE(transport->query_chunk(fixed, &physical).ok());
    EXPECT_EQ(physical.acknowledged_bytes, 0U);
}

TEST(ChunkFixedPack, AdmissionFailurePrecedesStageAndAllocation)
{
    auto                catalog   = std::make_shared<TestStageCatalog>();
    auto                transport = std::make_shared<TestFixedTransport>(catalog);
    ChunkFixedPackStore store(17, 1, 2, catalog, transport);
    TestPackBudget      budget;
    auto                credit = budget.bytes(1024);
    const auto          input  = test_page::member<4096>();
    ChunkFixedPackRef   output;
    EXPECT_FALSE(store.write(operation, fixed, PagePurpose::kBtreePage, input, credit, &output).ok());
    EXPECT_FALSE(catalog->record);
    EXPECT_EQ(transport->allocations, 0U);
}

TEST(ChunkFixedPack, ReloadsFixedPackWithoutAManifestAndFallsBackFromCorruptMirror)
{
    auto                catalog   = std::make_shared<TestStageCatalog>();
    auto                transport = std::make_shared<TestFixedTransport>(catalog);
    ChunkFixedPackStore store(17, 1, 2, catalog, transport);
    TestPackBudget      budget;
    auto                credit = budget.bytes();
    const auto          input  = test_page::member_bytes(70'000, 87);
    ChunkFixedPackRef   output;
    ASSERT_TRUE(store.write(operation, fixed, PagePurpose::kBtreePage, input, credit, &output).ok());
    if (!catalog->record.has_value()) {
        FAIL() << "durable stage missing";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Reloadable);
    transport->memory.corrupt_mirror(fixed, 0, 20);
    std::shared_ptr<const ChunkPackWindow> loaded;
    ASSERT_TRUE(store.read(output, credit, &loaded).ok());
    // The page's frames are stored as written; only their owner id names the chunk.
    EXPECT_EQ(std::vector<uint8_t>(loaded->bytes.begin(), loaded->bytes.end()), test_page::on_chunk(input, fixed));
    // The chunk holds the member and the padding up to its unit boundary.
    EXPECT_EQ(catalog->record->capacity, chunk_allocated_length(input.size(), PagePurpose::kBtreePage));
    EXPECT_EQ(catalog->record->capacity, 73'728U);
    loaded.reset();
    ++output.checksum;
    EXPECT_FALSE(store.read(output, credit, &loaded).ok());
    catalog->record.reset();
    credit->seal();
    credit.reset();
    EXPECT_EQ(budget.host.snapshot().allocated[0], 0U);
}

TEST(ChunkFixedPack, WriteFailureKeepsProvisionalReferencesProtected)
{
    auto catalog          = std::make_shared<TestStageCatalog>();
    auto transport        = std::make_shared<TestFixedTransport>(catalog);
    transport->fail_write = true;
    ChunkFixedPackStore store(17, 1, 2, catalog, transport);
    TestPackBudget      budget;
    auto                credit = budget.bytes();
    const auto          input  = test_page::member<64>();
    ChunkFixedPackRef   output;
    EXPECT_FALSE(store.write(operation, fixed, PagePurpose::kBtreePage, input, credit, &output).ok());
    if (!catalog->record.has_value()) {
        FAIL() << "durable stage missing";
        return;
    }
    EXPECT_EQ(catalog->record->state, ChunkStageState::Writing);
    EXPECT_EQ(catalog->record->packs.size(), 1U);
    EXPECT_EQ(output.length, 0U);
}

TEST(ChunkFixedPack, AggregateFailurePublishesNoMemberAndRetainsTheExactStage)
{
    for (const bool unknown : {true, false}) {
        auto catalog                = std::make_shared<TestStageCatalog>();
        auto transport              = std::make_shared<TestFixedTransport>(catalog);
        transport->unknown_allocate = unknown;
        transport->fail_write       = !unknown;
        ChunkFixedPackStore                             store(17, 1, 2, catalog, transport);
        TestPackBudget                                  budget;
        auto                                            credit = budget.bytes();
        const auto                                      small  = test_page::member<64>();
        const auto                                      large  = test_page::member<70'000>();
        std::array<ChunkFixedPackRef, 2>                output;
        const std::array<ChunkFixedPackStore::Write, 2> inputs{
            {{.input = small, .out = output.data()}, {.input = large, .out = &output[1]}}
        };
        EXPECT_EQ(store.write_many(operation, fixed, PagePurpose::kBtreePage, inputs, credit).code(),
                  Code::kUnavailable);
        if (!catalog->record) {
            FAIL() << "aggregate lost its durable stage";
        }
        EXPECT_EQ(catalog->record->id, operation);
        EXPECT_EQ(catalog->record->chunk_low, fixed.low);
        EXPECT_EQ(catalog->record->state, unknown ? ChunkStageState::Reserved : ChunkStageState::Writing);
        EXPECT_EQ(catalog->record->packs.size(), unknown ? 0U : 2U);
        EXPECT_EQ(transport->allocations, 1U);
        EXPECT_EQ(output[0].length, 0U);
        EXPECT_EQ(output[1].length, 0U);
    }
}

// Every member of a pack starts on a bitmap unit and owns whole units: its
// frames, then zero padding. The stage records the offset and the length
// without the padding, and the chunk is as large as the units add up to.
TEST(ChunkFixedPack, MembersStartOnBitmapUnitsAndOwnWholeUnits)
{
    constexpr ChunkId index{uint64_t{3} << 56, 1};
    for (const auto purpose : {PagePurpose::kBtreePage, PagePurpose::kPageIndex}) {
        const auto          chunk     = purpose == PagePurpose::kBtreePage ? fixed : index;
        auto                catalog   = std::make_shared<TestStageCatalog>();
        auto                transport = std::make_shared<TestFixedTransport>(catalog);
        ChunkFixedPackStore store(17, 1, 2, catalog, transport);
        TestPackBudget      budget;
        auto                credit = budget.bytes();
        // Shorter than a unit, an exact number of units, and one that ends inside a unit.
        const std::array<std::vector<uint8_t>, 3> members{
            test_page::member_bytes(64, 1), test_page::member_bytes(8192, 2), test_page::member_bytes(70'000, 3)};
        std::array<ChunkFixedPackRef, 3>          output;
        std::array<ChunkFixedPackStore::Write, 3> inputs;
        for (size_t at = 0; at < members.size(); ++at) {
            inputs[at] = {.input = members[at], .out = &output[at]};
        }
        ASSERT_TRUE(store.write_many(operation, chunk, purpose, inputs, credit).ok());
        if (!catalog->record.has_value()) {
            FAIL() << "durable stage missing";
            return;
        }
        const auto &record = *catalog->record;
        ASSERT_EQ(record.packs.size(), members.size());

        uint64_t next = 0;
        for (size_t at = 0; at < members.size(); ++at) {
            const auto framed = chunk_framed_length(members[at].size(), purpose);
            EXPECT_EQ(output[at].offset, next) << at;
            EXPECT_EQ(output[at].offset % kChunkBitmapUnitBytes, 0U) << at;
            EXPECT_EQ(output[at].length, members[at].size()) << at;
            EXPECT_EQ(record.packs[at].offset, output[at].offset) << at;
            const auto allocated = chunk_allocated_length(members[at].size(), purpose);
            EXPECT_EQ(allocated % kChunkBitmapUnitBytes, 0U) << at;
            EXPECT_GE(allocated, framed) << at;
            EXPECT_LT(allocated - framed, kChunkBitmapUnitBytes) << at;
            // What follows the member's frames up to the next unit is zero.
            std::vector<uint8_t> padding(allocated - framed, 0xFF);
            if (!padding.empty()) {
                ASSERT_TRUE(
                    transport->read_mirror(chunk, 0, output[at].offset + framed, padding.data(), padding.size()).ok());
                EXPECT_TRUE(std::all_of(padding.begin(), padding.end(), [](uint8_t byte) { return byte == 0; })) << at;
                for (uint32_t mirror : {0U, 1U}) {
                    transport->memory.corrupt_mirror(chunk, mirror, output[at].offset + framed);
                }
            }
            next += allocated;
            std::shared_ptr<const ChunkPackWindow> loaded;
            ASSERT_TRUE(store.read(output[at], credit, &loaded).ok()) << at;
            if (purpose == PagePurpose::kPageIndex) {
                EXPECT_TRUE(std::equal(members[at].begin(), members[at].end(), loaded->bytes.begin())) << at;
            }
            else {
                EXPECT_EQ(std::vector<uint8_t>(loaded->bytes.begin(), loaded->bytes.end()),
                          test_page::on_chunk(members[at], chunk))
                    << at;
            }
        }
        EXPECT_EQ(record.capacity, next);
        catalog->record.reset();
    }
}

TEST(ChunkFixedPack, PageMemberIsItsOwnWriteFramesAndIndexMemberIsWrapped)
{
    const auto           page = test_page::member<4096>(7);
    std::vector<uint8_t> stored(chunk_framed_length(page.size(), PagePurpose::kBtreePage));
    ASSERT_EQ(stored.size(), page.size());
    ASSERT_TRUE(encode_fixed_pack(fixed, PagePurpose::kBtreePage, page, stored).ok());
    EXPECT_EQ(stored, [&] {
        const auto expected = test_page::on_chunk(page, fixed);
        return std::vector<uint8_t>(expected.begin(), expected.end());
    }());
    // Everything but the owner id is the page's own frame: the header, the
    // payload and the CRC before it, the writer's time after it.
    EXPECT_TRUE(std::equal(page.begin(), page.end() - 22, stored.begin()));
    EXPECT_TRUE(std::equal(page.end() - 6, page.end(), stored.end() - 6));
    ChunkFixedPackRef    ref{.stage    = operation,
                             .chunk    = fixed,
                             .offset   = 0,
                             .length   = static_cast<uint32_t>(page.size()),
                             .checksum = fixed_pack_checksum(PagePurpose::kBtreePage, page, stored),
                             .purpose  = PagePurpose::kBtreePage};
    std::vector<uint8_t> loaded(page.size());
    ASSERT_TRUE(decode_fixed_pack(ref, stored, loaded).ok());
    EXPECT_EQ(loaded, stored);
    stored[100] ^= 1;
    EXPECT_EQ(decode_fixed_pack(ref, stored, loaded).code(), Code::kCorruption);

    // Bytes that are not a page's write frames cannot be a page member.
    const std::array<uint8_t, 4096> raw{};
    EXPECT_EQ(encode_fixed_pack(fixed, PagePurpose::kBtreePage, raw, stored).code(), Code::kInvalidArgument);

    constexpr ChunkId    index{uint64_t{3} << 56, 1};
    std::vector<uint8_t> wrapped(chunk_framed_length(raw.size(), PagePurpose::kPageIndex));
    EXPECT_EQ(wrapped.size(), raw.size() + 37);
    ASSERT_TRUE(encode_fixed_pack(index, PagePurpose::kPageIndex, raw, wrapped).ok());
    ref = {.stage    = operation,
           .chunk    = index,
           .offset   = 0,
           .length   = static_cast<uint32_t>(raw.size()),
           .checksum = fixed_pack_checksum(PagePurpose::kPageIndex, raw, wrapped),
           .purpose  = PagePurpose::kPageIndex};
    ASSERT_TRUE(decode_fixed_pack(ref, wrapped, loaded).ok());
    EXPECT_TRUE(std::equal(raw.begin(), raw.end(), loaded.begin()));
}
} // namespace crowdb::tree::detail
