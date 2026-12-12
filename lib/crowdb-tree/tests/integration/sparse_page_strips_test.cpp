// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_physical.h"
#include "crowdb-tree/tuning_c_api.h"
#include "page_store/chunk/rpc_chunk_sparse_strips.h"

namespace crowdb::tree::detail
{
namespace
{
using namespace crowdb::chunkdb::proto;
constexpr ChunkId kPage{uint64_t{2} << 56, 19};

struct StripSample
{
    uint32_t                index;
    uint64_t                born        = 5;
    std::vector<uint8_t>    bits        = {1, 0};
    uint32_t                capacity_kb = 40;
    std::optional<uint32_t> offset_kb   = std::nullopt;
};

// Ten 4 KiB units let three set bits exercise the exact 30% boundary.
void reply(SparsePageStrips &hints, std::initializer_list<StripSample> samples, std::span<const FBChunkRange> touched,
           uint64_t now = 100, uint32_t closed = 10, uint64_t cursor = 1 << 20,
           FBChunkState state = FBChunkState_Active, ChunkId id = kPage)
{
    flatbuffers::FlatBufferBuilder                 fb;
    std::vector<flatbuffers::Offset<FBChunkStrip>> strips;
    for (const auto &sample : samples) {
        const auto          bits = fb.CreateVector(sample.bits);
        FBChunkStripBuilder strip(fb);
        strip.add_chunk_offset(sample.offset_kb.value_or(sample.index * 40));
        strip.add_capacity(sample.capacity_kb);
        strip.add_create_ts_ms(sample.born);
        strip.add_strip_sequence(sample.index);
        strip.add_usage_bitmap(bits);
        strips.push_back(strip.Finish());
    }
    const auto     entries = fb.CreateVector(strips);
    FBChunkBuilder chunk(fb);
    chunk.add_strips(entries);
    chunk.add_closed_strip_sequence(closed);
    chunk.add_acknowledged_cursor(cursor);
    chunk.add_state(state);
    chunk.add_bitmap_unit_bytes(4096);
    fb.Finish(chunk.Finish());
    observe_sparse_page_strips(hints, id, flatbuffers::GetRoot<FBChunk>(fb.GetBufferPointer()), touched, now);
}

const std::array<FBChunkRange, 1> kAll{FBChunkRange(0, 1 << 20)};

TEST(SparsePageStrips, TestsOnlyClosedTouchedStripsAndUsesStripAgeAndActualBitmap)
{
    auto             budget = std::make_shared<test_chunk::TestPhysicalBudget>();
    SparsePageStrips hints({.min_age_ms = 10, .interval_ms = 40}, budget, 100);
    // Zero/absent/malformed/tail bits, unknown age, exact density and young tail.
    reply(hints,
          {
              {.index = 0, .born = 0},
              {.index = 1, .born = 1, .bits = {0, 0}},
              {.index = 2, .born = 2, .bits = {}},
              {.index = 3, .born = 3, .bits = {1, 128}},
              {.index = 4, .born = 4, .bits = {1, 0}},
              {.index = 5, .born = 5, .bits = {7, 0}},
              {.index = 6, .born = 95}
    },
          kAll);
    EXPECT_FALSE(hints.due(139));
    EXPECT_TRUE(hints.due(140));
    auto selected = hints.select(140);
    ASSERT_TRUE(selected);
    ASSERT_EQ(selected->ranges.size(), 1U);
    EXPECT_EQ(selected->ranges[0].range.offset, 4 * 40960U);
    EXPECT_FALSE(hints.due(179));
    hints.completed(selected);
    const std::array<FBChunkRange, 1> second{FBChunkRange(40960, 4096)};
    reply(hints, {{.index = 0}, {.index = 1}}, second, 100, 0);
    reply(hints, {{.index = 0}, {.index = 1}}, second, 100, 1, 81919);
    reply(hints,
          {
              {.index = 0},
              {.index = 1, .born = 95}
    },
          second);
    reply(hints, {{.index = 0}, {.index = 1}}, second, 100, 1, 81920, FBChunkState_Active, {uint64_t{3} << 56, 19});
    EXPECT_FALSE(hints.select(150));
    reply(hints, {{.index = 0}, {.index = 1}}, second, 100, UINT32_MAX, 43008, FBChunkState_Sealed);
    selected = hints.select(151);
    ASSERT_TRUE(selected);
    EXPECT_EQ(selected->ranges.front().range.offset, 40960U);
    reply(hints, {{.index = 0}}, second);
    EXPECT_FALSE(hints.select(152));
}

TEST(SparsePageStrips, MixedWidthsSelectTheActualClosedRangeAtTheBoundary)
{
    constexpr uint32_t   mib    = 1024;
    auto                 budget = std::make_shared<test_chunk::TestPhysicalBudget>();
    SparsePageStrips     hints({.min_age_ms = 10, .interval_ms = 0}, budget, 0);
    std::vector<uint8_t> standard(32, 0xff);
    std::vector<uint8_t> four(128, 0);
    std::vector<uint8_t> twelve(384, 0);
    four.back()    = 0x80;
    twelve.front() = 1;
    const std::array<FBChunkRange, 1> touched{FBChunkRange((5U * mib * mib) - 4096, 8192)};
    reply(hints,
          {
              {.index = 0, .bits = standard, .capacity_kb = mib, .offset_kb = 0},
              {.index = 1, .born = 1, .bits = four, .capacity_kb = 4 * mib, .offset_kb = mib},
              {.index = 2, .born = 99, .bits = twelve, .capacity_kb = 12 * mib, .offset_kb = 5 * mib}
    },
          touched, 100, 2, 17U * mib * mib);
    auto selected = hints.select(100);
    ASSERT_TRUE(selected);
    ASSERT_EQ(selected->ranges.size(), 1U);
    EXPECT_EQ(selected->ranges.front().range.offset, mib * mib);
    EXPECT_EQ(selected->ranges.front().range.length, 4U * mib * mib);
}

TEST(SparsePageStrips, SortsOldestTouchedPrefixAndKeepsLaterRepliesAcrossCheckpoint)
{
    auto             budget = std::make_shared<test_chunk::TestPhysicalBudget>();
    SparsePageStrips hints({.candidate_limit = 3, .reply_limit = 2, .min_age_ms = 0, .interval_ms = 0}, budget, 0);
    reply(hints,
          {
              {.index = 2, .born = 30},
              {.index = 3, .born = 40},
              {.index = 1, .born = 20},
              {.index = 0, .born = 10}
    },
          kAll);
    auto input = hints.select(0);
    ASSERT_TRUE(input);
    ASSERT_EQ(input->ranges.size(), 2U);
    EXPECT_EQ(input->ranges.front().created_ms, 10U);
    EXPECT_EQ(input->ranges.back().created_ms, 20U);
    EXPECT_FALSE(hints.due(UINT64_MAX));
    // New chunk identities arrive before publication and memory pressure loses a hint.
    reply(hints,
          {
              {.index = 0, .born = 5 },
              {.index = 1, .born = 50}
    },
          kAll, 100, 10, 1 << 20, FBChunkState_Sealed, {kPage.high, 20});
    budget->reject = true;
    reply(hints,
          {
              {.index = 0, .born = 1}
    },
          kAll, 100, 10, 1 << 20, FBChunkState_Sealed, {kPage.high, 21});
    budget->reject = false;
    auto all       = hints.select(0);
    ASSERT_TRUE(all);
    ASSERT_EQ(all->ranges.size(), 3U);
    EXPECT_EQ(all->ranges.front().created_ms, 5U);
    EXPECT_EQ(all->ranges.back().created_ms, 20U);
    hints.completed(input);
    auto left = hints.select(0);
    ASSERT_TRUE(left);
    EXPECT_EQ(left->ranges.size(), 1U);
    EXPECT_EQ(left->ranges.front().created_ms, 5U);
    observe_sparse_page_strips(hints, {kPage.high, 20}, nullptr, {}, 100);
    EXPECT_FALSE(hints.select(0));
}

TEST(SparsePageStrips, ProductionDefaultsAndBoundedMemory)
{
    ct_tree_tuning t{};
    ct_tree_tuning_default(&t);
    EXPECT_EQ(t.page_relocation_candidate_limit, 32U);
    EXPECT_EQ(t.page_relocation_reply_limit, 8U);
    EXPECT_EQ(t.page_relocation_min_age_ms, 7200000U);
    EXPECT_EQ(t.page_relocation_density_percent, 30U);
    EXPECT_EQ(t.page_relocation_interval_ms, 21600000U);

    struct Budget : test_chunk::TestPhysicalBudget
    {
        size_t high = 0;

        bool claim(size_t bytes) noexcept override
        {
            if (!TestPhysicalBudget::claim(bytes)) {
                return false;
            }
            high = std::max(high, claimed.load());
            return true;
        }
    };

    auto             budget = std::make_shared<Budget>();
    SparsePageStrips hints({}, budget, 0);
    for (unsigned i = 1; i <= 64; ++i) {
        reply(hints,
              {
                  {.index = 0, .born = 100 - i}
        },
              kAll, 8'000'000, 10, 1 << 20, FBChunkState_Sealed, {kPage.high, i});
    }
    auto input = hints.select(100);
    ASSERT_TRUE(input);
    ASSERT_EQ(input->ranges.size(), 32U);
    EXPECT_EQ(input->ranges.front().created_ms, 36U);
    auto held = budget->claimed.load();
    reply(hints,
          {
              {.index = 0, .born = 1}
    },
          kAll, 8'000'000, 10, 1 << 20, FBChunkState_Sealed, {kPage.high, 99});
    reply(hints,
          {
              {.index = 0, .born = 2}
    },
          kAll, 8'000'000, 10, 1 << 20, FBChunkState_Sealed, {kPage.high, 98});
    EXPECT_LT(budget->high, 8192U);
    RecordProperty("hint_bytes", std::to_string(held));
    RecordProperty("peak_bytes", std::to_string(budget->high));
}
} // namespace
} // namespace crowdb::tree::detail
