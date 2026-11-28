// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-common/crc32c.h"
#include "crowdb-protocol/frame.h"
#include "crowdb-tree/maptable/mapping_slot.h"
#include "snapshot/metadata_decode.h"
#include "snapshot/root_catalog.h"

#include <gtest/gtest.h>

#include <algorithm>

namespace crowdb::tree::snapshot
{
namespace
{
void put_u32(std::span<uint8_t> bytes, size_t offset, uint32_t value)
{
    for (size_t i = 0; i < sizeof(value); ++i) {
        bytes[offset + i] = static_cast<uint8_t>(value >> (8 * i));
    }
}

void header_crc(std::span<uint8_t> bytes, size_t offset)
{
    put_u32(bytes, offset, common::crc32c(bytes.data(), offset));
}

std::vector<uint8_t> segment(std::vector<uint64_t> words, uint32_t live)
{
    std::vector<uint8_t> output;
    encode_segment_image(
        {.seg_idx = 3, .generation = 7, .slot_count = static_cast<uint32_t>(words.size()), .live_count = live}, words,
        &output);
    return output;
}

const std::vector<DirEntry> kEntries{
    {.seg_idx = 1, .generation = 2, .image_addr = 8192,  .image_len = 8228, .image_crc = 42 },
    {.seg_idx = 7, .generation = 5, .image_addr = 20480, .image_len = 8228, .image_crc = 123}
};

std::vector<uint8_t> directory(const std::vector<DirEntry> &entries = kEntries)
{
    std::vector<uint8_t> output;
    encode_segment_directory(entries, &output);
    return output;
}

void expect_entries(std::span<const DirEntry> actual, std::span<const DirEntry> expected)
{
    ASSERT_EQ(actual.size(), expected.size());
    for (size_t i = 0; i < actual.size(); ++i) {
        EXPECT_EQ(actual[i].seg_idx, expected[i].seg_idx);
        EXPECT_EQ(actual[i].generation, expected[i].generation);
        EXPECT_EQ(actual[i].image_addr, expected[i].image_addr);
        EXPECT_EQ(actual[i].image_len, expected[i].image_len);
        EXPECT_EQ(actual[i].image_crc, expected[i].image_crc);
    }
}
} // namespace

TEST(SnapshotMetadataDecode, SegmentMatchesLocalFormatAndIgnoresIuPadding)
{
    for (const auto word : {slot_word::pack_unloaded(0, 2), slot_word::pack_unloaded(17, 3)}) {
        const std::vector<uint64_t> expected{0, word, slot_word::pack_unloaded(9, 1), 0};
        auto                        input = segment(expected, 2);
        input.resize(4096, 0xAA);
        std::array<uint64_t, 5>   words{42, 42, 42, 42, 42};
        MappingSegmentImageHeader header;
        ASSERT_TRUE(decode_segment_into(input, &header, words).ok());
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), words.begin()));
        EXPECT_EQ(words.back(), 42U);
        EXPECT_EQ(header.seg_idx, 3U);
        EXPECT_EQ(header.generation, 7U);
        EXPECT_EQ(header.slot_count, expected.size());
        EXPECT_EQ(header.live_count, 2U);
        EXPECT_EQ(header.format_version, 1U);
        EXPECT_EQ(header.body_crc, common::crc32c(input.data() + 32, expected.size() * sizeof(uint64_t)));
    }
    MappingSegmentImageHeader header;
    EXPECT_TRUE(decode_segment_into(segment({}, 0), &header, {}).ok());
}

TEST(SnapshotMetadataDecode, SegmentTruncationAndOutputCapacityAreCheckedWithoutPartialWrites)
{
    const auto                input = segment({0, slot_word::pack_unloaded(1, 1)}, 1);
    std::array<uint64_t, 2>   words{42, 42};
    MappingSegmentImageHeader header{.seg_idx = 99};
    for (size_t length = 0; length < input.size(); ++length) {
        EXPECT_EQ(decode_segment_into(std::span(input).first(length), &header, words).code(), Code::kCorruption);
        EXPECT_EQ(header.seg_idx, 99U);
        EXPECT_EQ(words[0], 42U);
        EXPECT_EQ(words[1], 42U);
    }
    EXPECT_EQ(decode_segment_into(input, &header, std::span(words).first(1)).code(), Code::kInvalidArgument);
    EXPECT_EQ(decode_segment_into(input, nullptr, words).code(), Code::kInvalidArgument);
}

TEST(SnapshotMetadataDecode, SegmentRejectsMagicCrcVersionFlagsCountsAndIllegalWords)
{
    const auto                valid = segment({slot_word::pack_unloaded(1, 1)}, 1);
    std::array<uint64_t, 1>   words{42};
    MappingSegmentImageHeader header{.seg_idx = 99};
    for (const size_t offset : {0U, 28U, 32U, 40U}) {
        auto input = valid;
        input[offset] ^= 1;
        EXPECT_EQ(decode_segment_into(input, &header, words).code(), Code::kCorruption);
    }
    for (const auto [offset, value] : std::array<std::pair<size_t, uint32_t>, 6>{
             {{4, 3}, {4, 0x10002}, {4, 0x10001}, {20, UINT32_MAX}, {24, 0}, {24, 2}}
    }) {
        auto input = valid;
        put_u32(input, offset, value);
        header_crc(input, 28);
        EXPECT_EQ(decode_segment_into(input, &header, words).code(), Code::kCorruption);
    }
    for (const uint64_t word : {uint64_t{4}, uint64_t{6}, uint64_t{8}, slot_word::pack_unloaded(1, 0), uint64_t{2}}) {
        EXPECT_EQ(decode_segment_into(segment({word}, 1), &header, words).code(), Code::kCorruption);
    }
    auto legacy_ref = segment({(uint64_t{1} << 24) | uint64_t{10}}, 1);
    put_u32(legacy_ref, 4, 1);
    header_crc(legacy_ref, 28);
    EXPECT_EQ(decode_segment_into(legacy_ref, &header, words).code(), Code::kCorruption);
    EXPECT_EQ(header.seg_idx, 99U);
    EXPECT_EQ(words[0], 42U);
}

TEST(SnapshotMetadataDecode, DirectoryRoundTripsEveryWindowSizeIncludingEmptyDirectory)
{
    for (const auto &entries : {std::vector<DirEntry>{}, kEntries}) {
        const auto input = directory(entries);
        const auto bytes = static_cast<uint32_t>(input.size());
        uint32_t   count = UINT32_MAX;
        ASSERT_TRUE(directory_entry_count(std::span(input).first(16), bytes, &count).ok());
        ASSERT_EQ(count, entries.size());
        for (size_t window = 1; window <= input.size() + 1; ++window) {
            std::vector<DirEntry> output(entries.size());
            DirectoryDecoder      decoder(output, bytes);
            for (size_t offset = 0; offset < input.size(); offset += window) {
                ASSERT_TRUE(
                    decoder.next(std::span(input).subspan(offset, std::min(window, input.size() - offset))).ok());
            }
            ASSERT_TRUE(decoder.complete());
            EXPECT_TRUE(decoder.finish().ok());
            EXPECT_TRUE(decoder.next({}).ok());
            EXPECT_EQ(decoder.crc(), common::crc32c(input.data(), input.size()));
            expect_entries(output, entries);
        }
    }
}

TEST(SnapshotMetadataDecode, DirectoryRoundTripsEveryTwoWindowSplit)
{
    const auto input = directory();
    for (size_t split = 0; split <= input.size(); ++split) {
        std::array<DirEntry, 2> output{};
        DirectoryDecoder        decoder(output, static_cast<uint32_t>(input.size()));
        ASSERT_TRUE(decoder.next(std::span(input).first(split)).ok());
        ASSERT_TRUE(decoder.next(std::span(input).subspan(split)).ok());
        ASSERT_TRUE(decoder.finish().ok());
        expect_entries(output, kEntries);
    }
}

TEST(SnapshotMetadataDecode, DirectoryHeaderValidatesFlagsCountsAndExactLength)
{
    const auto valid = directory();
    const auto bytes = static_cast<uint32_t>(valid.size());
    uint32_t   count = 99;
    for (size_t length = 0; length < 16; ++length) {
        EXPECT_EQ(directory_entry_count(std::span(valid).first(length), bytes, &count).code(), Code::kCorruption);
    }
    for (const auto [offset, value] : std::array<std::pair<size_t, uint32_t>, 6>{
             {{0, 0}, {4, 2}, {4, 0x10001}, {8, UINT32_MAX}, {8, 1}}
    }) {
        auto input = valid;
        put_u32(input, offset, value);
        header_crc(input, 12);
        EXPECT_EQ(directory_entry_count(input, bytes, &count).code(), Code::kCorruption);
        std::array<DirEntry, 2> output{};
        DirectoryDecoder        decoder(output, bytes);
        EXPECT_EQ(decoder.next(input).code(), Code::kCorruption);
        EXPECT_FALSE(decoder.complete());
    }
    EXPECT_EQ(directory_entry_count(valid, bytes - 1, &count).code(), Code::kCorruption);
    EXPECT_EQ(directory_entry_count(valid, bytes + 1, &count).code(), Code::kCorruption);
    EXPECT_EQ(directory_entry_count(valid, bytes, nullptr).code(), Code::kInvalidArgument);
    EXPECT_EQ(count, 99U);
}

TEST(SnapshotMetadataDecode, DirectoryRejectsTruncatedOversizedInputAndInsufficientOutput)
{
    const auto input = directory();
    for (size_t length = 0; length < input.size(); ++length) {
        std::array<DirEntry, 2> output{};
        DirectoryDecoder        decoder(output, static_cast<uint32_t>(input.size()));
        EXPECT_TRUE(decoder.next(std::span(input).first(length)).ok());
        EXPECT_FALSE(decoder.complete());
        EXPECT_EQ(decoder.finish().code(), Code::kCorruption);
    }
    std::array<DirEntry, 2> output{};
    DirectoryDecoder        short_output{std::span(output).first(1), static_cast<uint32_t>(input.size())};
    EXPECT_EQ(short_output.next(input).code(), Code::kInvalidArgument);
    EXPECT_EQ(short_output.finish().code(), Code::kInvalidArgument);
    DirectoryDecoder decoder(output, static_cast<uint32_t>(input.size()));
    ASSERT_TRUE(decoder.next(input).ok());
    EXPECT_EQ(decoder.next(std::span(input).first(1)).code(), Code::kCorruption);
    EXPECT_EQ(decoder.next({}).code(), Code::kCorruption);
    EXPECT_FALSE(decoder.complete());
    for (const uint32_t bytes : {0U, 19U, 21U, UINT32_MAX}) {
        EXPECT_EQ(DirectoryDecoder(output, bytes).finish().code(), Code::kCorruption);
    }
}

TEST(SnapshotMetadataDecode, DirectoryRejectsHeaderBodyTrailerCrcAndReservedEntryBits)
{
    const auto valid = directory();
    for (const size_t offset : {12U, 16U, 80U}) {
        auto input = valid;
        input[offset] ^= 1;
        std::array<DirEntry, 2> output{};
        DirectoryDecoder        decoder(output, static_cast<uint32_t>(input.size()));
        EXPECT_EQ(decoder.next(input).code(), Code::kCorruption);
        EXPECT_EQ(decoder.finish().code(), Code::kCorruption);
    }
    auto input = valid;
    input[20]  = 1;
    put_u32(input, input.size() - 4, common::crc32c(input.data() + 16, input.size() - 20));
    std::array<DirEntry, 2> output{};
    DirectoryDecoder        decoder(output, static_cast<uint32_t>(input.size()));
    EXPECT_EQ(decoder.next(input).code(), Code::kCorruption);
}

TEST(SnapshotMetadataDecode, CommitRecordDecoderChecksFrameMagicFormatAndCatalogLengthWithoutChangingFailedOutput)
{
    const CommitRecord record{
        .commit_seq = 7, .catalog_addr = 8192, .catalog_len = root_catalog_bytes(3), .catalog_crc = 42};
    std::vector<uint8_t> input(4096);
    ASSERT_TRUE(encode_commit_record_into(record, input).ok());
    CommitRecord output{.commit_seq = 99};
    // The slot starts with one PageIndex write frame around the record fields.
    constexpr size_t content = crowdb::protocol::kFrameHeaderBytes;
    constexpr size_t size    = content + kCommitRecordContentBytes + crowdb::protocol::kFrameFooterBytes;
    EXPECT_EQ(input[0], 0xC3);
    EXPECT_EQ(input[2], 3);
    EXPECT_EQ(commit_record_slot(record.commit_seq), 0U);
    ASSERT_TRUE(decode_commit_record(std::span(input).first(size), 0, &output));
    EXPECT_EQ(output.commit_seq, 7U);
    EXPECT_EQ(output.catalog_addr, 8192U);
    EXPECT_EQ(output.catalog_len, root_catalog_bytes(3));
    EXPECT_EQ(output.catalog_crc, 42U);
    // The frame's owner id names the slot: the same bytes are not slot 1's record.
    EXPECT_FALSE(decode_commit_record(input, 1, &output));
    for (size_t length = 0; length < size; ++length) {
        EXPECT_FALSE(decode_commit_record(std::span(input).first(length), 0, &output));
    }
    EXPECT_FALSE(decode_commit_record(input, 0, nullptr));
    const auto restamp = [&](std::vector<uint8_t> &bytes) {
        put_u32(bytes, size - crowdb::protocol::kFrameFooterBytes,
                common::crc32c(bytes.data(), size - crowdb::protocol::kFrameFooterBytes));
    };
    // Frame header, frame payload and frame CRC damage fail the frame check.
    for (const size_t offset : std::array<size_t, 4>{0, 2, content + 16, size - crowdb::protocol::kFrameFooterBytes}) {
        auto corrupt = input;
        corrupt[offset] ^= 1;
        EXPECT_FALSE(decode_commit_record(corrupt, 0, &output));
        EXPECT_EQ(output.commit_seq, 7U);
    }
    // A valid frame around a wrong magic, another version, a sequence of the
    // other slot or a catalog length that is not whole records is rejected.
    for (const size_t offset : std::array<size_t, 4>{0, 4, 8, 24}) {
        auto corrupt = input;
        corrupt[content + offset] ^= 1;
        restamp(corrupt);
        bool unsupported = false;
        EXPECT_FALSE(decode_commit_record(corrupt, 0, &output, &unsupported));
        EXPECT_EQ(unsupported, offset == 4);
        EXPECT_EQ(output.commit_seq, 7U);
    }
}

TEST(SnapshotMetadataDecode, RootRecordRoundTripsEveryField)
{
    const RootRecord root{
        .snapshot_seq      = 7,
        .root_page_id      = 2,
        .last_applied_slot = 99,
        .next_page_id      = 9,
        .min_page_id       = 1,
        .commit_time_ms    = 1'700'000'000'123,
        .segment_slots     = 1024,
        .segdir_addr       = 8192,
        .segdir_len        = 84,
        .segdir_crc        = 42,
        .leaf_count        = 4,
        .inner_count       = 1,
        .root_summary      = IndexSummary{.live_kv = 4, .live_key_bytes = 6, .live_value_bytes = 42, .exact = true},
        .summaries_addr    = 12288,
        .summaries_len     = 32,
        .summaries_crc     = 77
    };
    std::array<uint8_t, kRootRecordBytes> bytes{};
    encode_root_record(root, bytes);
    RootRecord output;
    ASSERT_TRUE(decode_root_record(bytes, &output));
    EXPECT_EQ(output.snapshot_seq, 7U);
    EXPECT_EQ(output.root_page_id, 2U);
    EXPECT_EQ(output.last_applied_slot, 99U);
    EXPECT_EQ(output.next_page_id, 9U);
    EXPECT_EQ(output.min_page_id, 1U);
    EXPECT_EQ(output.commit_time_ms, 1'700'000'000'123U);
    EXPECT_EQ(output.segment_slots, 1024U);
    EXPECT_EQ(output.segdir_addr, 8192U);
    EXPECT_EQ(output.segdir_len, 84U);
    EXPECT_EQ(output.segdir_crc, 42U);
    EXPECT_EQ(output.leaf_count, 4U);
    EXPECT_EQ(output.inner_count, 1U);
    EXPECT_EQ(output.root_summary, root.root_summary);
    EXPECT_EQ(output.summaries_addr, 12288U);
    EXPECT_EQ(output.summaries_len, 32U);
    EXPECT_EQ(output.summaries_crc, 77U);
    auto absent         = root;
    absent.root_summary = std::nullopt;
    absent.min_page_id  = kInvalidPageId;
    encode_root_record(absent, bytes);
    ASSERT_TRUE(decode_root_record(bytes, &output));
    EXPECT_FALSE(output.root_summary);
    EXPECT_EQ(output.min_page_id, kInvalidPageId);
    // Sequence zero and a set reserved field are not a root record.
    bytes[124] = 1;
    EXPECT_FALSE(decode_root_record(bytes, &output));
    bytes[124] = 0;
    std::fill_n(bytes.begin(), 8, uint8_t{0});
    EXPECT_FALSE(decode_root_record(bytes, &output));
}
} // namespace crowdb::tree::snapshot
