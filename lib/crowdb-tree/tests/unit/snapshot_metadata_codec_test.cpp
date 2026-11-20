// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-common/crc32c.h"
#include "crowdb-protocol/frame.h"
#include "crowdb-tree/maptable/mapping_slot.h"
#include "crowdb-tree/page_store/page_store.h"
#include "snapshot/metadata_codec.h"
#include "snapshot/metadata_frame.h"

#include <gtest/gtest.h>

namespace crowdb::tree::snapshot
{
TEST(SnapshotMetadataCodec, SegmentMatchesLocalFormatWithoutTouchingPadding)
{
    for (const auto word : {slot_word::pack_unloaded(9, 2), slot_word::pack_unloaded(17, 3)}) {
        const MappingSegmentImageHeader header{.seg_idx = 4, .generation = 9, .slot_count = 4, .live_count = 1};
        const std::vector<uint64_t>     words{slot_word::kEmpty, word, 0, 0};
        std::vector<uint8_t>            expected;
        uint32_t                        expected_crc = 0;
        encode_segment_image(header, words, &expected, &expected_crc);
        std::vector<uint8_t> output(expected.size() + 11, 0xAA);
        uint32_t             crc = 0;
        ASSERT_TRUE(encode_segment_into(header, words, output, &crc).ok());
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), output.begin()));
        EXPECT_EQ(crc, expected_crc);
        EXPECT_EQ(output.back(), 0xAA);
    }
}

TEST(SnapshotMetadataCodec, RejectsInvalidSegmentAndInsufficientOutput)
{
    MappingSegmentImageHeader header{.slot_count = 1, .live_count = 1};
    std::vector<uint64_t>     words{slot_word::pack_unloaded(1, 1)};
    std::vector<uint8_t>      output(segment_image_encoded_size(1) - 1);
    uint32_t                  crc = 0;
    EXPECT_EQ(encode_segment_into(header, words, output, &crc).code(), Code::kInvalidArgument);
    output.resize(output.size() + 1);
    header.live_count = 2;
    EXPECT_EQ(encode_segment_into(header, words, output, &crc).code(), Code::kInvalidArgument);
    header.live_count = 1;
    EXPECT_EQ(encode_segment_into(header, {}, output, &crc).code(), Code::kInvalidArgument);
    EXPECT_EQ(encode_segment_into(header, words, output, nullptr).code(), Code::kInvalidArgument);
}

TEST(SnapshotMetadataCodec, DirectoryMatchesExistingEncodingAcrossEveryPartialPiece)
{
    const std::vector<DirEntry> entries{
        {.seg_idx = 0, .generation = 2, .image_addr = 8192,  .image_len = 8228, .image_crc = 42 },
        {.seg_idx = 7, .generation = 5, .image_addr = 20480, .image_len = 8228, .image_crc = 123}
    };
    for (const auto count : {size_t{0}, entries.size()}) {
        const std::vector<DirEntry> input(entries.begin(), entries.begin() + static_cast<ptrdiff_t>(count));
        std::vector<uint8_t>        expected;
        encode_segment_directory(input, &expected);
        for (size_t window = 1; window <= 85; ++window) {
            DirectoryEncoder     encoder(input);
            std::vector<uint8_t> output;
            std::vector<uint8_t> piece(window, 0xAA);
            while (!encoder.complete()) {
                std::ranges::fill(piece, uint8_t{0xAA});
                size_t written = 0;
                ASSERT_TRUE(encoder.next(piece, &written).ok());
                ASSERT_GT(written, 0U);
                output.insert(output.end(), piece.begin(), piece.begin() + static_cast<ptrdiff_t>(written));
                if (written < window) {
                    EXPECT_EQ(piece[written], 0xAA);
                }
            }
            EXPECT_EQ(output, expected);
            EXPECT_EQ(encoder.crc(), common::crc32c(expected.data(), expected.size()));
            size_t written = 1;
            ASSERT_TRUE(encoder.next(piece, &written).ok());
            EXPECT_EQ(written, 0U);
        }
    }
}

TEST(SnapshotMetadataCodec, CommitRecordIsOneWriteFrameThatNamesItsSlot)
{
    const CommitRecord record{
        .commit_seq = 3, .catalog_addr = 8192, .catalog_len = root_catalog_bytes(2), .catalog_crc = 42};
    std::vector<uint8_t> output(4096, 0xAA);
    ASSERT_TRUE(encode_commit_record_into(record, output).ok());
    constexpr size_t content = crowdb::protocol::kFrameHeaderBytes;
    constexpr size_t footer  = content + kCommitRecordContentBytes;
    EXPECT_TRUE(std::all_of(output.begin() + footer + crowdb::protocol::kFrameFooterBytes, output.end(),
                            [](uint8_t byte) { return byte == 0; }));
    // Sequence 3 belongs to slot 0; bytes after the frame are ignored.
    output[footer + crowdb::protocol::kFrameFooterBytes] = 0xAA;
    CommitRecord decoded;
    ASSERT_TRUE(decode_commit_record(output, 0, &decoded));
    EXPECT_EQ(decoded.commit_seq, 3U);
    EXPECT_EQ(decoded.catalog_addr, 8192U);
    EXPECT_EQ(decoded.catalog_len, root_catalog_bytes(2));
    EXPECT_EQ(decoded.catalog_crc, 42U);
    // The same slot bytes at the other slot are not that slot's record.
    EXPECT_FALSE(decode_commit_record(output, 1, &decoded));
    output[content + 8] ^= 1;
    EXPECT_FALSE(decode_commit_record(output, 0, &decoded));
    EXPECT_EQ(encode_commit_record_into(record, std::span(output).first(4095)).code(), Code::kInvalidArgument);
}

TEST(SnapshotMetadataCodec, RootCatalogListsRootsBehindTheCommitRecord)
{
    PageMemStore            store(4096);
    std::vector<RootRecord> roots;
    ASSERT_TRUE(read_root_catalog(store, 4096, &roots).ok());
    EXPECT_TRUE(roots.empty());
    const auto commit = [&](uint64_t sequence, uint64_t address, const std::vector<RootRecord> &listed) {
        std::vector<uint8_t> content(root_catalog_bytes(listed.size()));
        encode_root_catalog_header(static_cast<uint32_t>(listed.size()), std::span<uint8_t, kRootCatalogHeaderBytes>(
                                                                             content.data(), kRootCatalogHeaderBytes));
        for (size_t i = 0; i < listed.size(); ++i) {
            encode_root_record(
                listed[i], std::span<uint8_t, kRootRecordBytes>(
                               content.data() + kRootCatalogHeaderBytes + (i * kRootRecordBytes), kRootRecordBytes));
        }
        const CommitRecord   record{.commit_seq   = sequence,
                                    .catalog_addr = address,
                                    .catalog_len  = static_cast<uint32_t>(content.size()),
                                    .catalog_crc  = common::crc32c(content.data(), content.size())};
        std::vector<uint8_t> framed(round_up_to_iu(metadata_framed_bytes(content.size()), 4096));
        (void)write_metadata_frame(content, metadata_frame_id(MetadataKind::kRootCatalog, sequence), framed);
        ASSERT_TRUE(store.write_at(address, framed.data(), framed.size()).ok());
        std::vector<uint8_t> slot(4096);
        ASSERT_TRUE(encode_commit_record_into(record, slot).ok());
        ASSERT_TRUE(store.write_at(commit_record_slot(sequence) * 4096, slot.data(), slot.size()).ok());
    };
    const RootRecord first{.snapshot_seq = 1, .last_applied_slot = 10, .commit_time_ms = 1000, .segdir_len = 20};
    const RootRecord second{.snapshot_seq = 2, .last_applied_slot = 20, .commit_time_ms = 2000, .segdir_len = 20};
    commit(1, 8192, {first});
    commit(2, 12288, {first, second});
    CommitRecord record;
    ASSERT_TRUE(read_root_catalog(store, 4096, &roots, &record).ok());
    ASSERT_EQ(roots.size(), 2U);
    EXPECT_EQ(record.commit_seq, 2U);
    EXPECT_EQ(roots[0].snapshot_seq, 1U);
    EXPECT_EQ(roots[1].last_applied_slot, 20U);
    EXPECT_EQ(roots[1].commit_time_ms, 2000U);
    // A catalog that does not verify falls back to the other commit record.
    uint8_t byte = 0;
    ASSERT_TRUE(store.read_at(12288 + crowdb::protocol::kFrameHeaderBytes + 12, &byte, 1).ok());
    byte ^= 1;
    ASSERT_TRUE(store.write_at(12288 + crowdb::protocol::kFrameHeaderBytes + 12, &byte, 1).ok());
    ASSERT_TRUE(read_root_catalog(store, 4096, &roots, &record).ok());
    ASSERT_EQ(roots.size(), 1U);
    EXPECT_EQ(record.commit_seq, 1U);
    // Commit records without any valid catalog are corruption, not an empty store.
    ASSERT_TRUE(store.read_at(8192 + crowdb::protocol::kFrameHeaderBytes + 12, &byte, 1).ok());
    byte ^= 1;
    ASSERT_TRUE(store.write_at(8192 + crowdb::protocol::kFrameHeaderBytes + 12, &byte, 1).ok());
    EXPECT_EQ(read_root_catalog(store, 4096, &roots).code(), Code::kCorruption);
}
} // namespace crowdb::tree::snapshot
