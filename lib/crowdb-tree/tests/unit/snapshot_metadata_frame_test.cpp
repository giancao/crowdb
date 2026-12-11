// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_metadata_frame.h"
#include "crowdb-common/crc32c.h"

#include <gtest/gtest.h>

#include <numeric>

namespace crowdb::tree::snapshot
{
namespace
{
using crowdb::protocol::kFrameFooterBytes;
using crowdb::protocol::kFrameHeaderBytes;
using crowdb::protocol::kMaxFrameBytes;
using crowdb::protocol::kMaxFramePayloadBytes;

std::vector<uint8_t> pattern(size_t bytes)
{
    std::vector<uint8_t> content(bytes);
    for (size_t index = 0; index < bytes; ++index) {
        content[index] = static_cast<uint8_t>((index * 31) + (index >> 8));
    }
    return content;
}

Status read_in_windows(std::span<const uint8_t> stored, size_t window, MetadataFrameReader *reader,
                       std::vector<uint8_t> *content)
{
    for (size_t offset = 0; offset < stored.size(); offset += window) {
        auto status = reader->next(stored.subspan(offset, std::min(window, stored.size() - offset)),
                                   [&](std::span<const uint8_t> bytes) {
                                       content->insert(content->end(), bytes.begin(), bytes.end());
                                       return Status::Ok();
                                   });
        if (!status.ok()) {
            return status;
        }
    }
    return Status::Ok();
}
} // namespace

TEST(SnapshotMetadataFrame, OwnerIdIsALocalIdThatNamesKindAndIdentity)
{
    const auto id = metadata_frame_id(MetadataKind::kSegment, 7);
    EXPECT_EQ(id.high >> 56U, 0xFFU);
    EXPECT_EQ((id.high >> 48U) & 0xFFU, 3U); // PageIndex
    EXPECT_EQ((id.high >> 40U) & 0xFFU, 2U);
    EXPECT_EQ(id.low, 7U);
    EXPECT_NE(id, metadata_frame_id(MetadataKind::kSegment, 8));
    EXPECT_NE(id, metadata_frame_id(MetadataKind::kDirectory, 7));
    EXPECT_EQ(metadata_framed_bytes(0), 0U);
    EXPECT_EQ(metadata_framed_bytes(1), 38U);
    EXPECT_EQ(metadata_framed_bytes(kMaxFramePayloadBytes), kMaxFrameBytes);
    EXPECT_EQ(metadata_framed_bytes(kMaxFramePayloadBytes + 1), kMaxFrameBytes + 38U);
}

TEST(SnapshotMetadataFrame, SingleFrameIsAPageIndexWriteFrameAroundUnchangedContent)
{
    const auto           content = pattern(300);
    const auto           id      = metadata_frame_id(MetadataKind::kSegment, 5);
    std::vector<uint8_t> stored(metadata_framed_bytes(content.size()) + 64, 0);
    ASSERT_EQ(write_metadata_frame(content, id, stored), content.size() + 37);
    crowdb::protocol::ParsedFrame frame;
    ASSERT_EQ(crowdb::protocol::parse_frame(std::span(stored).first(content.size() + 37), id, &frame),
              crowdb::protocol::FrameError::Ok);
    EXPECT_EQ(frame.header.type, crowdb::protocol::FrameType::PageIndex);
    EXPECT_EQ(frame.header.codec, crowdb::protocol::FrameCodec::None);
    EXPECT_EQ(frame.header.clear_bytes, 0U);
    EXPECT_TRUE(std::ranges::equal(frame.payload, content));
    // Padding after the frame is ignored.
    EXPECT_TRUE(std::ranges::equal(read_metadata_frame(stored, id), content));
    EXPECT_TRUE(read_metadata_frame(stored, metadata_frame_id(MetadataKind::kSegment, 6)).empty());
    EXPECT_TRUE(read_metadata_frame(std::span(stored).first(content.size() + 36), id).empty());
    stored[kFrameHeaderBytes + 9] ^= 1;
    EXPECT_TRUE(read_metadata_frame(stored, id).empty());
    // The streaming writer produces the same frame apart from its write time.
    const auto streamed = test_metadata::framed(content, MetadataKind::kSegment, 5);
    stored[kFrameHeaderBytes + 9] ^= 1;
    EXPECT_TRUE(std::equal(streamed.begin(), streamed.begin() + 11, stored.begin()));
    EXPECT_TRUE(std::equal(streamed.begin() + kFrameHeaderBytes, streamed.end() - kFrameFooterBytes,
                           stored.begin() + kFrameHeaderBytes));
}

TEST(SnapshotMetadataFrame, ContentBeyondOneFrameIsCutByRawBytesAcrossEveryWindowSize)
{
    for (const size_t bytes : {size_t{1}, size_t{84}, kMaxFramePayloadBytes, kMaxFramePayloadBytes + 1,
                               (2 * kMaxFramePayloadBytes) + 4321}) {
        const auto content = pattern(bytes);
        const auto id      = metadata_frame_id(MetadataKind::kDirectory, 0);
        for (const size_t window : {size_t{1}, size_t{7}, size_t{37}, size_t{4096}, kMaxFrameBytes, size_t{1} << 20}) {
            if (window < 7 && bytes > 4096) {
                continue;
            }
            MetadataFrameWriter  writer(bytes, id);
            std::vector<uint8_t> stored;
            std::vector<uint8_t> piece(window);
            size_t               consumed = 0;
            while (!writer.complete()) {
                std::ranges::fill(piece, uint8_t{0xAA});
                size_t written = 0;
                ASSERT_TRUE(writer
                                .next(piece, &written,
                                      [&](std::span<uint8_t> out) {
                                          std::copy_n(content.begin() + static_cast<ptrdiff_t>(consumed), out.size(),
                                                      out.begin());
                                          consumed += out.size();
                                          return Status::Ok();
                                      })
                                .ok());
                ASSERT_GT(written, 0U);
                stored.insert(stored.end(), piece.begin(), piece.begin() + static_cast<ptrdiff_t>(written));
                if (written < window) {
                    EXPECT_EQ(piece[written], 0xAA);
                }
            }
            ASSERT_EQ(stored.size(), metadata_framed_bytes(bytes));
            EXPECT_EQ(consumed, bytes);
            // Every frame but the last is full, and all frames carry the same id.
            EXPECT_EQ(crowdb::protocol::validate_frame_sequence(stored), crowdb::protocol::FrameError::Ok);
            if (bytes > kMaxFramePayloadBytes) {
                const auto tail = static_cast<ptrdiff_t>(std::min<size_t>(64, bytes - kMaxFramePayloadBytes));
                const auto next = content.begin() + static_cast<ptrdiff_t>(kMaxFramePayloadBytes);
                EXPECT_TRUE(std::equal(content.begin(), content.begin() + 64, stored.begin() + kFrameHeaderBytes));
                EXPECT_TRUE(std::equal(next, next + tail,
                                       stored.begin() + static_cast<ptrdiff_t>(kMaxFrameBytes + kFrameHeaderBytes)));
            }
            auto padded = stored;
            padded.resize(stored.size() + 100, 0xa5);
            MetadataFrameReader  reader(bytes, id);
            std::vector<uint8_t> decoded;
            ASSERT_TRUE(read_in_windows(padded, window, &reader, &decoded).ok());
            EXPECT_TRUE(reader.complete());
            EXPECT_EQ(decoded, content);
            uint32_t expected_crc = 0;
            for (size_t offset = 0; offset < stored.size(); offset += kMaxFrameBytes) {
                const auto length = std::min(kMaxFrameBytes, stored.size() - offset) - kFrameFooterBytes;
                expected_crc      = common::crc32c_update(expected_crc, stored.data() + offset, length);
            }
            EXPECT_EQ(writer.reference_crc(), expected_crc);
            EXPECT_EQ(reader.reference_crc(), expected_crc);
        }
    }
}

TEST(SnapshotMetadataFrame, ValidReplacementOfAMiddleFrameChangesTheParentReference)
{
    const auto id           = metadata_frame_id(MetadataKind::kDirectory, 0);
    auto       content      = pattern((2 * kMaxFramePayloadBytes) + 1);
    uint32_t   original_crc = 0;
    auto       stored       = test_metadata::framed(content, MetadataKind::kDirectory, 0, &original_crc);
    content[kMaxFramePayloadBytes] ^= 1;
    const auto replacement = test_metadata::framed(content, MetadataKind::kDirectory, 0);
    std::copy_n(replacement.data() + kMaxFrameBytes, kMaxFrameBytes, stored.data() + kMaxFrameBytes);

    MetadataFrameReader  reader(content.size(), id);
    std::vector<uint8_t> decoded;
    ASSERT_TRUE(read_in_windows(stored, 4096, &reader, &decoded).ok());
    ASSERT_TRUE(reader.complete());
    EXPECT_EQ(decoded, content);
    EXPECT_NE(reader.reference_crc(), original_crc);
}

TEST(SnapshotMetadataFrame, ReaderRejectsDamageWrongOwnerWrongLengthAndMissingTail)
{
    const size_t bytes   = kMaxFramePayloadBytes + 500;
    const auto   content = pattern(bytes);
    const auto   stored  = test_metadata::framed(content, MetadataKind::kSummaries, 0);
    const auto   id      = metadata_frame_id(MetadataKind::kSummaries, 0);
    const auto   fails = [&](std::span<const uint8_t> input, uint64_t expected, crowdb::protocol::FrameChunkId owner) {
        MetadataFrameReader  reader(expected, owner);
        std::vector<uint8_t> decoded;
        return !read_in_windows(input, 4096, &reader, &decoded).ok() || !reader.complete();
    };
    EXPECT_FALSE(fails(stored, bytes, id));
    // Header, payload, CRC and owner id of either frame. The id ends six
    // bytes before the frame does: the writer's time follows it.
    for (const size_t offset :
         {size_t{0}, size_t{2}, size_t{5}, kFrameHeaderBytes + 100, kMaxFrameBytes - kFrameFooterBytes,
          kMaxFrameBytes - 7, kMaxFrameBytes + 4, kMaxFrameBytes + kFrameHeaderBytes + 9,
          stored.size() - kFrameFooterBytes, stored.size() - 7}) {
        auto corrupt = stored;
        corrupt[offset] ^= 1;
        EXPECT_TRUE(fails(corrupt, bytes, id)) << offset;
    }
    // No CRC covers the writer's time, and nothing checks it.
    for (const size_t offset : {kMaxFrameBytes - 1, stored.size() - 6}) {
        auto edited = stored;
        edited[offset] ^= 1;
        EXPECT_FALSE(fails(edited, bytes, id)) << offset;
    }
    EXPECT_TRUE(fails(stored, bytes, metadata_frame_id(MetadataKind::kDirectory, 0)));
    EXPECT_TRUE(fails(stored, bytes, metadata_frame_id(MetadataKind::kSummaries, 1)));
    // The referring structure's length must match the frames.
    EXPECT_TRUE(fails(stored, bytes + 1, id));
    EXPECT_TRUE(fails(stored, bytes - 1, id));
    EXPECT_TRUE(fails(std::span(stored).first(stored.size() - 1), bytes, id));
    EXPECT_TRUE(fails(std::span(stored).first(kMaxFrameBytes), bytes, id));
    // A page frame is not metadata.
    auto page = stored;
    page[2]   = 2;
    for (const size_t start : {size_t{0}}) {
        const size_t footer = start + kMaxFrameBytes - kFrameFooterBytes;
        const auto   crc    = common::crc32c(page.data() + start, footer - start);
        for (size_t index = 0; index < 4; ++index) {
            page[footer + index] = static_cast<uint8_t>(crc >> (index * 8U));
        }
    }
    EXPECT_TRUE(fails(page, bytes, id));
}
} // namespace crowdb::tree::snapshot
