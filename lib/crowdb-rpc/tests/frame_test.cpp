// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-protocol/frame.h"

#include <gtest/gtest.h>

#include <algorithm>

namespace crowdb::protocol
{
namespace
{

constexpr FrameChunkId chunk(FrameType type, uint64_t low = 11)
{
    return {.high = (static_cast<uint64_t>(type) << 56U) | 7, .low = low};
}

void restamp(std::vector<uint8_t> *frame)
{
    const size_t   footer = frame->size() - kFrameFooterBytes;
    const uint32_t crc    = crowdb::common::crc32c(frame->data(), footer);
    for (size_t index = 0; index < 4; ++index) {
        (*frame)[footer + index] = static_cast<uint8_t>(crc >> (index * 8U));
    }
}

TEST(FrameTest, LayoutConstantsMatchTheFormat)
{
    EXPECT_EQ(kFrameHeaderBytes, 11U);
    EXPECT_EQ(kFrameExtendedHeaderBytes, 23U);
    EXPECT_EQ(kFrameFooterBytes, 26U);
    EXPECT_EQ(kMaxFramePayloadBytes, 65499U);
    EXPECT_EQ(kMaxFrameExtendedPayloadBytes, 65487U);
    const auto                   id = chunk(FrameType::S3Shared);
    const std::array<uint8_t, 3> payload{1, 2, 3};
    std::vector<uint8_t>         encoded;
    ASSERT_EQ(encode_frame(FrameType::S3Shared, id, payload, 42, &encoded), FrameError::Ok);
    const std::array<uint8_t, 11> header{0xC3, 0xCA, 6, 0, 0, 3, 0, 0, 0, 3, 0};
    EXPECT_TRUE(std::equal(header.begin(), header.end(), encoded.begin()));
    EXPECT_EQ(encoded.size(), kFrameHeaderBytes + payload.size() + kFrameFooterBytes);
    // The footer ends with the writer's time.
    const std::array<uint8_t, 6> time{42, 0, 0, 0, 0, 0};
    EXPECT_TRUE(std::equal(time.begin(), time.end(), encoded.end() - 6));
}

TEST(FrameTest, RoundTripAndDetectsCorruption)
{
    const auto                   id = chunk(FrameType::S3Shared);
    const std::array<uint8_t, 3> payload{1, 2, 3};
    std::vector<uint8_t>         encoded;
    ASSERT_EQ(encode_frame(FrameType::S3Shared, id, payload, (uint64_t{1} << 48U) + 42, &encoded), FrameError::Ok);

    ParsedFrame decoded{};
    ASSERT_EQ(parse_frame(encoded, id, &decoded), FrameError::Ok);
    EXPECT_EQ(decoded.header.type, FrameType::S3Shared);
    // Only the low 48 bits of the time are stored.
    EXPECT_EQ(decoded.write_time_debug_ms, 42);
    EXPECT_EQ(decoded.header.extension.kind, FrameExtensionKind::None);
    ASSERT_EQ(decoded.payload.size(), payload.size());
    EXPECT_TRUE(std::equal(decoded.payload.begin(), decoded.payload.end(), payload.begin()));
    size_t length = 0;
    ASSERT_EQ(frame_length_from_prefix(std::span(encoded).first(kFrameHeaderPrefixBytes), &length), FrameError::Ok);
    EXPECT_EQ(length, encoded.size());

    EXPECT_EQ(parse_frame(encoded, chunk(FrameType::S3Shared, 12), &decoded), FrameError::ChunkIdMismatch);

    encoded[kFrameHeaderBytes] ^= 1U;
    EXPECT_EQ(parse_frame(encoded, id, &decoded), FrameError::ChecksumMismatch);
}

TEST(FrameTest, AFrameOnAChunkCarriesThatChunksTypeAndALocalIdDoesNot)
{
    const std::array<uint8_t, 1> payload{1};
    std::vector<uint8_t>         encoded;
    EXPECT_EQ(encode_frame(FrameType::S3Dedicated, chunk(FrameType::S3Shared), payload, 1, &encoded),
              FrameError::TypeMismatch);
    EXPECT_EQ(encode_frame(FrameType::S3Shared, {.high = 7, .low = 11}, payload, 1, &encoded),
              FrameError::TypeMismatch);
    const auto local = local_frame_id(0x00123456789ABCDEULL, 99);
    EXPECT_EQ(local.high >> 56U, 0xFFU);
    ASSERT_EQ(encode_frame(FrameType::Wal, local, payload, 1, &encoded), FrameError::Ok);
    ParsedFrame decoded{};
    ASSERT_EQ(parse_frame(encoded, local, &decoded), FrameError::Ok);
    EXPECT_EQ(decoded.header.type, FrameType::Wal);

    // A frame prepared for one type and placed on a chunk of another is rejected on read.
    ASSERT_EQ(encode_frame(FrameType::S3Shared, chunk(FrameType::S3Shared), payload, 1, &encoded), FrameError::Ok);
    // The id's type byte: the first byte after the CRC.
    encoded[encoded.size() - kFrameFooterBytes + 4] = static_cast<uint8_t>(FrameType::S3Dedicated);
    EXPECT_EQ(parse_frame(encoded, chunk(FrameType::S3Dedicated), nullptr), FrameError::TypeMismatch);
    const std::array<uint8_t, 64> zeros{};
    EXPECT_EQ(parse_frame(zeros, {}, nullptr), FrameError::UnknownMagic);
}

TEST(FrameTest, StoredFramesKeepTheClearPartAndRejectInconsistentHeaders)
{
    const auto                   id = chunk(FrameType::BtreePage);
    const std::array<uint8_t, 4> clear{9, 8, 7, 6};
    const std::array<uint8_t, 8> body{1, 2, 3, 4, 5, 6, 7, 8};
    FrameHeader                  header{.type         = FrameType::BtreePage,
                                        .extension    = {},
                                        .codec        = FrameCodec::Lz4,
                                        .stored_bytes = 12,
                                        .clear_bytes  = 4,
                                        .raw_bytes    = 100};
    std::vector<uint8_t>         encoded;
    ASSERT_EQ(encode_stored_frame(header, id, clear, body, 42, &encoded), FrameError::Ok);
    FrameHeader only_header;
    ASSERT_EQ(parse_frame_header(std::span(encoded).first(kFrameHeaderBytes), &only_header), FrameError::Ok);
    EXPECT_EQ(only_header, header);
    EXPECT_TRUE(std::equal(clear.begin(), clear.end(), encoded.begin() + kFrameHeaderBytes));
    ParsedFrame decoded{};
    ASSERT_EQ(parse_frame(encoded, id, &decoded), FrameError::Ok);
    EXPECT_TRUE(std::ranges::equal(decoded.clear_part(), clear));
    EXPECT_TRUE(std::ranges::equal(decoded.stored_body(), body));
    EXPECT_EQ(decoded.write_time_debug_ms, 42);

    header.raw_bytes = 8;
    EXPECT_EQ(encode_stored_frame(header, id, clear, body, 42, &encoded), FrameError::InvalidPayloadLengths);
    header.raw_bytes = 100;
    EXPECT_EQ(encode_stored_frame(header, id, std::span(clear).first(3), body, 42, &encoded),
              FrameError::InvalidPayloadLengths);
    EXPECT_EQ(encode_stored_frame(header, chunk(FrameType::PageIndex), clear, body, 42, &encoded),
              FrameError::TypeMismatch);
}

// The CRC covers the header and the payload only. Writers of the same content,
// each with its own id and time, produce the same header, payload and CRC; and
// a damaged time does not invalidate a frame.
TEST(FrameTest, TheCrcCoversNeitherTheIdNorTheWriteTime)
{
    const auto                   id    = chunk(FrameType::S3Shared);
    const auto                   other = chunk(FrameType::S3Shared, 99);
    const std::array<uint8_t, 3> payload{1, 2, 3};
    std::vector<uint8_t>         first;
    std::vector<uint8_t>         second;
    ASSERT_EQ(encode_frame(FrameType::S3Shared, id, payload, 1000, &first), FrameError::Ok);
    ASSERT_EQ(encode_frame(FrameType::S3Shared, other, payload, 2000000, &second), FrameError::Ok);
    const size_t covered = first.size() - kFrameFooterBytes + 4;
    EXPECT_TRUE(std::equal(first.begin(), first.begin() + static_cast<ptrdiff_t>(covered), second.begin()));

    ParsedFrame decoded{};
    ASSERT_EQ(parse_frame(second, other, &decoded), FrameError::Ok);
    EXPECT_EQ(decoded.write_time_debug_ms, 2000000U);
    std::fill(first.end() - 6, first.end(), 0xFF);
    ASSERT_EQ(parse_frame(first, id, &decoded), FrameError::Ok);
    EXPECT_EQ(decoded.write_time_debug_ms, (uint64_t{1} << 48U) - 1);
    EXPECT_TRUE(std::ranges::equal(decoded.payload, payload));
}

TEST(FrameTest, EveryHeaderViolationIsRejected)
{
    const auto                 id = chunk(FrameType::BtreePage);
    const std::vector<uint8_t> payload(200, 0x44);
    std::vector<uint8_t>       plain;
    ASSERT_EQ(encode_frame(FrameType::BtreePage, id, payload, 42, &plain), FrameError::Ok);
    const auto reject = [&](size_t offset, uint8_t value, uint8_t high = 0, bool wide = false) {
        auto frame    = plain;
        frame[offset] = value;
        if (wide) {
            frame[offset + 1] = high;
        }
        restamp(&frame);
        return parse_frame(frame, id, nullptr);
    };
    EXPECT_EQ(reject(0, 0xC4), FrameError::UnknownMagic);
    EXPECT_EQ(reject(1, 0xCB), FrameError::UnknownMagic);
    EXPECT_EQ(reject(2, 0), FrameError::UnknownType);
    EXPECT_EQ(reject(2, 11), FrameError::UnknownType);
    EXPECT_EQ(reject(2, 0xFF), FrameError::UnknownType);
    EXPECT_EQ(reject(3, 0x04), FrameError::InvalidFlags);
    EXPECT_EQ(reject(3, 0x02), FrameError::InvalidFlags);
    EXPECT_EQ(reject(4, 2), FrameError::UnsupportedTransform);
    EXPECT_EQ(reject(4, 0x10), FrameError::UnsupportedTransform);
    EXPECT_EQ(reject(7, 201, 0, true), FrameError::InvalidPayloadLengths);
    EXPECT_EQ(reject(9, 199, 0, true), FrameError::InvalidPayloadLengths);
    // Compressed: raw_bytes must exceed the stored body.
    auto compressed = plain;
    compressed[4]   = 1;
    restamp(&compressed);
    EXPECT_EQ(parse_frame(compressed, id, nullptr), FrameError::InvalidPayloadLengths);
    // A stored length past 64 KiB is rejected from the prefix alone.
    auto oversized = plain;
    oversized[5]   = 0xDC;
    oversized[6]   = 0xFF;
    EXPECT_EQ(frame_length_from_prefix(oversized, nullptr), FrameError::FrameTooLarge);
    EXPECT_EQ(parse_frame(std::span(plain).first(plain.size() - 1), id, nullptr), FrameError::Incomplete);
}

TEST(FrameTest, RevisionTwoFramesAreRejected)
{
    constexpr std::array<uint8_t, 38> revision_two{0x02, 0x01, 0x0f, 0x00, 0x03, 0x00, 0x2a, 0x00, 0x00, 0x00,
                                                   0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x02, 0x03, 0xaf, 0x5a,
                                                   0xa0, 0xae, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07,
                                                   0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0b};
    EXPECT_EQ(parse_frame(revision_two, {.high = 7, .low = 11}, nullptr), FrameError::UnknownMagic);
}

TEST(FrameTest, ValidatesConcatenatedPublicFramesWithoutLocationMetadata)
{
    const auto                   id = chunk(FrameType::S3Dedicated, 19);
    const std::array<uint8_t, 2> first{1, 2};
    const std::array<uint8_t, 3> second{3, 4, 5};
    std::vector<uint8_t>         encoded;
    ASSERT_EQ(encode_frame(FrameType::S3Dedicated, id, first, 1, &encoded), FrameError::Ok);
    std::vector<uint8_t> next;
    ASSERT_EQ(encode_frame(FrameType::S3Dedicated, id, second, 2, &next), FrameError::Ok);
    encoded.insert(encoded.end(), next.begin(), next.end());
    EXPECT_EQ(validate_frame_sequence(encoded), FrameError::Ok);

    encoded[encoded.size() - kFrameFooterBytes - 1] ^= 1U;
    EXPECT_EQ(validate_frame_sequence(encoded), FrameError::ChecksumMismatch);
}

} // namespace
} // namespace crowdb::protocol
