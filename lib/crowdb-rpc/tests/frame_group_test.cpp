// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-protocol/frame.h"

#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <tuple>

namespace crowdb::protocol
{
namespace
{

constexpr FrameChunkId chunk(FrameType type)
{
    return {.high = (static_cast<uint64_t>(type) << 56U) | 7, .low = 11};
}

constexpr FrameChunkId kChunk = chunk(FrameType::Stream);

FrameType vector_type(const std::string &name)
{
    if (name == "wal" || name == "local") {
        return FrameType::Wal;
    }
    if (name == "btree-page" || name == "clear") {
        return FrameType::BtreePage;
    }
    if (name == "page-index") {
        return FrameType::PageIndex;
    }
    if (name == "s3-dedicated") {
        return FrameType::S3Dedicated;
    }
    if (name == "s3-shared" || name == "s3-shared-padded") {
        return FrameType::S3Shared;
    }
    if (name == "iceberg-dedicated") {
        return FrameType::IcebergTableDedicated;
    }
    if (name == "iceberg-shared") {
        return FrameType::IcebergTableShared;
    }
    if (name == "dataset-dedicated") {
        return FrameType::DatasetDedicated;
    }
    if (name == "dataset-shared") {
        return FrameType::DatasetShared;
    }
    return FrameType::Stream;
}

// The Rust test reads the same file and must produce the same bytes.
TEST(FrameGroupTest, ReadsSharedVectorsAndEmitsTheSameBytes)
{
    const auto    path = std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() /
                         "crowdb-protocol/tests/data/frame-vectors.txt";
    std::ifstream input(path);
    ASSERT_TRUE(input.is_open()) << path;
    std::string line;
    size_t      count = 0;
    while (std::getline(input, line)) {
        if (line.empty() || line.front() == '#') {
            continue;
        }
        std::istringstream fields(line);
        std::string        name;
        std::string        hex;
        fields >> name >> hex;
        if (name.starts_with("tree-page-")) {
            // Tree pages; the Tree's page_compression_test reads them.
            continue;
        }
        std::vector<uint8_t> bytes;
        for (size_t offset = 0; offset < hex.size(); offset += 2) {
            bytes.push_back(static_cast<uint8_t>(std::stoul(hex.substr(offset, 2), nullptr, 16)));
        }
        const auto  type = vector_type(name);
        const auto  id   = name == "local" ? local_frame_id(7, 11) : chunk(type);
        ParsedFrame parsed;
        ASSERT_EQ(parse_frame(bytes, id, &parsed), FrameError::Ok) << name;
        EXPECT_EQ(parsed.header.type, type) << name;
        EXPECT_EQ(parsed.write_time_debug_ms, 42);
        const std::array<uint8_t, 3> payload{1, 2, 3};
        EXPECT_TRUE(std::ranges::equal(parsed.stored_body(), payload)) << name;
        std::vector<uint8_t> encoded;
        if (name == "first" || name == "continuation") {
            ASSERT_EQ(encode_group_frame(type, id, payload, 42, parsed.header.extension, &encoded), FrameError::Ok);
            EXPECT_EQ(parsed.header.extension.kind,
                      name == "first" ? FrameExtensionKind::First : FrameExtensionKind::Continuation);
        }
        else if (name == "s3-shared-padded") {
            auto header           = plain_frame_header(type, {}, payload.size());
            header.padding_length = 1;
            ASSERT_EQ(encode_stored_frame(header, id, {}, payload, 42, &encoded), FrameError::Ok);
            ASSERT_EQ(parsed.header.padding_length, 1);
            auto image   = bytes;
            image.back() = 0xca;
            image.insert(image.end(), bytes.begin(), bytes.end());
            EXPECT_EQ(validate_frame_sequence(image), FrameError::Ok);
            const auto content = std::span(bytes).first(bytes.size() - 1);
            EXPECT_EQ(parse_frame_content(content, id, nullptr), FrameError::Ok);
            std::vector<uint8_t> decoded;
            EXPECT_EQ(parse_frames(content, id, type, payload.size(), &decoded), FrameError::Ok);
            EXPECT_TRUE(std::ranges::equal(decoded, payload));
            EXPECT_NE(parse_frame(content, id, nullptr), FrameError::Ok);
            image[7] = 2;
            EXPECT_EQ(parse_frame(image, id, nullptr), FrameError::ChecksumMismatch);
        }
        else if (name == "clear") {
            const std::array<uint8_t, 2> clear{9, 8};
            auto                         header = plain_frame_header(type, {}, 5);
            header.clear_bytes                  = 2;
            header.raw_bytes                    = 3;
            ASSERT_EQ(encode_stored_frame(header, id, clear, payload, 42, &encoded), FrameError::Ok);
        }
        else {
            ASSERT_EQ(encode_frame(type, id, payload, 42, &encoded), FrameError::Ok);
        }
        EXPECT_EQ(encoded, bytes) << name;
        ++count;
    }
    EXPECT_EQ(count, 14);
}

TEST(FrameGroupTest, OrdinaryFramesAreBoundedAndCanonical)
{
    for (const auto type : {FrameType::S3Shared, FrameType::S3Dedicated, FrameType::BtreePage, FrameType::PageIndex}) {
        const auto                 id = chunk(type);
        const std::vector<uint8_t> payload(kMaxFramePayloadBytes + 17, 0x65);
        std::vector<uint8_t>       encoded;
        ASSERT_EQ(encode_frames(type, id, payload, 42, &encoded), FrameError::Ok);
        EXPECT_EQ(encoded.size(), framed_physical_length(payload.size()));
        ParsedFrame first;
        ASSERT_EQ(parse_frame(encoded, id, &first), FrameError::Ok);
        EXPECT_EQ(first.physical_length, kMaxFrameBytes);
        EXPECT_EQ(first.header.extension.kind, FrameExtensionKind::None);
        std::vector<uint8_t> decoded;
        ASSERT_EQ(parse_frames(encoded, id, type, payload.size(), &decoded), FrameError::Ok);
        EXPECT_EQ(decoded, payload);
        EXPECT_EQ(validate_frame_sequence(encoded), FrameError::Ok);
    }
    std::vector<uint8_t> encoded;
    EXPECT_EQ(encode_frame(FrameType::Stream, kChunk, std::array<uint8_t, 1>{1}, 42, &encoded),
              FrameError::InvalidExtension);
}

TEST(FrameGroupTest, AGroupOfAnotherTypeUsesTheSameExtensionAndCannotMixTypes)
{
    const auto                 id = local_frame_id(3, 9);
    const std::vector<uint8_t> payload(kMaxFrameExtendedPayloadBytes + 5, 0x17);
    std::vector<uint8_t>       encoded;
    ASSERT_EQ(encode_frame_group(FrameType::Wal, id, 0, payload, 42, &encoded), FrameError::Ok);
    ParsedAppendGroup group;
    ASSERT_EQ(parse_append_group(encoded, id, 0, &group), FrameError::Ok);
    EXPECT_EQ(group.frame_count, 2U);
    std::vector<uint8_t> other;
    ASSERT_EQ(encode_frame_group(FrameType::Stream, id, 0, payload, 42, &other), FrameError::Ok);
    std::copy(other.begin() + kMaxFrameBytes, other.end(), encoded.begin() + kMaxFrameBytes);
    EXPECT_EQ(parse_append_group(encoded, id, 0, nullptr), FrameError::InvalidGroup);
    EXPECT_EQ(encode_frame_group(FrameType::Wal, kChunk, 0, payload, 42, &encoded), FrameError::TypeMismatch);
}

TEST(FrameGroupTest, InterruptedAppendNeverBecomesACompleteGroup)
{
    for (const size_t length : {size_t{1}, kMaxFrameExtendedPayloadBytes, kMaxFrameExtendedPayloadBytes + 1,
                                (3 * kMaxFrameExtendedPayloadBytes) + 17}) {
        const std::vector<uint8_t> payload(length, 0x51);
        std::vector<uint8_t>       encoded;
        ASSERT_EQ(encode_append_group(kChunk, 4096, payload, 42, &encoded), FrameError::Ok);
        ParsedAppendGroup group;
        ASSERT_EQ(parse_append_group(encoded, kChunk, 4096, &group), FrameError::Ok);
        EXPECT_EQ(group.logical_length, length);
        EXPECT_EQ(group.physical_length, encoded.size());
        EXPECT_EQ(group.frame_count,
                  (length / kMaxFrameExtendedPayloadBytes) + (length % kMaxFrameExtendedPayloadBytes != 0 ? 1 : 0));
        const std::span<const uint8_t> bytes(encoded);
        for (size_t boundary = 0; boundary < encoded.size(); boundary += kMaxFrameBytes) {
            for (const size_t end :
                 {boundary == 0 ? 0 : boundary - 1, boundary, std::min(boundary + 1, encoded.size() - 1)}) {
                EXPECT_NE(parse_append_group(bytes.first(end), kChunk, 4096, &group), FrameError::Ok)
                    << length << '/' << end;
            }
        }
        EXPECT_NE(parse_append_group(bytes.first(bytes.size() - 1), kChunk, 4096, &group), FrameError::Ok);
        if (length > kMaxFrameExtendedPayloadBytes) {
            EXPECT_EQ(parse_append_group(bytes, kChunk, 4097, &group), FrameError::InvalidGroup);
        }
    }
}

TEST(FrameGroupTest, ValidFramesCannotBeReorderedOrBorrowedFromAnotherAppend)
{
    const std::vector<uint8_t> payload(3 * kMaxFrameExtendedPayloadBytes, 0x51);
    std::vector<uint8_t>       encoded;
    ASSERT_EQ(encode_append_group(kChunk, 4096, payload, 42, &encoded), FrameError::Ok);
    auto reordered = encoded;
    std::swap_ranges(reordered.begin() + kMaxFrameBytes, reordered.begin() + 2 * kMaxFrameBytes,
                     reordered.begin() + 2 * kMaxFrameBytes);
    EXPECT_EQ(parse_append_group(reordered, kChunk, 4096, nullptr), FrameError::InvalidGroup);
    std::vector<uint8_t> other;
    ASSERT_EQ(encode_append_group(kChunk, 8192, payload, 42, &other), FrameError::Ok);
    std::copy(other.begin() + kMaxFrameBytes, other.begin() + 2 * kMaxFrameBytes, encoded.begin() + kMaxFrameBytes);
    EXPECT_EQ(parse_append_group(encoded, kChunk, 4096, nullptr), FrameError::InvalidGroup);
    encoded[kMaxFrameBytes + 18] ^= 1U;
    EXPECT_NE(parse_append_group(encoded, kChunk, 4096, nullptr), FrameError::Ok);
}

TEST(FrameGroupTest, BoundedValidatorRequiresExactOffsetsAndEveryFollower)
{
    const std::vector<uint8_t> payload(kMaxFrameExtendedPayloadBytes + 1, 7);
    std::vector<uint8_t>       encoded;
    ASSERT_EQ(encode_append_group(kChunk, 4096, payload, 42, &encoded), FrameError::Ok);
    ParsedFrame head;
    ASSERT_EQ(parse_frame(encoded, kChunk, &head), FrameError::Ok);
    AppendGroupValidator validator;
    ASSERT_EQ(validator.start(4096, head), FrameError::Ok);
    EXPECT_FALSE(validator.complete());
    EXPECT_EQ(validator.finish(nullptr), FrameError::InvalidGroup);
    ParsedFrame tail;
    ASSERT_EQ(parse_frame(std::span<const uint8_t>(encoded).subspan(head.physical_length), kChunk, &tail),
              FrameError::Ok);
    EXPECT_EQ(validator.push(4097 + head.physical_length, tail), FrameError::InvalidGroup);
    ASSERT_EQ(validator.push(4096 + head.physical_length, tail), FrameError::Ok);
    EXPECT_TRUE(validator.complete());
    EXPECT_EQ(validator.push(4096 + encoded.size(), tail), FrameError::InvalidGroup);
    ParsedAppendGroup group;
    ASSERT_EQ(validator.finish(&group), FrameError::Ok);
    EXPECT_EQ(group.physical_length, encoded.size());
}

// The writer's time is debug information: the frames of one append need not
// carry the same one.
TEST(FrameGroupTest, FramesOfOneAppendMayCarryDifferentWriteTimes)
{
    const std::vector<uint8_t> payload(kMaxFrameExtendedPayloadBytes + 1, 0x51);
    std::vector<uint8_t>       encoded;
    ASSERT_EQ(encode_append_group(kChunk, 4096, payload, 42, &encoded), FrameError::Ok);
    encoded[encoded.size() - 6] = 7;
    ParsedFrame head;
    ASSERT_EQ(parse_frame(encoded, kChunk, &head), FrameError::Ok);
    ParsedFrame tail;
    ASSERT_EQ(parse_frame(std::span(encoded).subspan(head.physical_length), kChunk, &tail), FrameError::Ok);
    EXPECT_EQ(head.write_time_debug_ms, 42U);
    EXPECT_EQ(tail.write_time_debug_ms, 7U);
    ParsedAppendGroup group;
    ASSERT_EQ(parse_append_group(encoded, kChunk, 4096, &group), FrameError::Ok);
    EXPECT_EQ(group.frame_count, 2U);
    EXPECT_EQ(group.logical_length, payload.size());
}

TEST(FrameGroupTest, RejectsMalformedExtensionsAndAmbiguousCrc)
{
    const auto restamp = [](std::vector<uint8_t> *frame) {
        const size_t   footer = frame->size() - kFrameFooterBytes;
        const uint32_t crc    = crowdb::common::crc32c(frame->data(), footer);
        for (size_t index = 0; index < 4; ++index) {
            (*frame)[footer + index] = static_cast<uint8_t>(crc >> (index * 8U));
        }
    };
    std::vector<uint8_t> group;
    ASSERT_EQ(encode_append_group(kChunk, 4096, std::array<uint8_t, 3>{1, 2, 3}, 42, &group), FrameError::Ok);
    // A first frame without a total length or frame count, and a continuation with ordinal zero.
    for (const auto &[begin, end, flags] : {
             std::tuple<size_t, size_t, uint8_t>{11, 19, 0x01},
               std::tuple<size_t, size_t, uint8_t>{19, 23, 0x01},
             std::tuple<size_t, size_t, uint8_t>{19, 23, 0x03}
    }) {
        auto bytes = group;
        bytes[3]   = flags;
        std::fill(bytes.begin() + static_cast<ptrdiff_t>(begin), bytes.begin() + static_cast<ptrdiff_t>(end), 0);
        restamp(&bytes);
        EXPECT_EQ(parse_frame(bytes, kChunk, nullptr), FrameError::InvalidGroup);
    }
    auto shifted = group;
    shifted[3]   = 0;
    restamp(&shifted);
    EXPECT_NE(parse_frame(shifted, kChunk, nullptr), FrameError::Ok);

    const auto           id = chunk(FrameType::S3Shared);
    std::vector<uint8_t> encoded;
    ASSERT_EQ(encode_frame(FrameType::S3Shared, id, std::array<uint8_t, 3>{1, 2, 3}, 42, &encoded), FrameError::Ok);
    const size_t   footer               = encoded.size() - kFrameFooterBytes;
    const uint32_t prefix_crc           = crowdb::common::crc32c(encoded.data(), footer);
    const uint32_t footer_inclusive_crc = crowdb::common::crc32c_update(prefix_crc, encoded.data() + footer + 4, 22);
    for (size_t index = 0; index < 4; ++index) {
        encoded[footer + index] = static_cast<uint8_t>(footer_inclusive_crc >> (index * 8U));
    }
    EXPECT_EQ(parse_frame(encoded, id, nullptr), FrameError::ChecksumMismatch);
}

} // namespace
} // namespace crowdb::protocol
