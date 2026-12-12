// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// PT10: page compression (LZ4 default, identity fallback).
#include "crowdb-tree/btree/cell.h"
#include "crowdb-tree/maptable/compressor.h"
#include "crowdb-tree/maptable/frame_page.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <random>
#include <sstream>
#include <string>
#include <vector>

using namespace crowdb::tree;

namespace
{
constexpr uint32_t kPb = 4096;

std::string key(int i)
{
    std::array<char, 16> b{};
    snprintf(b.data(), b.size(), "k%05d", i);
    return b.data();
}

// A highly-compressible leaf frame (repetitive values).
std::vector<uint8_t> compressible_frame()
{
    std::vector<uint8_t> f(kPb);
    LeafFrameBuilder     b(f.data(), kPb);
    for (int i = 0; i < 40; ++i) {
        std::string cell = encode_cell(i, OpKind::kPut, Slice(std::string(20, 'a')));
        b.try_append_sorted(Slice(key(i)), Slice(cell));
    }
    b.finish(1);
    return f;
}

// The frames both languages read: `name hex` lines of the protocol crate.
std::vector<uint8_t> shared_vector(const std::string &wanted)
{
    const auto    path = std::filesystem::path(__FILE__).parent_path().parent_path().parent_path().parent_path() /
                         "crowdb-protocol/tests/data/frame-vectors.txt";
    std::ifstream input(path);
    std::string   line;
    while (std::getline(input, line)) {
        std::istringstream fields(line);
        std::string        name;
        std::string        hex;
        fields >> name >> hex;
        if (name != wanted) {
            continue;
        }
        std::vector<uint8_t> bytes;
        for (size_t offset = 0; offset + 1 < hex.size(); offset += 2) {
            bytes.push_back(static_cast<uint8_t>(std::stoul(hex.substr(offset, 2), nullptr, 16)));
        }
        return bytes;
    }
    return {};
}

std::string hex_of(const std::vector<uint8_t> &bytes)
{
    std::string text;
    for (const auto byte : bytes) {
        std::array<char, 3> pair{};
        snprintf(pair.data(), pair.size(), "%02x", byte);
        text += pair.data();
    }
    return text;
}
} // namespace

TEST(PageCompression, RoundTripPreservesFrame)
{
    auto                 frame = compressible_frame();
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kLz4, &blob);

    std::vector<uint8_t> back(kPb);
    ASSERT_TRUE(decode_durable_page(blob.data(), blob.size(), back.data(), kPb).ok());
    EXPECT_EQ(frame, back);
    ASSERT_TRUE(frame_validate(back.data(), kPb));
}

TEST(PageCompression, CompressibleShrinksWhenLz4Available)
{
    auto                 frame = compressible_frame();
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kLz4, &blob);
    if (lz4_available()) {
        EXPECT_LT(blob.size(), static_cast<size_t>(kPb)); // actually compressed
    }
    else {
        EXPECT_GE(blob.size(), static_cast<size_t>(kPb)); // stored raw
    }
}

TEST(PageCompression, IncompressibleStoredRaw)
{
    std::vector<uint8_t> frame(kPb);
    std::mt19937         rng(1234); // NOLINT(bugprone-random-generator-seed) repeatable incompressible input
    for (auto &b : frame) {
        b = static_cast<uint8_t>(rng());
    }
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kLz4, &blob);
    // Random data does not shrink -> stored raw (transform byte = codec none).
    EXPECT_EQ(blob[4], static_cast<uint8_t>(compress_algo::kNone));
    std::vector<uint8_t> back(kPb);
    ASSERT_TRUE(decode_durable_page(blob.data(), blob.size(), back.data(), kPb).ok());
    EXPECT_EQ(frame, back);
}

TEST(PageCompression, NonePreferStoresRaw)
{
    auto                 frame = compressible_frame();
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kNone, &blob);
    EXPECT_EQ(blob[4], static_cast<uint8_t>(compress_algo::kNone));
    std::vector<uint8_t> back(kPb);
    ASSERT_TRUE(decode_durable_page(blob.data(), blob.size(), back.data(), kPb).ok());
    EXPECT_EQ(frame, back);
}

TEST(PageCompression, CrcTamperRejected)
{
    auto                 frame = compressible_frame();
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kLz4, &blob);
    blob[kDurablePageHeader + 1] ^= 0xff; // flip a stored byte
    std::vector<uint8_t> back(kPb);
    EXPECT_EQ(decode_durable_page(blob.data(), blob.size(), back.data(), kPb).code(), Code::kCorruption);
}

TEST(PageCompression, ShortBlobRejected)
{
    std::array<uint8_t, 4> b = {0};
    std::vector<uint8_t>   back(kPb);
    EXPECT_EQ(decode_durable_page(b.data(), b.size(), back.data(), kPb).code(), Code::kInvalidArgument);
}

TEST(PageCompression, BoundedEncoderUsesUnalignedCallerScratchAndExistingDecoder)
{
    const auto frame = compressible_frame();
    for (const auto algorithm : {compress_algo::kNone, compress_algo::kLz4}) {
        std::vector<uint8_t> output(durable_page_bytes(frame.size()) + 2, 0xA5);
        std::vector<uint8_t> scratch(durable_encode_scratch_bytes(algorithm) + 1);
        uint32_t             length = 0;
        ASSERT_TRUE(encode_durable_page_into(frame, algorithm, std::span<uint8_t>(output).subspan(1, output.size() - 2),
                                             std::span<uint8_t>(scratch).subspan(1), &length)
                        .ok());
        EXPECT_EQ(output.front(), 0xA5);
        EXPECT_EQ(output.back(), 0xA5);
        std::vector<uint8_t> restored(frame.size());
        ASSERT_TRUE(decode_durable_page(output.data() + 1, length, restored.data(), restored.size()).ok());
        EXPECT_EQ(restored, frame);
        if (algorithm == compress_algo::kLz4 && lz4_available()) {
            EXPECT_LT(length, frame.size());
        }
        else {
            EXPECT_EQ(length, durable_page_bytes(frame.size()));
        }
    }
}

TEST(PageCompression, BoundedEncoderRawFallbackOverwritesPartialCompressedOutput)
{
    std::vector<uint8_t> frame(kPb);
    std::mt19937         random(918); // NOLINT(bugprone-random-generator-seed) repeatable incompressible input
    for (auto &byte : frame) {
        byte = static_cast<uint8_t>(random());
    }
    std::vector<uint8_t> output(durable_page_bytes(frame.size()));
    std::vector<uint8_t> scratch(durable_encode_scratch_bytes(compress_algo::kLz4));
    uint32_t             length = 0;
    ASSERT_TRUE(encode_durable_page_into(frame, compress_algo::kLz4, output, scratch, &length).ok());
    EXPECT_EQ(output[4], static_cast<uint8_t>(compress_algo::kNone));
    std::vector<uint8_t> legacy;
    encode_durable_page(frame.data(), frame.size(), compress_algo::kNone, &legacy);
    // The last six bytes are the time of each encoding, which no CRC covers.
    ASSERT_EQ(output.size(), legacy.size());
    EXPECT_TRUE(std::equal(output.begin(), output.end() - 6, legacy.begin()));
    EXPECT_EQ(length, output.size());
}

TEST(PageCompression, BoundedEncoderRejectsInsufficientWindowsBeforeMutation)
{
    const auto           frame = compressible_frame();
    std::vector<uint8_t> output(durable_page_bytes(frame.size()), 0xA5);
    std::vector<uint8_t> scratch(durable_encode_scratch_bytes(compress_algo::kLz4));
    uint32_t             length = 123;
    EXPECT_EQ(encode_durable_page_into(frame, compress_algo::kLz4, std::span<uint8_t>(output).first(output.size() - 1),
                                       scratch, &length)
                  .code(),
              Code::kResourceExhausted);
    EXPECT_EQ(length, 123U);
    EXPECT_TRUE(std::all_of(output.begin(), output.end(), [](auto byte) { return byte == 0xA5; }));
    if (!scratch.empty()) {
        EXPECT_EQ(encode_durable_page_into(frame, compress_algo::kLz4, output,
                                           std::span<uint8_t>(scratch).first(scratch.size() - 1), &length)
                      .code(),
                  Code::kResourceExhausted);
        EXPECT_EQ(length, 123U);
    }
}

TEST(PageCompression, DurablePageIsOneWriteFrameWithAClearTreeHeader)
{
    auto frame = compressible_frame();
    frame_set_summary(frame.data(), kPb,
                      {.live_kv                       = 40,
                       .live_key_bytes                = 240,
                       .live_value_bytes              = 800,
                       .live_logical_bytes            = 1040,
                       .reachable_leaf_pages          = 1,
                       .reachable_page_capacity_bytes = kPb,
                       .exact                         = true});
    for (const auto algorithm : {compress_algo::kNone, compress_algo::kLz4}) {
        std::vector<uint8_t> blob;
        encode_durable_page(frame.data(), kPb, algorithm, &blob);
        ASSERT_GT(blob.size(), kDurablePageOverhead + kFrameHeaderSize);
        // Magic, BtreePage type, no flags.
        EXPECT_EQ(blob[0], 0xC3);
        EXPECT_EQ(blob[1], 0xCA);
        EXPECT_EQ(blob[2], 2);
        EXPECT_EQ(blob[3], 0);
        EXPECT_EQ(frame_u16(blob.data(), 5), blob.size() - kDurablePageOverhead);
        EXPECT_EQ(frame_u16(blob.data(), 7), kFrameHeaderSize);
        EXPECT_EQ(frame_u16(blob.data(), 9), kPb - kFrameHeaderSize);
        // The Tree header is readable without decoding the body.
        EXPECT_TRUE(std::equal(frame.begin(), frame.begin() + kFrameHeaderSize, blob.begin() + kDurablePageHeader));
        EXPECT_EQ(frame_u64(blob.data() + kDurablePageHeader, fh::kSelfpage_id), 1U);
        EXPECT_EQ(durable_blob_raw_len(blob.data(), blob.size()), kPb);
        EXPECT_EQ(durable_blob_logical_len(blob.data(), blob.size()), blob.size());
        // Alignment padding after the footer does not change what is read.
        auto padded = blob;
        padded.insert(padded.end(), blob.begin(), blob.end());
        EXPECT_EQ(durable_blob_logical_len(padded.data(), padded.size()), blob.size());
        std::vector<uint8_t> back(kPb);
        DurablePageId        owner;
        ASSERT_TRUE(decode_durable_page(padded.data(), padded.size(), back.data(), kPb, &owner).ok());
        EXPECT_EQ(back, frame);
        const auto *clear_header = blob.data() + kDurablePageHeader;
        EXPECT_EQ(frame_page_type(clear_header), page_type::kLeafBase);
        const auto clear_summary = frame_summary(clear_header);
        EXPECT_TRUE(clear_summary.exact);
        EXPECT_EQ(clear_summary.live_kv, 40U);
        EXPECT_EQ(clear_summary.live_value_bytes, frame_summary(back.data()).live_value_bytes);
        EXPECT_EQ(owner, local_page_id(1));
        EXPECT_EQ(owner.high >> 56U, 0xFFU);
        EXPECT_EQ(durable_page_is_raw(blob), algorithm == compress_algo::kNone || !lz4_available());
    }
    EXPECT_EQ(durable_page_bytes(kPb), kPb + kDurablePageOverhead);
    EXPECT_EQ(durable_page_bytes(65536 - kDurablePageOverhead), 65536U);
}

TEST(PageCompression, OwnerIdMustNameThePageUnlessItIsAChunk)
{
    const auto           frame = compressible_frame();
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kNone, &blob);
    std::vector<uint8_t> back(kPb);
    auto                 other = blob;
    ASSERT_TRUE(set_durable_page_id(other, static_cast<uint32_t>(other.size()), local_page_id(2)));
    EXPECT_EQ(decode_durable_page(other.data(), other.size(), back.data(), kPb).code(), Code::kCorruption);
    std::span<const uint8_t> view;
    EXPECT_EQ(view_raw_durable_page(other, kPb, &view).code(), Code::kCorruption);
    // On a chunk the id is the ChunkId; its type byte must be the frame's type.
    const DurablePageId chunk{.high = (uint64_t{2} << 56U) | 7, .low = 9};
    ASSERT_TRUE(set_durable_page_id(other, static_cast<uint32_t>(other.size()), chunk));
    DurablePageId owner;
    ASSERT_TRUE(decode_durable_page(other.data(), other.size(), back.data(), kPb, &owner).ok());
    EXPECT_EQ(owner, chunk);
    EXPECT_EQ(back, frame);
    ASSERT_TRUE(
        set_durable_page_id(other, static_cast<uint32_t>(other.size()), {.high = uint64_t{3} << 56U, .low = 9}));
    EXPECT_EQ(decode_durable_page(other.data(), other.size(), back.data(), kPb).code(), Code::kCorruption);
    EXPECT_FALSE(set_durable_page_id(other, static_cast<uint32_t>(other.size() + 1), chunk));
}

TEST(PageCompression, PageLargerThanOneWriteFrameIsCutIntoFullFrames)
{
    EXPECT_EQ(durable_exceptional_page_bytes(5000), 8192U - kDurablePageOverhead);
    EXPECT_EQ(durable_exceptional_page_bytes(kDurablePagePayload + 1), 2 * kDurablePagePayload);
    EXPECT_EQ(durable_exceptional_page_bytes((2 * kDurablePagePayload) + 1), 4 * kDurablePagePayload);
    const auto           bytes = static_cast<uint32_t>(2 * kDurablePagePayload);
    std::vector<uint8_t> frame(bytes);
    LeafFrameBuilder     builder(frame.data(), bytes);
    const std::string    cell = encode_cell(1, OpKind::kPut, Slice(std::string(70000, 'v')));
    ASSERT_TRUE(builder.try_append_sorted("k", Slice(cell)));
    builder.finish(5);
    ASSERT_TRUE(frame_validate(frame.data(), bytes));
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), bytes, compress_algo::kLz4, &blob);
    ASSERT_EQ(blob.size(), 2U * 65536U);
    EXPECT_EQ(durable_page_bytes(bytes), blob.size());
    EXPECT_EQ(blob[4], 0);
    // The second frame has no clear part.
    EXPECT_EQ(frame_u16(blob.data() + 65536, 7), 0U);
    EXPECT_EQ(durable_blob_raw_len(blob.data(), blob.size()), bytes);
    EXPECT_EQ(durable_blob_logical_len(blob.data(), blob.size()), blob.size());
    EXPECT_FALSE(durable_page_is_raw(blob));
    std::vector<uint8_t> back(bytes);
    ASSERT_TRUE(decode_durable_page(blob.data(), blob.size(), back.data(), bytes).ok());
    EXPECT_EQ(back, frame);
    blob[65536 + kDurablePageHeader + 9] ^= 1;
    EXPECT_EQ(decode_durable_page(blob.data(), blob.size(), back.data(), bytes).code(), Code::kCorruption);
}

TEST(PageCompression, RawPageFinishedInPlaceMatchesTheEncoder)
{
    const auto           frame = compressible_frame();
    std::vector<uint8_t> output(8192, 0xA5);
    std::copy(frame.begin(), frame.end(), output.begin() + kDurablePageHeader);
    finish_raw_durable_page(output, kPb);
    std::vector<uint8_t> back(kPb);
    ASSERT_TRUE(decode_durable_page(output.data(), output.size(), back.data(), kPb).ok());
    EXPECT_EQ(back, frame);
    std::span<const uint8_t> view;
    ASSERT_TRUE(view_raw_durable_page(output, kPb, &view).ok());
    EXPECT_EQ(view.data(), output.data() + kDurablePageHeader);
    EXPECT_TRUE(std::all_of(output.begin() + static_cast<ptrdiff_t>(durable_page_bytes(kPb)), output.end(),
                            [](auto byte) { return byte == 0; }));
    // Apart from the write time the bytes equal the copying encoder's.
    std::vector<uint8_t> encoded;
    encode_durable_page(frame.data(), kPb, compress_algo::kNone, &encoded);
    EXPECT_TRUE(std::equal(encoded.begin(), encoded.begin() + 11, output.begin()));
    EXPECT_TRUE(std::equal(encoded.begin() + kDurablePageHeader, encoded.end() - kDurablePageFooter,
                           output.begin() + kDurablePageHeader));
}

// The same page three times in the shared vectors: stored as written, compressed
// here, and compressed by the Rust encoder. Each language reads all three; the
// Rust side is frame_group_test.rs.
TEST(PageCompression, ReadsTheCompressedPageEitherLanguageWrote)
{
    if (!lz4_available()) {
        GTEST_SKIP() << "LZ4 is not linked";
    }
    const auto frame = compressible_frame();
    for (const std::string name : {"tree-page-raw", "tree-page-lz4-cpp", "tree-page-lz4-rust"}) {
        const auto blob = shared_vector(name);
        ASSERT_FALSE(blob.empty()) << name;
        EXPECT_EQ(durable_page_is_raw(blob), name == "tree-page-raw") << name;
        EXPECT_EQ(durable_blob_raw_len(blob.data(), blob.size()), kPb) << name;
        std::vector<uint8_t> back(kPb);
        DurablePageId        owner;
        ASSERT_TRUE(decode_durable_page(blob.data(), blob.size(), back.data(), kPb, &owner).ok()) << name;
        EXPECT_EQ(back, frame) << name;
        EXPECT_EQ(owner, local_page_id(1)) << name;
    }
    // What this build writes for the page is what the vectors hold, up to the
    // time of the write in the last six bytes.
    std::vector<uint8_t> raw;
    encode_durable_page(frame.data(), kPb, compress_algo::kNone, &raw);
    const auto stored = shared_vector("tree-page-raw");
    ASSERT_EQ(raw.size(), stored.size());
    EXPECT_TRUE(std::equal(raw.begin(), raw.end() - 6, stored.begin()));
}

// Prints the two vectors this language writes for frame-vectors.txt; run with
// --gtest_also_run_disabled_tests.
TEST(PageCompression, DISABLED_PrintSharedPageVectors)
{
    const auto           frame = compressible_frame();
    std::vector<uint8_t> blob;
    encode_durable_page(frame.data(), kPb, compress_algo::kNone, &blob);
    printf("tree-page-raw %s\n", hex_of(blob).c_str());
    encode_durable_page(frame.data(), kPb, compress_algo::kLz4, &blob);
    printf("tree-page-lz4-cpp %s\n", hex_of(blob).c_str());
}
