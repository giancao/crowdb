// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_page_block.h"
#include "page_store/chunk/chunk_runtime_ids.h"
#include "page_store/chunk/page_chunk_store.h"
#include "snapshot/chunk_root_codec_internal.h"

namespace crowdb::tree
{
namespace
{
ChunkRootIdentity test_identity()
{
    return {.tree              = 19,
            .root_generation   = 7,
            .owner_epoch       = 1,
            .snapshot_sequence = 4,
            .page_generation   = 3,
            .coverage          = 15,
            .gc_floor          = 8,
            .root_page_id      = 0,
            .next_page_id      = 10,
            .wal_replay_offset = 4096,
            .commit_time_ms    = 1'700'000'000'123};
}

detail::ChunkFixedPackRef test_index_pack(uint32_t bytes)
{
    return {
        .stage    = {.owner_epoch = 1, .operation_high = 2, .operation_low = 3},
        .chunk    = {uint64_t{3} << 56U, 9},
        .offset   = 0,
        .length   = bytes,
        .checksum = 17,
        .purpose  = PagePurpose::kPageIndex
    };
}
} // namespace

TEST(ChunkRootCodec, RoundTripKeepsRootSequenceAndWalDistinctFromPageGeneration)
{
    test_read::LoadCredits credits;
    ChunkRootManifest      root(credits.credits.reservation());
    root.identity    = test_identity();
    root.frame_count = 2;
    root.indexes.push_back({.first_page = 0, .last_page = 9, .frame_count = 2, .pack = test_index_pack(512)});
    ChunkMetadataBytes bytes{detail::ReservationAllocator<uint8_t>(credits.credits.reservation())};
    ASSERT_TRUE(encode_chunk_root(root, &bytes).ok());
    EXPECT_EQ(chunk_codec::word(bytes, 1), 1U);
    ChunkRootManifest decoded(credits.credits.reservation());
    ASSERT_TRUE(decode_chunk_root(bytes, 19, 7, &decoded).ok());
    EXPECT_EQ(decoded.identity.root_generation, 7U);
    EXPECT_EQ(decoded.identity.snapshot_sequence, 4U);
    EXPECT_EQ(decoded.identity.page_generation, 3U);
    EXPECT_EQ(decoded.identity.coverage, 15U);
    EXPECT_EQ(decoded.identity.wal_replay_offset, 4096U);
    EXPECT_EQ(decoded.identity.commit_time_ms, 1'700'000'000'123U);
    EXPECT_EQ(decoded.indexes.size(), 1U);
    // The commit time is readable without decoding the directory, but only
    // from a manifest of this format whose checksum verifies.
    uint64_t commit_time = 0;
    ASSERT_TRUE(chunk_root_commit_time(bytes, &commit_time));
    EXPECT_EQ(commit_time, 1'700'000'000'123U);
    EXPECT_FALSE(chunk_root_commit_time(std::span(bytes).first(bytes.size() - 1), &commit_time));
    EXPECT_FALSE(chunk_root_commit_time(bytes, nullptr));
    {
        auto damaged = bytes;
        damaged[kChunkRootHeaderBytes - 1] ^= 1;
        EXPECT_FALSE(chunk_root_commit_time(damaged, &commit_time));
        damaged = bytes;
        chunk_codec::put(damaged, 1, 6);
        chunk_codec::seal(damaged);
        EXPECT_FALSE(chunk_root_commit_time(damaged, &commit_time));
        ChunkRootManifest wrong_format(credits.credits.reservation());
        EXPECT_EQ(decode_chunk_root(damaged, 19, 7, &wrong_format).code(), Code::kCorruption);
        // So are the writer's epoch and the coverage, under the same rule.
        uint64_t epoch    = 0;
        uint64_t coverage = 0;
        EXPECT_FALSE(chunk_root_frontier(damaged, &epoch, &coverage));
        ASSERT_TRUE(chunk_root_frontier(bytes, &epoch, &coverage));
        EXPECT_EQ(epoch, decoded.identity.owner_epoch);
        EXPECT_EQ(coverage, 15U);
        EXPECT_FALSE(chunk_root_frontier(bytes, nullptr, &coverage));
    }
    ChunkRootManifest wrong_root(credits.credits.reservation());
    EXPECT_EQ(decode_chunk_root(bytes, 19, 8, &wrong_root).code(), Code::kCorruption);
    chunk_codec::put(bytes, 13, UINT64_MAX);
    chunk_codec::seal(bytes);
    EXPECT_EQ(decode_chunk_root(bytes, 19, 7, &wrong_root).code(), Code::kCorruption);
}

TEST(ChunkRootCodec, IndexValidatesExactNamespaceAndRejectsOversizedPackFields)
{
    test_chunk::TestPageChunkStore  test;
    std::shared_ptr<ChunkPageBlock> pack;
    ASSERT_TRUE(test.prepare(8192, &pack).ok());
    auto page_block           = detail::reserved_shared<PageBlockRef>(test.credits.credits.reservation());
    page_block->page_store_id = 17;
    page_block->length        = 8192;
    page_block->owner         = pack;
    page_block->chunk         = pack;
    page_block->storage       = PageBlockStorage::kChunkPack;
    auto refs                 = detail::reserved_shared<StoredOverflowReferences>(
        test.credits.credits.reservation(),
        detail::ReservationAllocator<StoredOverflowReference>(test.credits.credits.reservation()));
    refs->push_back({.head = 4, .bytes = 123});
    DurableCapturedFrame        frame{.page_id         = 0,
                                      .type            = page_type::kLeafBase,
                                      .frame_bytes     = 4096,
                                      .logical_bytes   = 4132,
                                      .next_overflow   = kInvalidPageId,
                                      .overflow_bytes  = 0,
                                      .page_block      = page_block,
                                      .stored_overflow = refs,
                                      .summary         = {}};
    const DurableCapturedFrame *frames[]{&frame};
    ChunkMetadataBytes          bytes{detail::ReservationAllocator<uint8_t>(test.credits.credits.reservation())};
    ASSERT_TRUE(encode_chunk_mapping_segment(test_identity(), 2, frames, {}, &bytes).ok());
    uint64_t count  = 0;
    size_t   offset = 0;
    EXPECT_EQ(decode_chunk_mapping_segment_header(bytes, test_identity(), 3, &count, &offset).code(),
              Code::kCorruption);
    ASSERT_TRUE(decode_chunk_mapping_segment_header(bytes, test_identity(), 2, &count, &offset).ok());
    ASSERT_EQ(count, 1U);
    ChunkPageEntry parsed;
    ASSERT_TRUE(decode_chunk_page_entry(bytes, &offset, &parsed).ok());
    EXPECT_EQ(parsed.page_id, 0U);
    EXPECT_EQ(parsed.stored_reference_words.size(), 16U);
    EXPECT_EQ(offset + 4, bytes.size());
    chunk_codec::put(std::span(bytes).subspan(kChunkMappingSegmentHeaderBytes), 12, uint64_t{1} << 32U);
    chunk_codec::seal(bytes);
    ASSERT_TRUE(decode_chunk_mapping_segment_header(bytes, test_identity(), 2, &count, &offset).ok());
    EXPECT_EQ(decode_chunk_page_entry(bytes, &offset, &parsed).code(), Code::kCorruption);
}

TEST(ChunkRootCodec, AMappingSegmentCarriesTheMarksOfTheSegmentItTookOverFrom)
{
    test_chunk::TestPageChunkStore  test;
    std::shared_ptr<ChunkPageBlock> pack;
    ASSERT_TRUE(test.prepare(8192, &pack).ok());
    auto page_block           = detail::reserved_shared<PageBlockRef>(test.credits.credits.reservation());
    page_block->page_store_id = 17;
    page_block->length        = 8192;
    page_block->owner         = pack;
    page_block->chunk         = pack;
    page_block->storage       = PageBlockStorage::kChunkPack;
    auto refs                 = detail::reserved_shared<StoredOverflowReferences>(
        test.credits.credits.reservation(),
        detail::ReservationAllocator<StoredOverflowReference>(test.credits.credits.reservation()));
    DurableCapturedFrame        frame{.page_id         = 0,
                                      .type            = page_type::kLeafBase,
                                      .frame_bytes     = 4096,
                                      .logical_bytes   = 4132,
                                      .next_overflow   = kInvalidPageId,
                                      .overflow_bytes  = 0,
                                      .page_block      = page_block,
                                      .stored_overflow = refs,
                                      .summary         = {}};
    const DurableCapturedFrame *frames[]{&frame};
    const auto                  budget = test.credits.credits.reservation();
    const auto                  encode = [&](const ChunkPageMarks &marks, ChunkMetadataBytes *out) {
        return encode_chunk_mapping_segment(test_identity(), 2, frames, marks, out);
    };
    const detail::ChunkId page_chunk(uint64_t{2} << 56U, 77);
    ChunkPageMarks        marks;
    marks.places[marks.count++] = {.chunk = page_chunk, .offset = 0, .length = 8192};
    marks.places[marks.count++] = {.chunk = page_chunk, .offset = 3 * 4096, .length = 100};
    ChunkMetadataBytes bytes{detail::ReservationAllocator<uint8_t>(budget)};
    ASSERT_TRUE(encode(marks, &bytes).ok());

    // The entries follow the marks and decode as before.
    uint64_t count  = 0;
    size_t   offset = 0;
    ASSERT_TRUE(decode_chunk_mapping_segment_header(bytes, test_identity(), 2, &count, &offset).ok());
    EXPECT_EQ(offset, kChunkMappingSegmentHeaderBytes + (2 * kChunkPageMarkBytes));
    ChunkPageEntry parsed;
    ASSERT_TRUE(decode_chunk_page_entry(bytes, &offset, &parsed).ok());
    EXPECT_EQ(parsed.page_id, 0U);
    EXPECT_EQ(offset + 4, bytes.size());
    ChunkPageMarks decoded;
    uint64_t       written_by = 0;
    ASSERT_TRUE(decode_chunk_page_marks(bytes, &written_by, &decoded).ok());
    EXPECT_EQ(written_by, test_identity().root_generation);
    EXPECT_TRUE(decoded.known);
    ASSERT_EQ(decoded.count, 2U);
    EXPECT_EQ(decoded.places[0], marks.places[0]);
    EXPECT_EQ(decoded.places[1], marks.places[1]);

    // A segment that takes over from nothing lists no place; one whose writer
    // did not have the older entries says that it could not tell.
    ChunkMetadataBytes none{detail::ReservationAllocator<uint8_t>(budget)};
    ASSERT_TRUE(encode({}, &none).ok());
    ASSERT_TRUE(decode_chunk_page_marks(none, &written_by, &decoded).ok());
    EXPECT_TRUE(decoded.known);
    EXPECT_EQ(decoded.count, 0U);
    ChunkMetadataBytes unknown{detail::ReservationAllocator<uint8_t>(budget)};
    ASSERT_TRUE(encode({.known = false}, &unknown).ok());
    ASSERT_TRUE(decode_chunk_page_marks(unknown, &written_by, &decoded).ok());
    EXPECT_FALSE(decoded.known);
    EXPECT_EQ(decoded.count, 0U);

    // What the encoder refuses: places without knowing, a place outside a
    // page chunk, off a bitmap unit, or without a length.
    ChunkMetadataBytes refused{detail::ReservationAllocator<uint8_t>(budget)};
    auto               bad = marks;
    bad.known              = false;
    EXPECT_EQ(encode(bad, &refused).code(), Code::kInvalidArgument);
    bad                 = marks;
    bad.places[0].chunk = detail::ChunkId(uint64_t{3} << 56U, 77);
    EXPECT_EQ(encode(bad, &refused).code(), Code::kInvalidArgument);
    bad                  = marks;
    bad.places[1].offset = 100;
    EXPECT_EQ(encode(bad, &refused).code(), Code::kInvalidArgument);
    bad                  = marks;
    bad.places[0].length = 0;
    EXPECT_EQ(encode(bad, &refused).code(), Code::kInvalidArgument);
    EXPECT_TRUE(refused.empty());

    // What the decoder refuses: more marks than a segment may hold, the flag
    // together with places, a place off a unit, and the older format.
    const auto damage = [&](size_t word, uint64_t value) {
        auto damaged = bytes;
        chunk_codec::put(damaged, word, value);
        chunk_codec::seal(damaged);
        return damaged;
    };
    for (const auto &damaged : {damage(6, kChunkMappingSegmentEntryLimit + 1), damage(7, 1), damage(1, 1),
                                damage((kChunkMappingSegmentHeaderBytes / 8) + 2, 100)}) {
        EXPECT_EQ(decode_chunk_page_marks(damaged, &written_by, &decoded).code(), Code::kCorruption);
    }
    EXPECT_EQ(decode_chunk_mapping_segment_header(damage(1, 1), test_identity(), 2, &count, &offset).code(),
              Code::kCorruption);
    EXPECT_EQ(decode_chunk_mapping_segment_header(damage(7, 1), test_identity(), 2, &count, &offset).code(),
              Code::kCorruption);
}

TEST(ChunkRuntimeIds, PurposeAndCounterShareOneNamespaceWithoutReusingOperations)
{
    detail::ChunkRuntimeIds ids(7, 23, uint64_t{45} << 32U);
    detail::ChunkStageId    first;
    detail::ChunkStageId    second;
    detail::ChunkId         a;
    detail::ChunkId         b;
    ASSERT_TRUE(ids.next(PagePurpose::kBtreePage, &first, &a).ok());
    ASSERT_TRUE(ids.next(PagePurpose::kPageIndex, &second, &b).ok());
    EXPECT_NE(first, second);
    EXPECT_EQ(first.owner_epoch, 7U);
    EXPECT_EQ(detail::chunk_purpose(a), PagePurpose::kBtreePage);
    EXPECT_EQ(detail::chunk_purpose(b), PagePurpose::kPageIndex);
    EXPECT_NE(a.low, b.low);
}

TEST(PageChunkStore, UnsupportedCatalogDoesNotExposeAnIndependentAddressSpace)
{
    test_read::LoadCredits credits;
    auto                   catalog   = std::make_shared<detail::RootCatalog>();
    auto                   transport = std::make_shared<detail::MemoryChunkTransport>();
    detail::PageChunkStore store({.tree = 19, .owner_epoch = 1}, catalog, transport, credits.credits.reservation());
    EXPECT_FALSE(store.supported());
    std::shared_ptr<const PageChunkStoreDomain> domain;
    EXPECT_EQ(store.make_domain(17, credits.credits.reservation(), &domain).code(), Code::kNotSupported);
    EXPECT_FALSE(domain);
    EXPECT_EQ(store.sync().code(), Code::kNotSupported);
    EXPECT_EQ(store.write_at(0, nullptr, 0).code(), Code::kNotSupported);
    EXPECT_EQ(store.read_at(0, nullptr, 0).code(), Code::kNotSupported);
}

TEST(ChunkStageCodec, OwnedEncodingAndDecodingRetainTheCallerAllocator)
{
    test_read::LoadCredits credits;
    using Record = detail::ChunkStageRecord;
    Record record{
        .tree_id             = 19,
        .id                  = {.owner_epoch = 1, .operation_high = 2, .operation_low = 3},
        .revision            = 3,
        .chunk_high          = uint64_t{2}
                           << 56U,
        .chunk_low           = 1,
        .capacity            = 4096,
        .manifest_generation = 0,
        .purpose             = 2,
        .state               = detail::ChunkStageState::Reloadable,
        .packs = decltype(Record::packs)(MetadataAllocator<detail::ChunkStagePack>(credits.credits.reservation()))
    };
    record.packs.push_back({.offset = 0, .length = 32, .checksum = 9});
    auto decoded = record;
    decoded.packs.clear();
    decoded.packs.shrink_to_fit();
    const auto before = credits.credits.reservation()->available();
    {
        detail::ChunkStageBytes bytes{MetadataAllocator<uint8_t>(credits.credits.reservation())};
        ASSERT_TRUE(detail::encode_stage_record_owned(record, &bytes).ok());
        ASSERT_TRUE(detail::decode_stage_record(bytes, &decoded).ok());
        EXPECT_EQ(decoded.packs.get_allocator().owner(), credits.credits.reservation());
        EXPECT_EQ(decoded, record);
        EXPECT_EQ(before - credits.credits.reservation()->available(),
                  bytes.capacity() + (decoded.packs.capacity() * sizeof(detail::ChunkStagePack)));
    }
    decoded.packs.clear();
    decoded.packs.shrink_to_fit();
    EXPECT_EQ(credits.credits.reservation()->available(), before);
}
} // namespace crowdb::tree
