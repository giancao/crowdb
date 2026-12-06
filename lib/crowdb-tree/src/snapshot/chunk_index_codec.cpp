// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_bound.h"
#include "snapshot/chunk_root_codec_internal.h"

#include <algorithm>

namespace crowdb::tree
{
namespace
{
bool valid_frame(const ChunkPageEntry &frame)
{
    if (frame.page_id == kInvalidPageId || frame.frame_bytes < kFrameHeaderSize + kFrameTrailerSize ||
        frame.logical_bytes == 0 || frame.logical_bytes > frame.pack.length ||
        !chunk_codec::valid_pack(frame.pack, PagePurpose::kBtreePage)) {
        return false;
    }
    if (frame.type == page_type::kOverflowFrame) {
        return frame.stored_reference_words.empty() && frame.overflow_bytes != 0 &&
               frame.overflow_bytes <= frame.frame_bytes - kFrameHeaderSize - kFrameTrailerSize &&
               frame.next_overflow != frame.page_id;
    }
    return (frame.type == page_type::kLeafBase || frame.type == page_type::kInnerBase) &&
           frame.next_overflow == kInvalidPageId && frame.overflow_bytes == 0 &&
           (frame.type != page_type::kInnerBase || frame.stored_reference_words.empty());
}

// A mark names a page frame of a page chunk.
bool valid_mark(const ChunkPageMark &mark)
{
    return detail::chunk_purpose(mark.chunk) == PagePurpose::kBtreePage && mark.length != 0 &&
           mark.length <= detail::kMaxChunkPackBytes && mark.offset % detail::kChunkBitmapUnitBytes == 0 &&
           mark.offset <= UINT64_MAX - detail::chunk_framed_length(mark.length, PagePurpose::kBtreePage);
}

// The mark count and flag of a verified segment: within the limit, no mark
// when the writer could not tell, and the marks fit before the entries.
bool valid_marks_header(std::span<const uint8_t> bytes)
{
    using namespace chunk_codec;
    const auto count = word(bytes, 6);
    const auto flags = word(bytes, 7);
    return count <= kChunkMappingSegmentEntryLimit && (flags == 0 || (flags == kIndexMarksUnknown && count == 0)) &&
           bytes.size() >= kChunkMappingSegmentHeaderBytes + (count * kChunkPageMarkBytes) + 4;
}

Status frame_size(const DurableCapturedFrame &frame, const ChunkRootIdentity &identity, size_t *bytes)
{
    if (!frame.page_block || frame.page_block->storage != PageBlockStorage::kChunkPack ||
        !frame.page_block->reloadable() || frame.page_block->chunk->domain->tree != identity.tree ||
        (frame.type == page_type::kLeafBase && !frame.stored_overflow)) {
        return Status::invalid_argument("Chunk index needs owned same-tree pack references");
    }
    const auto refs = frame.stored_overflow ? frame.stored_overflow->size() : 0;
    if (refs > kChunkPageEntryReferenceLimit || (frame.type != page_type::kLeafBase && refs != 0)) {
        return Status::resource_exhausted("Chunk index stored-reference bound exceeded");
    }
    ChunkPageEntry geometry{.page_id                = frame.page_id,
                            .type                   = frame.type,
                            .frame_bytes            = frame.frame_bytes,
                            .logical_bytes          = frame.logical_bytes,
                            .next_overflow          = frame.next_overflow,
                            .overflow_bytes         = frame.overflow_bytes,
                            .pack                   = frame.page_block->chunk->pack,
                            .stored_reference_words = {}};
    if (!valid_frame(geometry)) {
        return Status::invalid_argument("Chunk index frame geometry is invalid");
    }
    if (frame.stored_overflow) {
        for (const auto &ref : *frame.stored_overflow) {
            if (ref.head == kInvalidPageId || ref.head >= identity.next_page_id || ref.bytes == 0) {
                return Status::invalid_argument("Chunk index overflow reference is invalid");
            }
        }
    }
    *bytes = kChunkPageEntryBytes + (refs * 16);
    return Status::Ok();
}
} // namespace

Status encode_chunk_mapping_segment(const ChunkRootIdentity &identity, uint64_t ordinal,
                                    std::span<const DurableCapturedFrame *const> frames, const ChunkPageMarks &marks,
                                    ChunkMetadataBytes *out)
try {
    using namespace chunk_codec;
    if (out == nullptr || !out->empty() || identity.tree == 0 || identity.root_generation == 0 || frames.empty() ||
        frames.size() > kChunkMappingSegmentEntryLimit || marks.count > marks.places.size() ||
        (!marks.known && marks.count != 0) || !std::ranges::all_of(marks.span(), valid_mark)) {
        return Status::invalid_argument();
    }
    const size_t marks_bytes = marks.count * kChunkPageMarkBytes;
    size_t       size        = kChunkMappingSegmentHeaderBytes + marks_bytes + 4;
    uint64_t     previous    = 0;
    for (size_t i = 0; i < frames.size(); ++i) {
        if (frames[i] == nullptr || frames[i]->page_id >= identity.next_page_id ||
            (i != 0 && frames[i]->page_id <= previous)) {
            return Status::invalid_argument("Chunk index page identities must be ordered");
        }
        size_t bytes  = 0;
        auto   status = frame_size(*frames[i], identity, &bytes);
        if (!status.ok()) {
            return status;
        }
        size += bytes;
        previous = frames[i]->page_id;
    }
    out->resize(size);
    auto           bytes = std::span(*out);
    const uint64_t header[]{kIndexMagic, kIndexFormat,  identity.tree, identity.root_generation,
                            ordinal,     frames.size(), marks.count,   marks.known ? 0U : kIndexMarksUnknown};
    for (size_t i = 0; i < std::size(header); ++i) {
        put(bytes, i, header[i]);
    }
    size_t offset = kChunkMappingSegmentHeaderBytes;
    for (const auto &mark : marks.span()) {
        const uint64_t words[]{mark.chunk.high, mark.chunk.low, mark.offset, mark.length};
        for (size_t i = 0; i < std::size(words); ++i) {
            put(bytes.subspan(offset, kChunkPageMarkBytes), i, words[i]);
        }
        offset += kChunkPageMarkBytes;
    }
    for (const auto *frame : frames) {
        auto           record = bytes.subspan(offset, kChunkPageEntryBytes);
        const uint64_t words[]{frame->page_id,       static_cast<uint32_t>(frame->type),
                               frame->frame_bytes,   frame->logical_bytes,
                               frame->next_overflow, frame->overflow_bytes};
        for (size_t i = 0; i < std::size(words); ++i) {
            put(record, i, words[i]);
        }
        pack(record.subspan(48), frame->page_block->chunk->pack);
        const auto refs = frame->stored_overflow ? frame->stored_overflow->size() : 0;
        put(record, 15, refs);
        offset += kChunkPageEntryBytes;
        if (frame->stored_overflow) {
            for (const auto &ref : *frame->stored_overflow) {
                put(bytes.subspan(offset, 16), 0, ref.head);
                put(bytes.subspan(offset, 16), 1, ref.bytes);
                offset += 16;
            }
        }
    }
    seal(bytes);
    return Status::Ok();
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}

Status decode_chunk_mapping_segment_header(std::span<const uint8_t> bytes, const ChunkRootIdentity &identity,
                                           uint64_t ordinal, uint64_t *count, size_t *offset)
{
    using namespace chunk_codec;
    if (count == nullptr || offset == nullptr) {
        return Status::invalid_argument();
    }
    if (bytes.size() > kChunkMappingSegmentWindowBytes || !verified(bytes, kChunkMappingSegmentHeaderBytes) ||
        word(bytes, 0) != kIndexMagic || word(bytes, 1) != kIndexFormat || word(bytes, 2) != identity.tree ||
        word(bytes, 3) == 0 || word(bytes, 3) > identity.root_generation ||
        (word(bytes, 3) == identity.root_generation && word(bytes, 4) != ordinal) || word(bytes, 5) == 0 ||
        word(bytes, 5) > kChunkMappingSegmentEntryLimit || !valid_marks_header(bytes)) {
        return Status::corruption("Chunk index checksum, format or identity mismatch");
    }
    *count  = word(bytes, 5);
    *offset = kChunkMappingSegmentHeaderBytes + (word(bytes, 6) * kChunkPageMarkBytes);
    return Status::Ok();
}

Status decode_chunk_page_marks(std::span<const uint8_t> bytes, uint64_t *generation, ChunkPageMarks *out)
{
    using namespace chunk_codec;
    if (generation == nullptr || out == nullptr) {
        return Status::invalid_argument();
    }
    if (bytes.size() > kChunkMappingSegmentWindowBytes || !verified(bytes, kChunkMappingSegmentHeaderBytes) ||
        word(bytes, 0) != kIndexMagic || word(bytes, 1) != kIndexFormat || word(bytes, 3) == 0 ||
        !valid_marks_header(bytes)) {
        return Status::corruption("Chunk index marks are malformed");
    }
    ChunkPageMarks marks;
    marks.known = word(bytes, 7) == 0;
    marks.count = word(bytes, 6);
    for (size_t index = 0; index < marks.count; ++index) {
        const auto record =
            bytes.subspan(kChunkMappingSegmentHeaderBytes + (index * kChunkPageMarkBytes), kChunkPageMarkBytes);
        if (word(record, 3) > UINT32_MAX) {
            return Status::corruption("Chunk index mark exceeds its encoded width");
        }
        marks.places[index] = {
            .chunk  = {word(record, 0), word(record, 1)},
            .offset = word(record, 2),
            .length = static_cast<uint32_t>(word(record, 3))
        };
        if (!valid_mark(marks.places[index])) {
            return Status::corruption("Chunk index mark is invalid");
        }
    }
    *generation = word(bytes, 3);
    *out        = marks;
    return Status::Ok();
}

Status decode_chunk_page_entry(std::span<const uint8_t> bytes, size_t *offset, ChunkPageEntry *out)
{
    using namespace chunk_codec;
    if (offset == nullptr || out == nullptr || *offset < kChunkMappingSegmentHeaderBytes || *offset > bytes.size()) {
        return Status::invalid_argument();
    }
    if (bytes.size() - *offset < kChunkPageEntryBytes + 4) {
        return Status::corruption("Chunk index record is truncated");
    }
    const auto record = bytes.subspan(*offset, kChunkPageEntryBytes);
    if (word(record, 1) > UINT8_MAX || word(record, 2) > UINT32_MAX || word(record, 3) > UINT32_MAX ||
        word(record, 5) > UINT32_MAX || word(record, 15) > kChunkPageEntryReferenceLimit ||
        !unpack(record.subspan(48), PagePurpose::kBtreePage, &out->pack)) {
        return Status::corruption("Chunk index frame fields exceed their encoded widths");
    }
    const auto reference_bytes = word(record, 15) * 16;
    if (reference_bytes > bytes.size() - *offset - kChunkPageEntryBytes - 4) {
        return Status::corruption("Chunk index stored references are truncated");
    }
    out->page_id                = word(record, 0);
    out->type                   = static_cast<page_type>(word(record, 1));
    out->frame_bytes            = static_cast<uint32_t>(word(record, 2));
    out->logical_bytes          = static_cast<uint32_t>(word(record, 3));
    out->next_overflow          = word(record, 4);
    out->overflow_bytes         = static_cast<uint32_t>(word(record, 5));
    out->stored_reference_words = bytes.subspan(*offset + kChunkPageEntryBytes, reference_bytes);
    if (!valid_frame(*out)) {
        return Status::corruption("Chunk index frame geometry is invalid");
    }
    for (size_t i = 0; i < reference_bytes; i += 16) {
        const auto ref = out->stored_reference_words.subspan(i, 16);
        if (word(ref, 0) == kInvalidPageId || word(ref, 1) == 0) {
            return Status::corruption("Chunk index stored reference is invalid");
        }
    }
    *offset += kChunkPageEntryBytes + reference_bytes;
    return Status::Ok();
}
} // namespace crowdb::tree
