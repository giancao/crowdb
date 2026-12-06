// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/captured_write_internal.h"
#include "snapshot/chunk_root_commit.h"

namespace crowdb::tree
{
uint64_t ChunkRootCommit::segment_end(const ChunkMappingSegmentRef *previous, uint64_t first) const noexcept
{
    if (previous == nullptr) {
        return UINT64_MAX;
    }
    if (first < previous->first_page) {
        return previous->first_page - 1;
    }
    // A segment keeps the range it had, so one whose entries did not change is
    // reused. The last segment has no upper end: page ids allocated since the
    // previous root fill it before a new segment starts. Without this every
    // commit that allocates a page would add a segment that never fills.
    return previous == &previous_->indexes.back() ? UINT64_MAX : previous->last_page;
}

bool ChunkRootCommit::unchanged(std::span<const DurableCapturedFrame *const> frames,
                                const ChunkMappingSegmentRef                &index) const
{
    if (!baseline_ || frames.size() != index.frame_count || frames.front()->page_id != index.first_page ||
        frames.back()->page_id != index.last_page) {
        return false;
    }
    for (const auto *frame : frames) {
        const auto old = baseline_->frames.find(frame->page_id);
        if (old == baseline_->frames.end() || !captured_write_detail::same_durable_frame(old->second, *frame)) {
            return false;
        }
        const auto &a = old->second.stored_overflow;
        const auto &b = frame->stored_overflow;
        if (a == b) {
            continue;
        }
        if (!a || !b || a->size() != b->size() ||
            !std::equal(a->begin(), a->end(), b->begin(),
                        [](const auto &x, const auto &y) { return x.head == y.head && x.bytes == y.bytes; })) {
            return false;
        }
    }
    return true;
}

Status ChunkRootCommit::reuse_index(const ChunkMappingSegmentRef          &index,
                                    std::shared_ptr<const ChunkPageBlock> *page_block)
{
    detail::ChunkStageId pin;
    detail::ChunkId      unused;
    auto                 status = ids_->next(PagePurpose::kPageIndex, &pin, &unused);
    return status.ok() ? pin_chunk_page_block(domain_, index.pack, pin, metadata_, page_block) : status;
}

// A segment that takes over from one of the previous root says which places
// that one listed and this root no longer lists: pages written elsewhere
// since, and pages that left the tree. The previous root's entries are in the
// baseline. Marks free storage, so they are only derived from a baseline that
// holds exactly what `previous` recorded; otherwise the segment says that its
// writer could not tell.
ChunkPageMarks ChunkRootCommit::replaced_places(const ChunkMappingSegmentRef *previous) const
{
    ChunkPageMarks marks;
    if (!previous_) {
        // `create` keeps the previous root and the baseline together or
        // neither. Only the first root of a tree has nothing before it.
        marks.known = root_.identity.root_generation == 1;
        return marks;
    }
    if (previous == nullptr) {
        return marks; // Takes over from nothing.
    }
    uint64_t listed = 0;
    uint64_t first  = 0;
    uint64_t last   = 0;
    for (auto old = baseline_->frames.lower_bound(previous->first_page);
         old != baseline_->frames.end() && old->first <= previous->last_page; ++old) {
        const auto &frame = old->second;
        if (listed == marks.places.size() || !frame.page_block ||
            frame.page_block->storage != PageBlockStorage::kChunkPack || !frame.page_block->chunk) {
            return {.known = false};
        }
        first = listed == 0 ? old->first : first;
        last  = old->first;
        ++listed;
        const auto &place = frame.page_block->chunk->pack;
        const auto  now   = pages_->frames.find(old->first);
        if (now != pages_->frames.end() && now->second.page_block && now->second.page_block->chunk &&
            now->second.page_block->chunk->pack.chunk == place.chunk &&
            now->second.page_block->chunk->pack.offset == place.offset) {
            continue;
        }
        marks.places[marks.count++] = {.chunk = place.chunk, .offset = place.offset, .length = place.length};
    }
    if (listed != previous->frame_count || first != previous->first_page || last != previous->last_page) {
        return {.known = false};
    }
    return marks;
}

Status ChunkRootCommit::write_index(std::span<const DurableCapturedFrame *const> frames,
                                    const ChunkMappingSegmentRef                *previous,
                                    std::shared_ptr<const ChunkPageBlock>       *page_block)
{
    ChunkMetadataBytes bytes{detail::ReservationAllocator<uint8_t>(window_)};
    auto               status =
        encode_chunk_mapping_segment(root_.identity, root_.indexes.size(), frames, replaced_places(previous), &bytes);
    if (!status.ok()) {
        return status;
    }
    detail::ChunkStageId id;
    detail::ChunkId      chunk;
    status = ids_->next(PagePurpose::kPageIndex, &id, &chunk);
    if (!status.ok()) {
        return status;
    }
    std::shared_ptr<ChunkPageBlock> written;
    status = prepare_chunk_page_block(domain_, id, chunk, static_cast<uint32_t>(bytes.size()), PagePurpose::kPageIndex,
                                      metadata_, &written);
    if (status.ok()) {
        status = write_chunk_page_block(*written, bytes, window_);
    }
    if (status.ok()) {
        *page_block = std::move(written);
    }
    return status;
}
} // namespace crowdb::tree
