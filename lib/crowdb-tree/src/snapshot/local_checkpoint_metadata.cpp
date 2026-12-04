// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-common/crc32c.h"
#include "crowdb-tree/maptable/mapping_slot.h"
#include "maptable/durable_page_internal.h"
#include "snapshot/index_summary_codec.h"
#include "snapshot/local_checkpoint_internal.h"

#include <algorithm>

namespace crowdb::tree
{
Status LocalCheckpointOperation::State::pack_frame(const DurableCapturedFrame &frame, uint64_t *word)
{
    const auto &domain     = registry->ledger_->limits();
    const auto &page_block = frame.page_block;
    if (!page_block || page_block->storage != PageBlockStorage::kDurableBlob || !page_block->reloadable() ||
        page_block->page_store_id != domain.page_store_id || page_block->generation != domain.generation ||
        page_block->address < domain.region_begin || page_block->address % iu != 0 || page_block->length % iu != 0 ||
        page_block->address > UINT64_MAX - page_block->length || page_block->address / iu > slot_word::kMaxIuIndex ||
        page_block->length / iu > slot_word::kMaxIuCount || frame.logical_bytes == 0 ||
        frame.logical_bytes > page_block->length || frame.page_id >= image->pages->next_page_id) {
        return Status::corruption();
    }
    if (frame.type == page_type::kLeafBase) {
        ++image->root.leaf_count;
    }
    else if (frame.type == page_type::kInnerBase) {
        ++image->root.inner_count;
    }
    else if (frame.type != page_type::kOverflowFrame || frame.page_id == image->pages->root_page_id) {
        return Status::corruption();
    }
    *word = slot_word::pack_unloaded(page_block->address / iu, static_cast<uint32_t>(page_block->length / iu));
    return Status::Ok();
}

void LocalCheckpointOperation::State::segment()
{
    if (position == image->pages->frames.end()) {
        finish_segments();
        return;
    }
    if (directory.size() == limits.max_segments) {
        finish(Status::resource_exhausted());
        return;
    }
    const auto index = position->first / kMappingSegmentSize;
    if (index >= kMaxMappingSegments) {
        finish(Status::invalid_argument());
        return;
    }
    if (previous && image->pages->frames.same_segment(previous->pages->frames, index)) {
        const auto &segments = previous->metadata->segments;
        const auto  found =
            std::lower_bound(segments.begin(), segments.end(), index,
                             [](const auto &segment, uint64_t number) { return segment.first.seg_idx < number; });
        if (found != segments.end() && found->first.seg_idx == index &&
            !limits.exclusion.overlaps(found->second.address, found->second.length)) {
            const auto [leaves, inners] = image->pages->frames.primary_counts(index);
            image->root.leaf_count += leaves;
            image->root.inner_count += inners;
            directory.push_back(found->first);
            image->metadata->segments.push_back(*found);
            position = image->pages->frames.lower_bound((index + 1) * kMappingSegmentSize);
            stage    = Stage::Segment;
            wake();
            return;
        }
    }
    words.fill(0);
    auto     old  = previous ? previous->pages->frames.lower_bound(index * kMappingSegmentSize)
                             : CapturedDurablePages::Frames::const_iterator{};
    bool     same = previous != nullptr;
    uint32_t live = 0;
    while (position != image->pages->frames.end() && position->first / kMappingSegmentSize == index) {
        const auto &[pid, frame] = *position;
        auto status =
            pid == frame.page_id ? pack_frame(frame, &words[pid % kMappingSegmentSize]) : Status::corruption();
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        if (same) {
            same = old != previous->pages->frames.end() && old->first == pid && old->second.page_block &&
                   words[pid % kMappingSegmentSize] ==
                       slot_word::pack_unloaded(old->second.page_block->address / iu,
                                                static_cast<uint32_t>(old->second.page_block->length / iu));
            if (same) {
                ++old;
            }
        }
        ++live;
        ++position;
    }
    if (same && (old == previous->pages->frames.end() || old->first / kMappingSegmentSize != index)) {
        const auto &segments = previous->metadata->segments;
        const auto  found =
            std::lower_bound(segments.begin(), segments.end(), index,
                             [](const auto &segment, uint64_t pid) { return segment.first.seg_idx < pid; });
        if (found != segments.end() && found->first.seg_idx == index &&
            !limits.exclusion.overlaps(found->second.address, found->second.length)) {
            directory.push_back(found->first);
            image->metadata->segments.push_back(*found);
            stage = Stage::Segment;
            wake();
            return;
        }
    }
    reused_segments = false;
    const MappingSegmentImageHeader header{.seg_idx    = static_cast<uint32_t>(index),
                                           .generation = image->root.snapshot_seq,
                                           .slot_count = kMappingSegmentSize,
                                           .live_count = live};
    segment_entry = {.seg_idx    = header.seg_idx,
                     .generation = header.generation,
                     .image_len  = static_cast<uint32_t>(segment_image_encoded_size(header.slot_count))};
    // The image is encoded at its place inside its write frame.
    const auto content = window->bytes.subspan(crowdb::protocol::kFrameHeaderBytes, segment_entry.image_len);
    auto       status  = snapshot::encode_segment_into(header, words, content, &segment_entry.image_crc);
    if (!status.ok()) {
        finish(std::move(status));
        return;
    }
    const auto framed = snapshot::write_metadata_frame(
        content, snapshot::metadata_frame_id(snapshot::MetadataKind::kSegment, header.seg_idx), window->bytes);
    std::ranges::fill(window->bytes.subspan(framed, segment_bytes - framed), uint8_t{0});
    reserve(segment_bytes, Stage::SegmentReserved);
}

void LocalCheckpointOperation::State::finish_segments()
{
    image->root.root_summary   = image->pages->root_summary;
    const bool reuse_summaries = previous && image->pages->index_summaries.same(previous->pages->index_summaries) &&
                                 !limits.exclusion.overlaps(previous->summaries.address, previous->summaries.length);
    if (reuse_summaries) {
        image->summaries           = previous->summaries;
        image->root.summaries_addr = previous->root.summaries_addr;
        image->root.summaries_len  = previous->root.summaries_len;
        image->root.summaries_crc  = previous->root.summaries_crc;
    }
    if (previous && reused_segments && directory.size() == previous->metadata->segments.size() &&
        snapshot::DirectoryEncoder(directory).logical_bytes() == previous->root.segdir_len &&
        !limits.exclusion.overlaps(previous->root.segdir_addr,
                                   round_up_to_iu(snapshot::metadata_framed_bytes(previous->root.segdir_len), iu))) {
        const auto &pages = *image->pages;
        const auto &old   = *previous->pages;
        unchanged         = reuse_summaries && image->root.root_summary == previous->root.root_summary &&
                            pages.coverage == old.coverage && pages.generation == old.generation &&
                            pages.root_page_id == old.root_page_id && pages.next_page_id == old.next_page_id &&
                            image->root.leaf_count == previous->root.leaf_count &&
                            image->root.inner_count == previous->root.inner_count;
        if (unchanged) {
            // An unchanged root adds no root record. A new catalog alone is
            // committed when that releases roots the previous commit retired,
            // or when a retained root has expired: while nothing changes the
            // tree, no other commit would apply the policy to it.
            if ((limits.retire_previous_roots && registry->needs_root_retirement()) || retires_roots()) {
                begin_catalog();
            }
            else {
                finish(Status::Ok());
            }
            return;
        }
        image->metadata         = previous->metadata;
        image->root.segdir_addr = previous->root.segdir_addr;
        image->root.segdir_len  = previous->root.segdir_len;
        image->root.segdir_crc  = previous->root.segdir_crc;
        prepare_summaries();
        return;
    }
    encoder.emplace(directory);
    image->root.segdir_len = encoder->logical_bytes();
    framer.emplace(encoder->logical_bytes(), snapshot::metadata_frame_id(snapshot::MetadataKind::kDirectory, 0));
    reserve(round_up_to_iu(snapshot::metadata_framed_bytes(encoder->logical_bytes()), iu), Stage::DirectoryReserved);
}

void LocalCheckpointOperation::State::prepare_summaries()
{
    const auto count = image->pages->index_summaries.size();
    if (count == 0 || image->summaries.owner) {
        begin_catalog();
        return;
    }
    if (count > UINT32_MAX / snapshot::kIndexSummaryRecordBytes) {
        finish(Status::resource_exhausted("index summary length exceeds the root record field"));
        return;
    }
    image->root.summaries_len = static_cast<uint32_t>(count * snapshot::kIndexSummaryRecordBytes);
    framer.emplace(image->root.summaries_len, snapshot::metadata_frame_id(snapshot::MetadataKind::kSummaries, 0));
    summary_piece_offset = summary_piece.size();
    reserve(round_up_to_iu(snapshot::metadata_framed_bytes(image->root.summaries_len), iu), Stage::SummariesReserved);
}

void LocalCheckpointOperation::State::summaries_window()
{
    struct Output
    {
        std::span<uint8_t> bytes;
        size_t             written = 0;
        uint64_t           next_page_id;
        bool               invalid_pid = false;
    };

    constexpr auto encode = +[](void *raw, uint64_t pid, IndexSummary summary) {
        auto &out = *static_cast<Output *>(raw);
        if (out.bytes.size() - out.written < snapshot::kIndexSummaryRecordBytes) {
            return false;
        }
        if (pid >= out.next_page_id) {
            out.invalid_pid = true;
            return false;
        }
        // begin() bounded next_page_id to the Local mapping window.
        snapshot::encode_index_summary(out.bytes.data() + out.written, static_cast<uint32_t>(pid), summary);
        out.written += snapshot::kIndexSummaryRecordBytes;
        return true;
    };
    // Records are encoded in place; one that straddles a frame or window
    // boundary goes through summary_piece.
    const auto fill = [&](std::span<uint8_t> content) {
        while (!content.empty()) {
            if (summary_piece_offset < summary_piece.size()) {
                const auto count = std::min(summary_piece.size() - summary_piece_offset, content.size());
                std::copy_n(summary_piece.data() + summary_piece_offset, count, content.data());
                summary_piece_offset += count;
                content = content.subspan(count);
                continue;
            }
            Output output{.bytes = content.size() < summary_piece.size() ? std::span<uint8_t>(summary_piece) : content,
                          .next_page_id = image->pages->next_page_id};
            image->pages->index_summaries.visit_from(summary_pid, &output, encode);
            if (output.invalid_pid) {
                return Status::invalid_argument("index summary PID exceeds the Local root");
            }
            if (output.written == 0) {
                return Status::internal_error("missing index summaries");
            }
            image->root.summaries_crc =
                common::crc32c_update(image->root.summaries_crc, output.bytes.data(), output.written);
            if (output.bytes.data() == summary_piece.data()) {
                summary_piece_offset = 0;
            }
            else {
                content = content.subspan(output.written);
            }
        }
        return Status::Ok();
    };
    size_t written = 0;
    auto   status  = framer ? framer->next(window->bytes, &written, fill) : Status::internal_error();
    if (!status.ok() || written == 0) {
        finish(status.ok() ? Status::internal_error("missing index summaries") : std::move(status));
        return;
    }
    const auto bytes = round_up_to_iu(written, iu);
    std::ranges::fill(window->bytes.subspan(written, bytes - written), uint8_t{0});
    const auto address = image->root.summaries_addr + summary_offset;
    summary_offset += written;
    io(false, address, bytes, Stage::SummariesWritten);
}

void LocalCheckpointOperation::State::directory_window()
{
    if (!encoder || !framer) {
        finish(Status::internal_error());
        return;
    }
    size_t written = 0;
    auto   status  = framer->next(window->bytes, &written, [&](std::span<uint8_t> content) {
        size_t filled = 0;
        auto   result = encoder->next(content, &filled);
        return result.ok() && filled != content.size() ? Status::corruption() : result;
    });
    if (!status.ok() || written == 0) {
        finish(status.ok() ? Status::corruption() : std::move(status));
        return;
    }
    const auto address = directory_address + directory_offset;
    const auto bytes   = round_up_to_iu(written, iu);
    std::ranges::fill(window->bytes.subspan(written, bytes - written), uint8_t{0});
    directory_offset += bytes;
    io(false, address, bytes, Stage::DirectoryWritten);
}

bool LocalCheckpointOperation::State::retires_roots() const
{
    const auto current = registry->pin_roots();
    if (!current) {
        return false;
    }
    const auto now = limits.commit_time_ms != 0 ? limits.commit_time_ms : detail::durable_write_time_ms();
    return registry->policy().retired(current->roots, now) != 0;
}

void LocalCheckpointOperation::State::begin_catalog()
{
    const auto now     = limits.commit_time_ms != 0 ? limits.commit_time_ms : detail::durable_write_time_ms();
    roots              = detail::reserved_shared<LocalRootSet>(budget.bytes, budget.bytes);
    roots->commit_seq  = commit_seq;
    const auto current = registry->pin_roots();
    roots->roots.reserve((current ? current->roots.size() : 0) + 1);
    if (current) {
        roots->roots.assign(current->roots.begin(), current->roots.end());
    }
    if (!unchanged) {
        image->root.commit_time_ms = now;
        roots->roots.push_back(image);
    }
    const auto retired = limits.publish_selected_root ? 0 : registry->policy().retired(roots->roots, now);
    roots->roots.erase(roots->roots.begin(), roots->roots.begin() + static_cast<std::ptrdiff_t>(retired));
    catalog_bytes = snapshot::root_catalog_bytes(roots->roots.size());
    if (catalog_bytes == 0) {
        finish(Status::resource_exhausted("root catalog length exceeds the commit record field"));
        return;
    }
    catalog_position = 0;
    catalog_crc      = 0;
    catalog_offset   = 0;
    root_piece_index = SIZE_MAX;
    framer.emplace(catalog_bytes, snapshot::metadata_frame_id(snapshot::MetadataKind::kRootCatalog, commit_seq));
    reserve(round_up_to_iu(snapshot::metadata_framed_bytes(catalog_bytes), iu), Stage::CatalogReserved);
}

void LocalCheckpointOperation::State::catalog_window()
{
    // The header and each root record are encoded into root_piece and copied
    // out, so a record may straddle a frame or window boundary.
    const auto fill = [&](std::span<uint8_t> content) {
        while (!content.empty()) {
            const uint8_t *piece  = nullptr;
            size_t         length = 0;
            if (catalog_position < snapshot::kRootCatalogHeaderBytes) {
                snapshot::encode_root_catalog_header(static_cast<uint32_t>(roots->roots.size()),
                                                     std::span<uint8_t, snapshot::kRootCatalogHeaderBytes>(
                                                         root_piece.data(), snapshot::kRootCatalogHeaderBytes));
                root_piece_index = SIZE_MAX;
                piece            = root_piece.data() + catalog_position;
                length           = snapshot::kRootCatalogHeaderBytes - catalog_position;
            }
            else {
                const auto body  = catalog_position - snapshot::kRootCatalogHeaderBytes;
                const auto index = body / snapshot::kRootRecordBytes;
                if (index >= roots->roots.size()) {
                    return Status::internal_error("root catalog overrun");
                }
                if (index != root_piece_index) {
                    snapshot::encode_root_record(roots->roots[index]->root, root_piece);
                    root_piece_index = index;
                }
                piece  = root_piece.data() + (body % snapshot::kRootRecordBytes);
                length = snapshot::kRootRecordBytes - (body % snapshot::kRootRecordBytes);
            }
            const auto count = std::min(length, content.size());
            std::copy_n(piece, count, content.data());
            catalog_crc = common::crc32c_update(catalog_crc, piece, count);
            catalog_position += static_cast<uint32_t>(count);
            content = content.subspan(count);
        }
        return Status::Ok();
    };
    size_t written = 0;
    auto   status  = framer ? framer->next(window->bytes, &written, fill) : Status::internal_error();
    if (!status.ok() || written == 0) {
        finish(status.ok() ? Status::internal_error("missing root catalog") : std::move(status));
        return;
    }
    const auto bytes = round_up_to_iu(written, iu);
    std::ranges::fill(window->bytes.subspan(written, bytes - written), uint8_t{0});
    const auto address = roots->catalog.address + catalog_offset;
    catalog_offset += written;
    io(false, address, bytes, Stage::CatalogWritten);
}

void LocalCheckpointOperation::State::commit_record()
{
    roots->catalog_crc    = catalog_crc;
    roots->catalog_len    = catalog_bytes;
    const auto slot_bytes = snapshot::superblock_slot_bytes(iu);
    auto       status     = snapshot::encode_commit_record_into({.commit_seq   = commit_seq,
                                                                 .catalog_addr = roots->catalog.address,
                                                                 .catalog_len  = catalog_bytes,
                                                                 .catalog_crc  = catalog_crc},
                                                                window->bytes.first(slot_bytes));
    if (!status.ok()) {
        finish(std::move(status));
        return;
    }
    const auto address = snapshot::commit_record_slot(commit_seq) * slot_bytes;
    io(false, address, slot_bytes, Stage::CommitRecordWritten, true);
}

void LocalCheckpointOperation::State::reserve(uint64_t length, Stage next)
{
    stage   = next;
    waiting = true;
    event_ready.store(false, std::memory_order_release);
    auto status =
        registry->ledger_->reserve(length, budget.bytes, [self = shared_from_this()](ExtentLedgerResult result) {
            self->reserved = std::move(result.extent);
            self->event(std::move(result.status));
        });
    if (!status.ok()) {
        event(std::move(status));
    }
}
} // namespace crowdb::tree
