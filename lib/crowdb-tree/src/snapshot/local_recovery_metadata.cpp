// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-common/crc32c.h"
#include "crowdb-common/log.h"
#include "crowdb-tree/maptable/mapping_slot.h"
#include "snapshot/index_summary_codec.h"
#include "snapshot/local_recovery_internal.h"

#include <algorithm>

namespace crowdb::tree
{
namespace
{
bool same_entry(const DirEntry &left, const DirEntry &right) noexcept
{
    return left.seg_idx == right.seg_idx && left.generation == right.generation &&
           left.image_addr == right.image_addr && left.image_len == right.image_len &&
           left.image_crc == right.image_crc;
}
} // namespace

void LocalRecoveryOperation::State::next_record()
{
    if (limits.request != nullptr && limits.request->pinned) {
        const auto &pin = *limits.request->pinned;
        records[0]      = {.commit_seq   = pin.commit_seq,
                           .catalog_addr = pin.catalog.address,
                           .catalog_len  = pin.catalog_len,
                           .catalog_crc  = pin.catalog_crc};
        record_count    = 1;
        begin_catalog();
        return;
    }
    const auto bytes = snapshot::superblock_slot_bytes(domain.iu_size);
    while (slot < records.size() && (slot + 1) * bytes > readable_bytes) {
        ++slot;
    }
    if (slot < records.size()) {
        read(slot * bytes, bytes, Stage::RecordRead);
        return;
    }
    report->incomplete_history = record_count < records.size();
    if (record_count == 0) {
        if (limits.request != nullptr) {
            finish(limits.request->listing != nullptr ? Status::Ok() : Status::not_found());
            return;
        }
        activate();
        return;
    }
    if (record_count == 2 && records[0].commit_seq < records[1].commit_seq) {
        std::swap(records[0], records[1]);
    }
    record_index = 0;
    begin_catalog();
}

void LocalRecoveryOperation::State::record_read()
{
    if (event_status.code() != Code::kNotFound) {
        snapshot::CommitRecord record;
        bool                   unsupported = false;
        if (snapshot::decode_commit_record(window->bytes.first(read_bytes), slot, &record, &unsupported)) {
            records[record_count++] = record;
        }
        else if (unsupported) {
            finish(Status::not_supported("unsupported local commit record format"));
            return;
        }
    }
    ++slot;
    stage = Stage::NextRecord;
    wake();
}

void LocalRecoveryOperation::State::activate()
{
    stage   = Stage::Activated;
    waiting = true;
    event_ready.store(false, std::memory_order_release);
    auto status = ledger->activate(budget.bytes, [self = shared_from_this()](ExtentLedgerResult result) {
        self->event(std::move(result.status));
    });
    if (!status.ok()) {
        event(std::move(status));
    }
}

void LocalRecoveryOperation::State::begin_catalog()
{
    const auto &record = records[record_index];
    set                = detail::reserved_shared<LocalRootSet>(budget.bytes, budget.bytes);
    set->commit_seq    = record.commit_seq;
    set->catalog_len   = record.catalog_len;
    set->catalog_crc   = record.catalog_crc;
    loading_catalog    = true;
    catalog_offset     = 0;
    catalog_content.clear();
    catalog_roots.clear();
    protect(record.catalog_addr, round_up_to_iu(snapshot::metadata_framed_bytes(record.catalog_len), domain.iu_size),
            Stage::CatalogProtected);
}

void LocalRecoveryOperation::State::read_catalog()
{
    const auto &record = records[record_index];
    const auto  total  = round_up_to_iu(snapshot::metadata_framed_bytes(record.catalog_len), domain.iu_size);
    if (catalog_offset >= total) {
        reject(Status::corruption("root catalog frames end early"));
        return;
    }
    read(record.catalog_addr + catalog_offset, std::min<uint64_t>(metadata_window, total - catalog_offset),
         Stage::CatalogRead);
}

void LocalRecoveryOperation::State::catalog_read()
{
    const auto &record = records[record_index];
    if (catalog_offset == 0) {
        framer.emplace(record.catalog_len,
                       snapshot::metadata_frame_id(snapshot::MetadataKind::kRootCatalog, record.commit_seq));
    }
    if (!framer) {
        finish(Status::internal_error());
        return;
    }
    auto status = framer->next(window->bytes.first(read_bytes), [&](std::span<const uint8_t> content) {
        catalog_content.insert(catalog_content.end(), content.begin(), content.end());
        return Status::Ok();
    });
    if (!status.ok()) {
        reject(std::move(status));
        return;
    }
    catalog_offset += read_bytes;
    if (!framer->complete()) {
        read_catalog();
        return;
    }
    uint32_t count = 0;
    if (catalog_content.size() != record.catalog_len ||
        common::crc32c(catalog_content.data(), catalog_content.size()) != record.catalog_crc ||
        !snapshot::decode_root_catalog_header(std::span<const uint8_t, snapshot::kRootCatalogHeaderBytes>(
                                                  catalog_content.data(), snapshot::kRootCatalogHeaderBytes),
                                              &count) ||
        snapshot::root_catalog_bytes(count) != record.catalog_len) {
        reject(Status::corruption("invalid root catalog"));
        return;
    }
    for (uint32_t i = 0; i < count; ++i) {
        snapshot::RootRecord root;
        const auto          *bytes =
            catalog_content.data() + snapshot::kRootCatalogHeaderBytes + (size_t{i} * snapshot::kRootRecordBytes);
        if (!snapshot::decode_root_record(
                std::span<const uint8_t, snapshot::kRootRecordBytes>(bytes, snapshot::kRootRecordBytes), &root) ||
            root.snapshot_seq > record.commit_seq ||
            (!catalog_roots.empty() && catalog_roots.back().snapshot_seq >= root.snapshot_seq)) {
            reject(Status::corruption("invalid root record"));
            return;
        }
        catalog_roots.push_back(root);
    }
    catalog_content.clear();
    loading_catalog = false;
    if (auto *request = limits.request; request != nullptr && !current_set) {
        if (request->listing != nullptr) {
            for (const auto &root : catalog_roots) {
                request->listing->push_back({.snapshot_seq      = root.snapshot_seq,
                                             .last_applied_slot = root.last_applied_slot,
                                             .commit_time_ms    = root.commit_time_ms});
            }
            finish(Status::Ok());
            return;
        }
        const auto selected = std::ranges::find(catalog_roots, request->sequence, &snapshot::RootRecord::snapshot_seq);
        if (selected == catalog_roots.end()) {
            finish(Status::not_found());
            return;
        }
        if (request->pinned &&
            !std::ranges::binary_search(request->pinned->roots, request->sequence, {},
                                        [](const auto &checkpoint) { return checkpoint->root.snapshot_seq; })) {
            finish(Status::corruption("retained root failed extent recovery"));
            return;
        }
        request->publish = request->set_latest && selected + 1 != catalog_roots.end();
        if (request->publish) {
            report->superseded = detail::reserved_shared<LocalRootSet>(budget.bytes, budget.bytes);
        }
        else {
            // Checking one root needs no allocator for future writes.
            const auto root = *selected;
            catalog_roots.assign(1, root);
            record_count = 1;
        }
    }
    root_cursor = catalog_roots.size();
    next_root();
}

void LocalRecoveryOperation::State::catalog_failed()
{
    report->incomplete_history = true;
    loading_catalog            = false;
    recovered                  = {};
    framer.reset();
    if (set) {
        discarded.push_back(std::move(set));
    }
    // This older commit only protects extents until the next commit.
    activate();
}

void LocalRecoveryOperation::State::next_root()
{
    while (root_cursor > 0) {
        const auto &record = catalog_roots[--root_cursor];
        if (current_set && record.snapshot_seq >= previous_floor && record.snapshot_seq <= previous_ceiling) {
            continue;
        }
        begin_root(record, !current_set && !opened &&
                               (limits.request == nullptr || record.snapshot_seq == limits.request->sequence));
        return;
    }
    std::ranges::reverse(set->roots);
    if (current_set) {
        previous_set = std::move(set);
        activate();
        return;
    }
    if (!opened && (!catalog_roots.empty() || set->commit_seq > 2)) {
        finish(Status::corruption("no retained root is valid"));
        return;
    }
    if (!catalog_roots.empty()) {
        previous_floor   = catalog_roots.front().snapshot_seq;
        previous_ceiling = catalog_roots.back().snapshot_seq;
    }
    current_set = std::move(set);
    if (++record_index == record_count) {
        activate();
        return;
    }
    begin_catalog();
}

void LocalRecoveryOperation::State::begin_root(const snapshot::RootRecord &record, bool open)
{
    image       = detail::reserved_shared<ProtectedCheckpoint>(budget.bytes, budget.bytes);
    image->root = record;
    opening     = open;
    if (record.segment_slots != kMappingSegmentSize || record.segdir_len < kMappingDirectoryHeaderBytes ||
        (record.segdir_len - kMappingDirectoryHeaderBytes) % kMappingDirectoryEntryBytes != 0) {
        reject(Status::corruption("invalid root record"));
        return;
    }
    if ((record.segdir_len - kMappingDirectoryHeaderBytes) / kMappingDirectoryEntryBytes > limits.max_segments) {
        // A limit of this process is not evidence against the root.
        finish(Status::resource_exhausted());
        return;
    }
    if (opening) {
        pages                = detail::reserved_shared<CapturedDurablePages>(budget.bytes, budget.bytes);
        pages->root_page_id  = record.root_page_id;
        pages->next_page_id  = record.next_page_id;
        pages->coverage      = record.last_applied_slot;
        pages->root_summary  = record.root_summary;
        pages->generation    = record.snapshot_seq;
        pages->page_store_id = domain.page_store_id;
    }
    else {
        retained = detail::reserved_shared<RetainedRootExtents>(budget.bytes, budget.bytes);
    }
    directory_offset = 0;
    segment_index    = 0;
    summaries_offset = 0;
    if (record.summaries_len == 0) {
        if (record.summaries_addr != 0 || record.summaries_crc != 0) {
            reject(Status::corruption("unexpected empty index summary reference"));
            return;
        }
        protect_directory();
        return;
    }
    constexpr size_t stride = snapshot::kWideIndexSummaryRecordBytes;
    if (record.summaries_len % stride != 0 || record.summaries_len / stride >= record.inner_count ||
        record.inner_count > limits.max_frames) {
        reject(Status::corruption("invalid index summary length"));
        return;
    }
    protect(record.summaries_addr,
            round_up_to_iu(snapshot::metadata_framed_bytes(record.summaries_len), domain.iu_size),
            Stage::SummariesProtected);
}

void LocalRecoveryOperation::State::clear_root()
{
    image.reset();
    pages.reset();
    retained.reset();
    segment_pages.reset();
    references.clear();
    directory.clear();
    summaries.clear();
    decoder.reset();
    framer.reset();
    recovered = {};
    protection.reset();
    overflow_page_block.reset();
    reference_index  = 0;
    chain_pid        = kInvalidPageId;
    chain_bytes      = 0;
    dependency_steps = 0;
    protected_leaf   = kInvalidPageId;
    leaf_count       = 0;
    inner_count      = 0;
    directory_offset = 0;
    segment_index    = 0;
    word_index       = 0;
}

void LocalRecoveryOperation::State::root_complete()
{
    // A root that took its whole directory from the reference root has no
    // mapping segment list of its own to compare against.
    const bool listed = retained->directory != reference;
    image->retained   = std::move(retained);
    if (listed) {
        reference = image;
    }
    if (!current_set && report->superseded && image->root.snapshot_seq > limits.request->sequence) {
        report->superseded->roots.push_back(std::move(image));
    }
    else {
        set->roots.push_back(std::move(image));
    }
    clear_root();
    next_root();
}

void LocalRecoveryOperation::State::root_failed()
{
    report->incomplete_history = true;
    CRB_LOG_WARN("local recovery: root {} of commit {} does not verify and is dropped", image->root.snapshot_seq,
                 set->commit_seq);
    discarded.push_back(std::move(image));
    discarded.push_back(std::move(pages));
    discarded.push_back(std::move(retained));
    discarded.push_back(std::move(segment_pages));
    discarded.push_back(std::move(protection));
    discarded.push_back(std::move(overflow_page_block));
    discarded.push_back(std::move(recovered.owner));
    clear_root();
    next_root();
}

void LocalRecoveryOperation::State::reject(Status status)
{
    const bool invalid = status.code() == Code::kCorruption;
    if (invalid && image && !opening) {
        root_failed();
    }
    else if (invalid && loading_catalog && current_set) {
        catalog_failed();
    }
    else {
        if (invalid && image) {
            CRB_LOG_ERROR("local recovery: cannot open root {} of commit {}", image->root.snapshot_seq,
                          set->commit_seq);
        }
        else if (invalid && loading_catalog) {
            CRB_LOG_ERROR("local recovery: cannot open the catalog of commit {}", set->commit_seq);
        }
        finish(std::move(status));
    }
}

std::shared_ptr<const void> LocalRecoveryOperation::State::shared_segment(const DirEntry &entry) const
{
    if (!reference) {
        return nullptr;
    }
    constexpr auto by_index = [](const auto &segment, uint64_t index) { return segment.first.seg_idx < index; };
    if (reference->retained) {
        const auto &segments = reference->retained->segments;
        const auto  found    = std::lower_bound(segments.begin(), segments.end(), entry.seg_idx, by_index);
        return found != segments.end() && same_entry(found->first, entry) ? found->second : nullptr;
    }
    const auto &segments = reference->metadata->segments;
    const auto  found    = std::lower_bound(segments.begin(), segments.end(), entry.seg_idx, by_index);
    return found != segments.end() && same_entry(found->first, entry) ? reference : nullptr;
}

void LocalRecoveryOperation::State::protect_directory()
{
    const auto &root = image->root;
    if (!opening && reference && reference->root.segdir_addr == root.segdir_addr &&
        reference->root.segdir_len == root.segdir_len && reference->root.segdir_crc == root.segdir_crc) {
        // The same directory names the same mapping segments and pages.
        retained->directory = reference;
        root_complete();
        return;
    }
    protect(root.segdir_addr, round_up_to_iu(snapshot::metadata_framed_bytes(root.segdir_len), domain.iu_size),
            Stage::DirectoryProtected);
}

void LocalRecoveryOperation::State::read_summaries()
{
    const auto &root  = image->root;
    const auto  total = round_up_to_iu(snapshot::metadata_framed_bytes(root.summaries_len), domain.iu_size);
    if (summaries_offset >= total) {
        reject(Status::corruption("index summary frames end early"));
        return;
    }
    read(root.summaries_addr + summaries_offset, std::min<uint64_t>(metadata_window, total - summaries_offset),
         Stage::SummariesRead);
}

void LocalRecoveryOperation::State::summaries_read()
{
    const auto &root = image->root;
    if (summaries_offset == 0) {
        framer.emplace(root.summaries_len, snapshot::metadata_frame_id(snapshot::MetadataKind::kSummaries, 0));
        summary_piece_size = 0;
    }
    if (!framer) {
        finish(Status::internal_error());
        return;
    }
    // Records are decoded in place; one that straddles a frame or window
    // boundary is assembled in summary_piece.
    constexpr size_t stride = snapshot::kWideIndexSummaryRecordBytes;
    auto             status = framer->next(window->bytes.first(read_bytes), [&](std::span<const uint8_t> content) {
        while (!content.empty()) {
            const uint8_t *record = content.data();
            if (summary_piece_size != 0 || content.size() < stride) {
                const auto count = std::min(stride - summary_piece_size, content.size());
                std::copy_n(content.data(), count, summary_piece.data() + summary_piece_size);
                summary_piece_size += count;
                content = content.subspan(count);
                if (summary_piece_size != stride) {
                    break;
                }
                record             = summary_piece.data();
                summary_piece_size = 0;
            }
            else {
                content = content.subspan(stride);
            }
            uint64_t     pid = 0;
            IndexSummary summary;
            if (!snapshot::decode_wide_index_summary(record, &pid, &summary) || pid >= root.next_page_id ||
                pid == root.root_page_id || (!summaries.empty() && pid <= summaries.back().pid)) {
                return Status::corruption("invalid index summary record");
            }
            summaries.push_back({.pid = pid, .summary = summary});
        }
        return Status::Ok();
    });
    if (!status.ok()) {
        reject(std::move(status));
        return;
    }
    summaries_offset += read_bytes;
    if (!framer->complete()) {
        read_summaries();
        return;
    }
    if (framer->reference_crc() != root.summaries_crc) {
        reject(Status::corruption("invalid index summary checksum"));
        return;
    }
    pages->index_summaries = IndexSummaries{}.merge(summaries, budget.bytes);
    summaries.clear();
    protect_directory();
}

void LocalRecoveryOperation::State::read_directory()
{
    const auto &root  = image->root;
    const auto  total = round_up_to_iu(snapshot::metadata_framed_bytes(root.segdir_len), domain.iu_size);
    if (directory_offset >= total) {
        reject(Status::corruption());
        return;
    }
    read(root.segdir_addr + directory_offset, std::min<uint64_t>(metadata_window, total - directory_offset),
         Stage::DirectoryRead);
}

void LocalRecoveryOperation::State::directory_read()
{
    const auto &root  = image->root;
    const auto  bytes = window->bytes.first(read_bytes);
    if (directory_offset == 0) {
        // The directory's own header follows the write frame header.
        constexpr size_t header = crowdb::protocol::kFrameHeaderBytes;
        uint32_t         count  = 0;
        auto status = bytes.size() < header + kMappingDirectoryHeaderBytes
                        ? Status::corruption()
                        : snapshot::directory_entry_count(bytes.subspan(header, kMappingDirectoryHeaderBytes),
                                                          root.segdir_len, &count);
        if (!status.ok()) {
            reject(std::move(status));
            return;
        }
        directory.resize(count);
        decoder.emplace(directory, root.segdir_len);
        framer.emplace(root.segdir_len, snapshot::metadata_frame_id(snapshot::MetadataKind::kDirectory, 0));
    }
    if (!decoder || !framer) {
        finish(Status::internal_error());
        return;
    }
    auto status = framer->next(bytes, [&](std::span<const uint8_t> content) { return decoder->next(content); });
    if (!status.ok()) {
        reject(std::move(status));
        return;
    }
    directory_offset += read_bytes;
    if (!framer->complete()) {
        read_directory();
        return;
    }
    if (!decoder->complete() || !decoder->finish().ok() || framer->reference_crc() != root.segdir_crc) {
        reject(Status::corruption());
        return;
    }
    stage = Stage::Segment;
    wake();
}

void LocalRecoveryOperation::State::segment()
{
    for (;;) {
        if (segment_index == directory.size()) {
            if (!opening) {
                root_complete();
                return;
            }
            frame_position = pages->frames.begin();
            stage          = Stage::NextFrame;
            wake();
            return;
        }
        const auto &entry = directory[segment_index];
        if (entry.seg_idx > UINT64_MAX / kMappingSegmentSize ||
            (segment_index > 0 && directory[segment_index - 1].seg_idx >= entry.seg_idx) ||
            entry.image_len != segment_image_encoded_size(kMappingSegmentSize)) {
            reject(Status::corruption());
            return;
        }
        auto shared = opening ? nullptr : shared_segment(entry);
        if (!shared) {
            protect(entry.image_addr, round_up_to_iu(snapshot::metadata_framed_bytes(entry.image_len), domain.iu_size),
                    Stage::SegmentProtected);
            return;
        }
        // The reference root already protects this image and its pages.
        retained->segments.emplace_back(entry, std::move(shared));
        ++segment_index;
    }
}

void LocalRecoveryOperation::State::segment_read()
{
    MappingSegmentImageHeader header;
    const auto               &entry     = directory[segment_index];
    uint32_t                  frame_crc = 0;
    // The frame's owner id names the segment the directory entry refers to.
    const auto content = snapshot::read_metadata_frame(
        window->bytes.first(read_bytes), snapshot::metadata_frame_id(snapshot::MetadataKind::kSegment, entry.seg_idx),
        &frame_crc);
    auto status = content.size() == entry.image_len && frame_crc == entry.image_crc
                    ? snapshot::decode_segment_into(content, &header, words)
                    : Status::corruption();
    if (!status.ok() || header.seg_idx != entry.seg_idx || header.generation != entry.generation ||
        header.slot_count != kMappingSegmentSize) {
        reject(Status::corruption());
        return;
    }
    word_index = 0;
    stage      = Stage::PageExtent;
    wake();
}

void LocalRecoveryOperation::State::page_extent()
{
    while (word_index < words.size() && slot_word::is_empty(words[word_index])) {
        ++word_index;
    }
    if (word_index == words.size()) {
        if (!opening) {
            retained->segments.emplace_back(directory[segment_index], std::move(segment_pages));
        }
        ++segment_index;
        stage = Stage::Segment;
        wake();
        return;
    }
    const auto word = words[word_index];
    if (!slot_word::is_unloaded(word)) {
        finish(Status::not_supported());
        return;
    }
    const auto pid = (directory[segment_index].seg_idx * kMappingSegmentSize) + word_index;
    if (pid >= image->root.next_page_id) {
        reject(Status::corruption());
        return;
    }
    if (opening && pages->frames.size() == limits.max_frames) {
        finish(Status::resource_exhausted());
        return;
    }
    const auto iu_index = slot_word::unloaded_iu_index(word);
    const auto iu_count = slot_word::unloaded_iu_count(word);
    if (iu_index > UINT64_MAX / domain.iu_size) {
        reject(Status::corruption());
        return;
    }
    const auto address = iu_index * domain.iu_size;
    const auto bytes   = uint64_t{iu_count} * domain.iu_size;
    if (bytes > limits.max_blob_bytes) {
        finish(Status::resource_exhausted());
        return;
    }
    protect(address, bytes, Stage::PageProtected);
}

void LocalRecoveryOperation::State::page_protected()
{
    if (!opening) {
        segment_pages->pages.push_back(std::move(recovered.owner));
        ++word_index;
        stage = Stage::PageExtent;
        wake();
        return;
    }
    auto page_block              = detail::reserved_shared<PageBlockRef>(budget.bytes);
    page_block->page_store_id    = recovered.page_store_id;
    page_block->generation       = recovered.generation;
    page_block->content_id       = recovered.identity;
    page_block->address          = recovered.address;
    page_block->length           = recovered.length;
    page_block->durability       = PageBlockDurability::kCheckpointCommitted;
    page_block->owner            = recovered.owner;
    page_block->physical_owner   = recovered.owner;
    page_block->physical_metrics = recovered.physical_metrics.lock();
    const auto pid               = (directory[segment_index].seg_idx * kMappingSegmentSize) + word_index;
    pages->frames.emplace(pid, DurableCapturedFrame{.page_id = pid, .page_block = std::move(page_block)});
    ++word_index;
    stage = Stage::PageExtent;
    wake();
}
} // namespace crowdb::tree
