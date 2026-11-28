// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-tree/btree/cell.h"
#include "crowdb-tree/maptable/compressor.h"
#include "snapshot/local_recovery_internal.h"
#include "snapshot/stored_overflow.h"

namespace crowdb::tree
{
void LocalRecoveryOperation::State::next_frame()
{
    if (frame_position == pages->frames.end()) {
        const auto root       = pages->frames.find(pages->root_page_id);
        const bool valid_root = pages->frames.empty()
                                  ? pages->root_page_id == kInvalidPageId
                                  : root != pages->frames.end() && root->second.type != page_type::kOverflowFrame;
        if (!valid_root || leaf_count != image->root.leaf_count || inner_count != image->root.inner_count) {
            reject(Status::corruption());
            return;
        }
        bool valid_summaries = true;

        struct Validation
        {
            const CapturedDurablePages &pages;
            bool                       &valid;
        } check{.pages = *pages, .valid = valid_summaries};

        uint32_t pid = 0;
        pages->index_summaries.visit_from(
            pid, &check, +[](void *raw, uint32_t id, IndexSummary) {
                auto      &validation = *static_cast<Validation *>(raw);
                const auto frame      = validation.pages.frames.find(id);
                validation.valid =
                    frame != validation.pages.frames.end() && frame->second.type == page_type::kInnerBase;
                return validation.valid;
            });
        if (!valid_summaries) {
            reject(Status::corruption("summary does not reference an index"));
            return;
        }
        stage = Stage::Dependencies;
        wake();
        return;
    }
    const auto &page_block = frame_position->second.page_block;
    if (!page_block || !page_block->reloadable() || page_block->encoding != 0 ||
        page_block->page_store_id != domain.page_store_id || page_block->generation != domain.generation) {
        reject(Status::corruption());
        return;
    }
    if (page_block->length > limits.max_blob_bytes) {
        finish(Status::resource_exhausted());
        return;
    }
    read(page_block->address, static_cast<size_t>(page_block->length), Stage::FrameRead);
}

Status LocalRecoveryOperation::State::collect_cell(uint64_t page_id, Slice raw)
{
    const CellView cell(raw);
    if (!cell.valid() || cell.slot() > pages->coverage ||
        (cell.flags() != 0 && cell.flags() != kFlagTombstone && cell.flags() != kFlagOverflow) ||
        (cell.is_tombstone() && raw.size() != kCellHeaderSize)) {
        return Status::corruption();
    }
    if (!cell.is_overflow()) {
        return Status::Ok();
    }
    if (raw.size() != kOverflowCellSize || cell.overflow_head() == kInvalidPageId || cell.overflow_len() == 0) {
        return Status::corruption();
    }
    if (references.size() == limits.max_overflow_references) {
        return Status::resource_exhausted();
    }
    references.push_back({.page_id = page_id, .head = cell.overflow_head(), .bytes = cell.overflow_len()});
    return Status::Ok();
}

void LocalRecoveryOperation::State::frame_read()
{
    const uint64_t logical = durable_blob_logical_len(window->bytes.data(), read_bytes);
    const uint32_t bytes   = durable_blob_raw_len(window->bytes.data(), read_bytes);
    if (logical == 0 || logical > read_bytes || bytes <= kFrameHeaderSize + kFrameTrailerSize) {
        reject(Status::corruption());
        return;
    }
    if (bytes > limits.max_frame_bytes) {
        finish(Status::resource_exhausted());
        return;
    }
    window->frame.resize(bytes);
    auto status = decode_durable_page(window->bytes.data(), read_bytes, window->frame.data(), bytes);
    if (!status.ok()) {
        reject(status.without_message());
        return;
    }
    auto       &descriptor = frame_position->second;
    const auto *frame      = window->frame.data();
    if (!frame_validate(frame, bytes) || frame_u64(frame, fh::kSelfpage_id) != descriptor.page_id) {
        reject(Status::corruption());
        return;
    }
    descriptor.frame_bytes   = bytes;
    descriptor.logical_bytes = static_cast<uint32_t>(logical);
    descriptor.type          = frame_page_type(frame);
    if (descriptor.type == page_type::kLeafBase) {
        const LeafFrameView leaf(frame, bytes);
        for (uint32_t i = 0; i < leaf.count(); ++i) {
            status = collect_cell(descriptor.page_id, leaf.cell(i));
            if (!status.ok()) {
                reject(std::move(status));
                return;
            }
        }
        status =
            capture_stored_overflow(leaf, limits.max_overflow_references, budget.bytes, &descriptor.stored_overflow);
        if (!status.ok()) {
            reject(std::move(status));
            return;
        }
        ++leaf_count;
    }
    else if (descriptor.type == page_type::kInnerBase) {
        if (image->root.root_summary) {
            const auto summary = frame_summary(frame);
            descriptor.summary = FinalPageSummary{.live_counts_known = summary.exact,
                                                  .live_keys         = summary.live_kv,
                                                  .live_key_bytes    = summary.live_key_bytes,
                                                  .live_value_bytes  = summary.live_value_bytes};
        }
        ++inner_count;
    }
    else {
        const OverflowFrameView overflow(frame, bytes);
        if (overflow.chunk_len() == 0 || overflow.next_page_id() == descriptor.page_id) {
            reject(Status::corruption());
            return;
        }
        descriptor.overflow_bytes = overflow.chunk_len();
        descriptor.next_overflow  = overflow.next_page_id();
    }
    ++frame_position;
    stage = Stage::NextFrame;
    wake();
}

void LocalRecoveryOperation::State::dependencies()
{
    if (reference_index == references.size()) {
        auto status = pages->initialize_overflow_counts();
        if (!status.ok()) {
            reject(std::move(status));
            return;
        }
        image_complete();
        return;
    }
    if (dependency_steps == limits.max_dependency_steps) {
        finish(Status::resource_exhausted());
        return;
    }
    ++dependency_steps;
    const auto &reference = references[reference_index];
    if (chain_pid == kInvalidPageId) {
        chain_pid   = reference.head;
        chain_bytes = reference.bytes;
    }
    if (protected_leaf != reference.page_id) {
        auto leaf = pages->frames.find(reference.page_id);
        if (leaf == pages->frames.end() || leaf->second.type != page_type::kLeafBase || !leaf->second.page_block) {
            reject(Status::corruption());
            return;
        }
        protection              = detail::reserved_shared<LeafProtection>(budget.bytes, budget.bytes);
        overflow_page_block     = detail::reserved_shared<OverflowPageBlockSet>(budget.bytes, budget.bytes);
        protection->primary     = leaf->second.page_block->owner;
        auto page_block         = detail::reserved_shared<PageBlockRef>(budget.bytes, *leaf->second.page_block);
        page_block->owner       = protection;
        page_block->overflow    = overflow_page_block;
        leaf->second.page_block = std::move(page_block);
        protected_leaf          = reference.page_id;
    }
    const auto found = pages->frames.find(chain_pid);
    if (found == pages->frames.end()) {
        reject(Status::corruption());
        return;
    }
    const auto &overflow = found->second;
    if (overflow.type != page_type::kOverflowFrame || !overflow.page_block || !overflow.page_block->reloadable() ||
        overflow.overflow_bytes == 0 || overflow.overflow_bytes > chain_bytes ||
        (overflow.next_overflow == kInvalidPageId) != (overflow.overflow_bytes == chain_bytes)) {
        reject(Status::corruption());
        return;
    }
    protection->overflow.push_back(overflow.page_block->owner);
    overflow_page_block->pages.emplace(chain_pid, OverflowPageBlock{.page_block    = overflow.page_block,
                                                                    .next          = overflow.next_overflow,
                                                                    .bytes         = overflow.overflow_bytes,
                                                                    .frame_bytes   = overflow.frame_bytes,
                                                                    .logical_bytes = overflow.logical_bytes});
    chain_bytes -= overflow.overflow_bytes;
    chain_pid = overflow.next_overflow;
    if (chain_bytes == 0) {
        ++reference_index;
    }
    wake();
}

void LocalRecoveryOperation::State::image_complete()
{
    // The record was checked against its root page alone; every frame is
    // known here. A bound above one of them makes this root unusable.
    if (!pages->frames.empty() && pages->min_page_id > pages->frames.begin()->first) {
        reject(Status::corruption("root min_page_id is above its lowest frame"));
        return;
    }
    image->pages = std::move(pages);
    opened       = image;
    reference    = image;
    set->roots.push_back(std::move(image));
    clear_root();
    next_root();
}
} // namespace crowdb::tree
