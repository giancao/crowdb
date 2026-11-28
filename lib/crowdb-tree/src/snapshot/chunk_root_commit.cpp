// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/chunk_root_commit.h"

#include "btree/allocation_bound.h"
#include "page_store/chunk/chunk_physical_registry.h"

#include <algorithm>

namespace crowdb::tree
{
namespace
{
size_t index_bound(size_t frames, size_t previous)
{
    return std::min(frames,
                    previous + ((frames + kChunkMappingSegmentEntryLimit - 1) / kChunkMappingSegmentEntryLimit));
}

bool same_state(const ChunkRootIdentity &a, const ChunkRootIdentity &b)
{
    return a.tree == b.tree && a.owner_epoch == b.owner_epoch && a.page_generation == b.page_generation &&
           a.coverage == b.coverage && a.gc_floor == b.gc_floor && a.root_page_id == b.root_page_id &&
           a.next_page_id == b.next_page_id && a.wal_replay_offset == b.wal_replay_offset;
}
} // namespace

ChunkRootCommit::ChunkRootCommit(ConstructionKey /*unused*/, std::shared_ptr<AllocationBudget> metadata)
    : metadata_(std::move(metadata)),
      root_(metadata_),
      manifest_(detail::ReservationAllocator<uint8_t>(metadata_)),
      summary_bytes_(OverwriteByteVector<AllocationKind::kMetadata>::allocator_type(metadata_)),
      index_pins_(detail::ReservationAllocator<std::shared_ptr<const ChunkPageBlock>>(metadata_)),
      references_(std::less<>{}, detail::ReservationAllocator<detail::ChunkStageId>(metadata_))
{
}

Status ChunkRootCommit::create(std::shared_ptr<const CapturedDurablePages> pages,
                               std::shared_ptr<const PageChunkStoreDomain> domain,
                               std::shared_ptr<detail::ChunkRuntimeIds> ids, ChunkRootIdentity identity,
                               std::shared_ptr<AllocationBudget> metadata, std::shared_ptr<AllocationBudget> window,
                               std::shared_ptr<ChunkRootCommit> *out, std::shared_ptr<const ChunkRootManifest> previous,
                               std::shared_ptr<const CapturedDurablePages> baseline)
try {
    if (!pages || !domain || !domain->supported() || !ids || !metadata || !window || out == nullptr || *out ||
        identity.tree != domain->tree || identity.owner_epoch != domain->epoch || identity.root_generation == 0 ||
        identity.page_generation != pages->generation || identity.coverage != pages->coverage ||
        identity.root_page_id != pages->root_page_id || identity.next_page_id != pages->next_page_id ||
        (!pages->frames.empty() && pages->page_store_id != domain->page_store_id) ||
        !allocation_bound(pages->frames.size(), previous ? previous->indexes.size() : 0)) {
        return Status::invalid_argument();
    }
    // A bound above a frame would let a reader of the manifest take that
    // frame for unreachable, so such a root is not committed. The manifest
    // names the lowest frame, whatever lower bound the captured root had.
    if (!pages->frames.empty() && pages->min_page_id > pages->frames.begin()->first) {
        return Status::invalid_argument("root min_page_id is above its lowest frame");
    }
    identity.min_page_id = pages->frames.empty() ? kInvalidPageId : pages->frames.begin()->first;

    auto result                = detail::reserved_shared<ChunkRootCommit>(metadata, ConstructionKey{}, metadata);
    result->window_            = std::move(window);
    result->pages_             = std::move(pages);
    result->domain_            = std::move(domain);
    result->ids_               = std::move(ids);
    result->root_.identity     = identity;
    result->root_.frame_count  = result->pages_->frames.size();
    result->root_.root_summary = result->pages_->root_summary;
    if (previous && baseline && previous->identity.tree == identity.tree &&
        previous->identity.root_generation + 1 == identity.root_generation &&
        previous->identity.snapshot_sequence + 1 == identity.snapshot_sequence &&
        previous->identity.page_generation == baseline->generation &&
        previous->identity.coverage == baseline->coverage &&
        previous->identity.root_page_id == baseline->root_page_id &&
        previous->identity.next_page_id == baseline->next_page_id && previous->frame_count == baseline->frames.size()) {
        result->previous_ = std::move(previous);
        result->baseline_ = std::move(baseline);
    }
    if (result->previous_ && result->pages_ == result->baseline_ && same_state(identity, result->previous_->identity)) {
        auto status = result->domain_->catalog->protection()->check_read_owner();
        if (!status.ok()) {
            return status;
        }
        result->root_.identity  = result->previous_->identity;
        result->committed_root_ = result->previous_;
        result->committed_      = true;
        result->stage_          = Stage::Done;
        *out                    = std::move(result);
        return Status::Ok();
    }
    result->pending_root_ = detail::reserved_shared<ChunkRootManifest>(metadata, metadata);
    const auto indexes =
        index_bound(result->root_.frame_count, result->previous_ ? result->previous_->indexes.size() : 0);
    result->root_.indexes.reserve(indexes);
    result->index_pins_.reserve(indexes);
    detail::ChunkId unused;
    auto            status = result->ids_->next(PagePurpose::kPageIndex, &result->candidate_, &unused);
    if (!status.ok()) {
        return status;
    }
    result->page_ = result->pages_->frames.begin();
    *out          = std::move(result);
    return Status::Ok();
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}

std::optional<size_t> ChunkRootCommit::allocation_bound(size_t frames, size_t previous_indexes) noexcept
{
    using namespace detail;
    if (frames > kMaxCandidateReferences || previous_indexes > kMaxCandidateReferences) {
        return {};
    }
    const auto indexes = index_bound(frames, previous_indexes);
    const auto root_bytes =
        AllocationBound(kChunkRootHeaderBytes + 4).add_product(indexes, kChunkRootEntryBytes).value();
    if (!root_bytes || *root_bytes > kMaxCandidateManifestBytes || indexes > kMaxCandidateReferences - frames) {
        return {};
    }
    return AllocationBound(shared_allocation_bound<ChunkRootCommit>() + shared_allocation_bound<ChunkRootManifest>())
        .add(*root_bytes)
        .add(previous_indexes != 0 ? chunk_pin_validation_bound() : 0)

        .add_product(frames + indexes, sizeof(ChunkStageId) + (8 * sizeof(void *)))
        .add_product(indexes, sizeof(ChunkMappingSegmentRef) + sizeof(std::shared_ptr<const ChunkPageBlock>) +
                                  chunk_page_block_allocation_bound())
        .value();
}

std::optional<size_t> ChunkRootCommit::window_allocation_bound(size_t stored_references) noexcept
{
    const auto refs = std::min(stored_references, kChunkMappingSegmentEntryLimit * kChunkPageEntryReferenceLimit);
    const auto bytes =
        kChunkMappingSegmentHeaderBytes + 4 + (kChunkMappingSegmentEntryLimit * kChunkPageEntryBytes) + (16 * refs);
    return detail::AllocationBound(bytes).add(detail::ChunkFixedPackStore::write_allocation_bound(bytes)).value();
}

bool ChunkRootCommit::retire_step() noexcept
{
    for (size_t i = 0; i < 64 && !references_.empty(); ++i) {
        references_.erase(references_.begin());
    }
    for (size_t i = 0; i < 64 && !index_pins_.empty(); ++i) {
        index_pins_.pop_back();
    }
    return references_.empty() && index_pins_.empty();
}

Status ChunkRootCommit::step(bool stop_requested) noexcept
try {
    if (done()) {
        return status_.without_message();
    }
    if (stop_requested && stage_ != Stage::QueryCommit && stage_ != Stage::QueryBegin &&
        stage_ != Stage::QueryPrepare && stage_ != Stage::Abort && stage_ != Stage::QueryAbort &&
        stage_ != Stage::Release) {
        return fail(Status::unavailable("Chunk checkpoint stopped before root commit"));
    }
    return advance();
}
catch (const std::bad_alloc &) {
    return fail(Status::resource_exhausted());
}
catch (...) {
    return fail(Status::internal_error());
}

Status ChunkRootCommit::advance()
{
    switch (stage_) {
    case Stage::Index:
        return index();
    case Stage::Summaries: {
        auto status = prepare_summaries();
        if (status.ok() && root_.summaries) {
            detail::ChunkStageId pin;
            detail::ChunkId      unused;
            status = ids_->next(PagePurpose::kPageIndex, &pin, &unused);
            if (status.ok()) {
                status = pin_chunk_page_block(domain_, *root_.summaries, pin, metadata_, &summary_pack_);
            }
        }
        else if (status.ok() && new_summary_pack_) {
            status = write_chunk_page_block(*new_summary_pack_, summary_bytes_, window_);
            if (status.ok()) {
                summary_pack_ = std::move(new_summary_pack_);
            }
        }
        return status.ok() ? install_summaries() : fail(std::move(status));
    }
    case Stage::Dependencies:
        return dependencies();
    case Stage::Checksum:
        return checksum();
    case Stage::Begin:
        return begin();
    case Stage::Prepare:
        return prepare();
    case Stage::Commit:
        return finish_candidate(true);
    case Stage::Abort:
        return finish_candidate(false);
    case Stage::QueryBegin:
    case Stage::QueryPrepare:
    case Stage::QueryCommit:
    case Stage::QueryAbort:
        return query();
    case Stage::Release:
        return release();
    case Stage::Done:
        return status_.without_message();
    }
    return finish(Status::internal_error());
}

Status ChunkRootCommit::fail(Status status)
{
    if (status_.ok()) {
        status_ = std::move(status);
    }
    if (stage_ == Stage::QueryCommit || stage_ == Stage::QueryBegin || stage_ == Stage::QueryPrepare ||
        stage_ == Stage::QueryAbort || stage_ == Stage::Abort || stage_ == Stage::Release) {
        return finish(status_.without_message(), true);
    }
    if (candidate_started_) {
        stage_ = Stage::Abort;
        return Status::Ok();
    }
    return finish(status_.without_message());
}

Status ChunkRootCommit::finish(Status status, bool uncertain)
{
    if (committed_ && !committed_root_) {
        pending_root_->identity           = root_.identity;
        pending_root_->frame_count        = root_.frame_count;
        pending_root_->stored_references  = root_.stored_references;
        pending_root_->dependency_entries = root_.dependency_entries;
        pending_root_->root_summary       = root_.root_summary;
        pending_root_->summaries          = root_.summaries;
        pending_root_->indexes.swap(root_.indexes);
        committed_root_ = std::move(pending_root_);
    }
    status_    = std::move(status);
    uncertain_ = uncertain;
    stage_     = Stage::Done;
    return status_.without_message();
}
} // namespace crowdb::tree
