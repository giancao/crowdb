// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/chunk_root_retirement.h"

#include "btree/allocation_reservation.h"
#include "crowdb-common/log.h"
#include "page_store/chunk/chunk_fixed_pack.h"
#include "page_store/chunk/chunk_frame.h"

#include <algorithm>

namespace crowdb::tree
{
namespace chunk_retirement
{
namespace
{
bool same_pack(const detail::ChunkFixedPackRef &left, const detail::ChunkFixedPackRef &right) noexcept
{
    return left.chunk == right.chunk && left.offset == right.offset;
}
} // namespace

void replaced_segments(const ChunkRootManifest &older, const ChunkRootManifest &newer, std::vector<Replaced> *out)
{
    out->clear();
    size_t next = 0;
    for (size_t index = 0; index < older.indexes.size(); ++index) {
        const auto &segment = older.indexes[index];
        // Both directories are in page order and their ranges do not overlap.
        while (next < newer.indexes.size() && newer.indexes[next].last_page < segment.first_page) {
            ++next;
        }
        size_t count   = 0;
        bool   carried = false;
        for (auto at = next; at < newer.indexes.size() && newer.indexes[at].first_page <= segment.last_page; ++at) {
            carried = carried || same_pack(newer.indexes[at].pack, segment.pack);
            ++count;
        }
        if (!carried) {
            out->push_back({.older = index, .newer = next, .count = count});
        }
    }
}

Source source(const ChunkRootManifest &older, const ChunkRootManifest &newer, const Replaced &segment) noexcept
{
    if (segment.count == 0) {
        return Source::kEverything;
    }
    const auto &old   = older.indexes[segment.older];
    const auto &taker = newer.indexes[segment.newer];
    return segment.count == 1 && taker.first_page >= old.first_page && taker.first_page <= old.last_page
             ? Source::kMarks
             : Source::kCompare;
}

detail::ChunkByteRange pack_range(const detail::ChunkFixedPackRef &pack) noexcept
{
    return {.offset = pack.offset, .length = detail::chunk_allocated_length(pack.length, pack.purpose)};
}
} // namespace chunk_retirement

using chunk_retirement::Source;

ChunkRootRetirement::ChunkRootRetirement(ConstructionKey /*unused*/, std::shared_ptr<const PageChunkStoreDomain> domain,
                                         uint64_t caught_up, std::shared_ptr<AllocationBudget> budget)
    : domain_(std::move(domain)),
      budget_(std::move(budget)),
      caught_up_(caught_up),
      root_bytes_(MetadataAllocator<uint8_t>(budget_)),
      bytes_(detail::ReservationAllocator<uint8_t>(budget_))
{
}

Status ChunkRootRetirement::create(std::shared_ptr<const PageChunkStoreDomain> domain, uint64_t caught_up,
                                   std::shared_ptr<AllocationBudget> budget, std::shared_ptr<ChunkRootRetirement> *out,
                                   SparsePageStrips *candidates)
try {
    if (!domain || !domain->catalog || !domain->transport || !budget || out == nullptr || *out) {
        return Status::invalid_argument();
    }
    *out =
        detail::reserved_shared<ChunkRootRetirement>(budget, ConstructionKey{}, std::move(domain), caught_up, budget);
    (*out)->candidates_ = candidates;
    return Status::Ok();
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}

template <ChunkRootRetirement::Step step> AsyncCompletion ChunkRootRetirement::then()
{
    return {.context = this,
            .complete_fn =
                +[](void *raw, Status status) { static_cast<ChunkRootRetirement *>(raw)->run<step>(status); },
            .owner       = shared_from_this(),
            .allocations = budget_};
}

template <ChunkRootRetirement::Step step> detail::ChunkTransportCompletion ChunkRootRetirement::transport_then()
{
    return {.complete_fn =
                +[](void *raw, Status status) { static_cast<ChunkRootRetirement *>(raw)->run<step>(status); },
            .context     = this,
            .owner       = shared_from_this(),
            .allocations = budget_};
}

// A reply arrives on whatever thread the catalog or the transport completes
// on; nothing it throws may escape into that caller.
template <ChunkRootRetirement::Step step> void ChunkRootRetirement::run(Status &status) noexcept
try {
    (this->*step)(std::move(status));
}
catch (const std::bad_alloc &) {
    fail(Status::resource_exhausted());
}
catch (...) {
    fail(Status::internal_error());
}

void ChunkRootRetirement::step_done(Status status)
{
    auto done = std::exchange(completion_, {});
    done.complete(std::move(status));
}

// The manifests of the retired roots are still stored, so the next run goes
// through them again.
void ChunkRootRetirement::fail(Status status)
{
    phase_       = Phase::kDone;
    result_.more = true;
    step_done(std::move(status));
}

void ChunkRootRetirement::submit_step(bool stopped, AsyncCompletion complete) noexcept
try {
    completion_ = std::move(complete);
    if (stopped) {
        fail(Status::unavailable());
        return;
    }
    switch (phase_) {
    case Phase::kList:
        domain_->catalog->submit_retired_roots(domain_->tree, &first_, &end_, then<&ChunkRootRetirement::listed>());
        return;
    case Phase::kOlder:
        root_bytes_.clear();
        domain_->catalog->submit_load_retiring_root(domain_->tree, generation_, &root_bytes_,
                                                    then<&ChunkRootRetirement::older_loaded>());
        return;
    case Phase::kNewer:
        root_bytes_.clear();
        domain_->catalog->submit_load_retiring_root(domain_->tree, generation_ + 1, &root_bytes_,
                                                    then<&ChunkRootRetirement::newer_loaded>());
        return;
    case Phase::kSegment:
        segment();
        return;
    case Phase::kClear:
        clear();
        return;
    case Phase::kForget:
        forget();
        return;
    case Phase::kDone:
        step_done(Status::Ok());
        return;
    }
}
catch (const std::bad_alloc &) {
    fail(Status::resource_exhausted());
}
catch (...) {
    fail(Status::internal_error());
}

void ChunkRootRetirement::listed(Status status)
{
    if (status.code() == Code::kNotSupported) {
        // This host forgets a root as it retires it.
        phase_ = Phase::kDone;
        step_done(Status::Ok());
        return;
    }
    if (!status.ok()) {
        fail(std::move(status));
        return;
    }
    generation_ = first_;
    processed_  = first_;
    floor_      = first_;
    phase_      = first_ < end_ ? Phase::kOlder : Phase::kDone;
    step_done(Status::Ok());
}

Status ChunkRootRetirement::decode_root(uint64_t generation, std::shared_ptr<ChunkRootManifest> *out)
{
    auto root   = detail::reserved_shared<ChunkRootManifest>(budget_, budget_);
    auto status = decode_chunk_root(root_bytes_, domain_->tree, generation, root.get());
    if (status.ok()) {
        *out = std::move(root);
    }
    return status;
}

// What cannot be read as written leaves this root's places to the stage
// level: it is forgotten without clearing. Anything else is a failure of
// the run, which the next one repeats.
void ChunkRootRetirement::unreadable(Status status)
{
    if (status.code() != Code::kCorruption) {
        fail(std::move(status));
        return;
    }
    CRB_LOG_WARN("Tree root {} is retired without clearing its pages: {}", generation_, status.to_string());
    places_.resize(root_places_);
    next_root();
}

void ChunkRootRetirement::older_loaded(Status status)
{
    if (status.code() == Code::kNotFound) {
        // A generation without a root left nothing behind.
        older_.reset();
        next_root();
        return;
    }
    if (status.ok()) {
        status = decode_root(generation_, &older_);
    }
    if (!status.ok()) {
        older_.reset();
        unreadable(std::move(status));
        return;
    }
    phase_ = Phase::kNewer;
    step_done(Status::Ok());
}

void ChunkRootRetirement::newer_loaded(Status status)
{
    if (status.code() == Code::kNotFound) {
        // Without the root after it nothing says which places it kept.
        newer_.reset();
        next_root();
        return;
    }
    if (status.ok()) {
        status = decode_root(generation_ + 1, &newer_);
    }
    if (!status.ok()) {
        newer_.reset();
        unreadable(std::move(status));
        return;
    }
    plan();
}

void ChunkRootRetirement::add(const detail::ChunkFixedPackRef &pack)
{
    places_.push_back({.chunk = pack.chunk, .range = chunk_retirement::pack_range(pack)});
}

void ChunkRootRetirement::plan()
{
    replaced_.clear();
    root_places_ = places_.size();
    // A page the Tree holds in memory may still read a place that a root
    // later than the one it has caught up with dropped.
    if (generation_ + 1 > caught_up_) {
        next_root();
        return;
    }
    chunk_retirement::replaced_segments(*older_, *newer_, &replaced_);
    for (const auto &replaced : replaced_) {
        add(older_->indexes[replaced.older].pack);
    }
    if (older_->summaries && (!newer_->summaries || newer_->summaries->chunk != older_->summaries->chunk ||
                              newer_->summaries->offset != older_->summaries->offset)) {
        add(*older_->summaries);
    }
    segment_     = 0;
    meeting_     = 0;
    marks_tried_ = false;
    kept_.clear();
    if (replaced_.empty()) {
        ++cleared_;
        next_root();
        return;
    }
    phase_ = Phase::kSegment;
    step_done(Status::Ok());
}

void ChunkRootRetirement::next_root()
{
    processed_ = generation_ + 1;
    ++generation_;
    ++roots_;
    // The root after the one just handled is the next one to retire.
    older_ = std::move(newer_);
    newer_.reset();
    if (generation_ < end_ && roots_ < kMaxRoots && places_.size() < kMaxRanges) {
        phase_ = older_ ? Phase::kNewer : Phase::kOlder;
    }
    else {
        std::ranges::sort(places_, [](const Place &left, const Place &right) {
            return std::tie(left.chunk.high, left.chunk.low, left.range.offset) <
                   std::tie(right.chunk.high, right.chunk.low, right.range.offset);
        });
        clear_at_ = 0;
        phase_    = Phase::kClear;
    }
    step_done(Status::Ok());
}

template <ChunkRootRetirement::Step next> void ChunkRootRetirement::read(const ChunkRootManifest &root, size_t index)
{
    const auto pack = root.indexes[index].pack;
    if (pack.length > kChunkMappingSegmentWindowBytes) {
        unreadable(Status::corruption("Chunk mapping segment exceeds its window"));
        return;
    }
    bytes_.resize(pack.length);
    // The references of the two roots keep both segments: neither root is
    // forgotten before this run ends.
    const detail::ChunkFixedPackStore reader(domain_->tree, domain_->epoch, domain_->mirrors, domain_->catalog,
                                             domain_->transport);
    reader.submit_read_into(pack, budget_, bytes_, then<next>());
}

void ChunkRootRetirement::segment()
{
    const auto &work = replaced_[segment_];
    switch (chunk_retirement::source(*older_, *newer_, work)) {
    case Source::kMarks:
        if (!marks_tried_) {
            read<&ChunkRootRetirement::marks_read>(*newer_, work.newer);
            return;
        }
        [[fallthrough]];
    case Source::kCompare:
        if (meeting_ < work.count) {
            read<&ChunkRootRetirement::meeting_read>(*newer_, work.newer + meeting_);
            return;
        }
        [[fallthrough]];
    case Source::kEverything:
        read<&ChunkRootRetirement::replaced_read>(*older_, work.older);
        return;
    }
}

Status ChunkRootRetirement::decode_entries(const ChunkRootManifest &root, size_t index, std::vector<Listed> *out)
{
    uint64_t count  = 0;
    size_t   offset = 0;
    auto     status = decode_chunk_mapping_segment_header(bytes_, root.identity, index, &count, &offset);
    for (uint64_t entry = 0; status.ok() && entry < count; ++entry) {
        ChunkPageEntry page;
        status = decode_chunk_page_entry(bytes_, &offset, &page);
        if (status.ok()) {
            out->push_back({.page   = page.page_id,
                            .chunk  = page.pack.chunk,
                            .offset = page.pack.offset,
                            .length = page.pack.length});
        }
    }
    return status;
}

void ChunkRootRetirement::segment_done()
{
    ++segment_;
    meeting_     = 0;
    marks_tried_ = false;
    kept_.clear();
    if (segment_ == replaced_.size()) {
        ++cleared_;
        next_root();
        return;
    }
    step_done(Status::Ok());
}

void ChunkRootRetirement::marks_read(Status status)
{
    ChunkPageMarks marks;
    uint64_t       written_by = 0;
    if (status.ok()) {
        ++result_.segments_read;
        status = decode_chunk_page_marks(bytes_, &written_by, &marks);
    }
    if (!status.ok()) {
        unreadable(std::move(status));
        return;
    }
    // The marks of a segment describe the segment its writer took over from:
    // that is the retired root's only when the root right after wrote it.
    if (marks.known && written_by == generation_ + 1) {
        for (const auto &mark : marks.span()) {
            places_.push_back({
                .chunk = mark.chunk,
                .range = {.offset = mark.offset,
                          .length = detail::chunk_allocated_length(mark.length, PagePurpose::kBtreePage)}
            });
        }
        segment_done();
        return;
    }
    // Compare instead. This segment is the only one that meets the replaced
    // one, and it is already read.
    status = decode_entries(*newer_, replaced_[segment_].newer, &kept_);
    if (!status.ok()) {
        unreadable(std::move(status));
        return;
    }
    marks_tried_ = true;
    meeting_     = 1;
    step_done(Status::Ok());
}

void ChunkRootRetirement::meeting_read(Status status)
{
    if (status.ok()) {
        ++result_.segments_read;
        status = decode_entries(*newer_, replaced_[segment_].newer + meeting_, &kept_);
    }
    if (!status.ok()) {
        unreadable(std::move(status));
        return;
    }
    ++meeting_;
    step_done(Status::Ok());
}

void ChunkRootRetirement::replaced_read(Status status)
{
    std::vector<Listed> listed;
    if (status.ok()) {
        ++result_.segments_read;
        status = decode_entries(*older_, replaced_[segment_].older, &listed);
    }
    if (!status.ok()) {
        unreadable(std::move(status));
        return;
    }
    // A place stays while the newer root lists the same page there.
    for (const auto &page : listed) {
        const bool kept = std::ranges::any_of(kept_, [&](const Listed &other) {
            return other.page == page.page && other.chunk == page.chunk && other.offset == page.offset;
        });
        if (!kept) {
            places_.push_back({
                .chunk = page.chunk,
                .range = {.offset = page.offset,
                          .length = detail::chunk_allocated_length(page.length, PagePurpose::kBtreePage)}
            });
        }
    }
    segment_done();
}

// One request per chunk carries every range of the run in that chunk:
// neighbours and repeats merged, and a second request only when there are
// more ranges than one may carry.
void ChunkRootRetirement::clear()
{
    if (clear_at_ == places_.size()) {
        phase_ = Phase::kForget;
        forget();
        return;
    }
    const auto chunk = places_[clear_at_].chunk;
    ranges_.clear();
    auto at = clear_at_;
    for (; at < places_.size() && places_[at].chunk == chunk; ++at) {
        const auto &range = places_[at].range;
        if (!ranges_.empty() && range.offset <= ranges_.back().offset + ranges_.back().length) {
            auto &last  = ranges_.back();
            last.length = std::max(last.length, range.offset + range.length - last.offset);
            continue;
        }
        if (ranges_.size() == detail::kMaxChunkRangesPerDelete) {
            break;
        }
        ranges_.push_back(range);
    }
    clear_end_     = at;
    chunk_deleted_ = false;
    domain_->transport->submit_delete_chunk_ranges(chunk, ranges_,
                                                   {.chunk_deleted = &chunk_deleted_, .candidates = candidates_},
                                                   transport_then<&ChunkRootRetirement::cleared>());
}

void ChunkRootRetirement::cleared(Status status)
{
    if (!status.ok()) {
        fail(std::move(status));
        return;
    }
    ++result_.range_deletions;
    result_.ranges_cleared += ranges_.size();
    for (const auto &range : ranges_) {
        result_.bytes_cleared += range.length;
    }
    clear_at_ = clear_end_;
    step_done(Status::Ok());
}

void ChunkRootRetirement::forget()
{
    if (processed_ <= floor_) {
        finish();
        return;
    }
    domain_->catalog->submit_forget_roots(domain_->tree, processed_, &forgotten_, then<&ChunkRootRetirement::forgot>());
}

void ChunkRootRetirement::forgot(Status status)
{
    if (!status.ok()) {
        fail(std::move(status));
        return;
    }
    // One call carries a bounded batch. No progress means a single root is
    // more than a call carries; the host has to be asked again later.
    const bool progress = forgotten_ > floor_;
    if (progress) {
        result_.roots_forgotten += forgotten_ - floor_;
        floor_ = forgotten_;
    }
    if (progress && floor_ < processed_ && ++forgets_ < kMaxRoots) {
        step_done(Status::Ok());
        return;
    }
    finish();
}

void ChunkRootRetirement::finish()
{
    result_.roots_cleared = cleared_;
    result_.more          = floor_ < end_;
    phase_                = Phase::kDone;
    step_done(Status::Ok());
}
} // namespace crowdb::tree
