// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/local_checkpoint.h"

namespace crowdb::tree
{
namespace
{
bool valid_set(const LocalRootSet &set, const ExtentLedgerLimits &domain)
{
    uint64_t previous = 0;
    for (const auto &image : set.roots) {
        if (!image || image->root.snapshot_seq <= previous || image->root.snapshot_seq > set.commit_seq ||
            (!image->pages && !image->retained)) {
            return false;
        }
        previous = image->root.snapshot_seq;
        if (image->pages && (!image->metadata || image->root.last_applied_slot != image->pages->coverage ||
                             (!image->pages->frames.empty() && image->pages->page_store_id != domain.page_store_id))) {
            return false;
        }
    }
    // Only the newest root is opened; a commit compares against its pages.
    return set.commit_seq != 0 && (set.roots.empty() || set.roots.back()->pages);
}
} // namespace

Status LocalCheckpointRegistry::create(std::shared_ptr<ExtentLedger> ledger, std::shared_ptr<AllocationBudget> metadata,
                                       RootRetentionPolicy policy, std::shared_ptr<const LocalRootSet> current,
                                       std::shared_ptr<const LocalRootSet>       previous,
                                       std::shared_ptr<LocalCheckpointRegistry> *out)
{
    const auto prepaid = std::dynamic_pointer_cast<detail::AllocationReservation>(metadata);
    if (!ledger || out == nullptr || ledger->limits().iu_size == 0 ||
        ledger->limits().region_begin < snapshot::region_base_for(ledger->limits().iu_size) ||
        (prepaid && prepaid->category() == detail::BudgetClass::kIo) ||
        (current && !valid_set(*current, ledger->limits())) || (previous && !current)) {
        return Status::invalid_argument();
    }
    try {
        auto registry = detail::reserved_construct<LocalCheckpointRegistry>(
            metadata, [](auto *storage) { ::new (static_cast<void *>(storage)) LocalCheckpointRegistry; });
        registry->ledger_   = std::move(ledger);
        registry->policy_   = policy;
        registry->current_  = std::move(current);
        registry->previous_ = std::move(previous);
        registry->publish();
        *out = std::move(registry);
    }
    catch (const std::bad_alloc &) {
        return Status::resource_exhausted();
    }
    return Status::Ok();
}

void LocalCheckpointRegistry::publish() noexcept
{
    const auto current = pin_roots();
    if (!current) {
        return;
    }
    commit_sequence_  = current->commit_seq;
    const auto &roots = current->roots;
    if (!roots.empty()) {
        const auto &newest = *roots.back();
        generation_        = newest.pages->generation;
        sequence_.store(newest.root.snapshot_seq, std::memory_order_release);
        coverage_.store(newest.root.last_applied_slot, std::memory_order_release);
        // A changed generation may restart coverage, so the first root is not
        // necessarily the lowest.
        uint64_t lowest = UINT64_MAX;
        for (const auto &root : roots) {
            lowest = std::min(lowest, root->root.last_applied_slot);
        }
        oldest_coverage_.store(lowest, std::memory_order_release);
    }
    root_count_.store(roots.size(), std::memory_order_release);
    // Retirement removes a prefix; manual selection can also remove a suffix.
    // Equal directory and summaries references protect the same storage.
    bool pinned = false;
    if (previous_ && !roots.empty()) {
        const auto &oldest = roots.front()->root;
        const auto &newest = roots.back()->root;
        if (!previous_->roots.empty() && previous_->roots.back()->root.snapshot_seq > newest.snapshot_seq) {
            pinned = true;
        }
        for (const auto &retired : previous_->roots) {
            if (pinned || retired->root.snapshot_seq >= oldest.snapshot_seq) {
                break;
            }
            if (retired->root.segdir_addr != oldest.segdir_addr ||
                retired->root.summaries_addr != oldest.summaries_addr) {
                pinned = true;
                break;
            }
        }
    }
    retired_pinned_.store(pinned, std::memory_order_release);
}

Status LocalCheckpointRegistry::begin(uint64_t coverage, uint64_t generation, uint64_t *sequence) noexcept
{
    if (busy_.exchange(true, std::memory_order_acq_rel)) {
        return Status::unavailable();
    }
    if (uncertain_.load(std::memory_order_acquire) || generation < generation_ ||
        (generation == generation_ && coverage < coverage_.load()) || commit_sequence_ == UINT64_MAX) {
        busy_.store(false, std::memory_order_release);
        return Status::unavailable();
    }
    *sequence = commit_sequence_ + 1;
    return Status::Ok();
}

void LocalCheckpointRegistry::touched(std::shared_ptr<const LocalRootSet> candidate) noexcept
{
    candidate_ = std::move(candidate);
    uncertain_.store(true, std::memory_order_release);
}

void LocalCheckpointRegistry::finish(std::shared_ptr<const LocalRootSet> candidate, bool committed) noexcept
{
    if (committed) {
        // The set named by the overwritten commit record is released here.
        previous_ = current_.exchange(std::move(candidate), std::memory_order_acq_rel);
        publish();
        candidate_.reset();
        uncertain_.store(false, std::memory_order_release);
    }
    busy_.store(false, std::memory_order_release);
}
} // namespace crowdb::tree
