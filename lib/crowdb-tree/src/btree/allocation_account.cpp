// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "allocation_account.h"

#include <algorithm>
#include <cassert>
#include <limits>

namespace crowdb::tree::detail
{
AllocationAccount::AllocationAccount(std::shared_ptr<ResourceBudget::Account> account, BudgetClass category,
                                     bool ongoing)
    : retirement_(account ? account->retirement_.lock() : nullptr),
      work_(account ? account->work_metrics() : nullptr),
      resources_(account ? account->resource_metrics() : nullptr),
      account_(std::move(account)),
      category_(category),
      ongoing_(ongoing),
      domain_(ResourceBudget::allocation_domain(account_))
{
}

void AllocationAccount::leave() noexcept
{
    const auto old = ingress_.fetch_sub(1, std::memory_order_acq_rel);
    if ((old & kClosed) != 0) {
        ingress_.notify_one();
    }
}

RetirementCompletion AllocationAccount::retirement_started() noexcept
{
    const auto entered = ingress_.fetch_add(1, std::memory_order_acq_rel);
    auto       account = (entered & kClosed) == 0 ? account_ : nullptr;
    leave();
    if (!account) {
        return {};
    }
    account->start_retirement();
    return {.owner = account, .finish = [](const void *raw) noexcept {
                static_cast<const ResourceBudget::Account *>(raw)->finish_retirement();
            }};
}

bool AllocationAccount::claim(size_t bytes) noexcept
{
    return claim(bytes, ongoing_);
}

bool AllocationAccount::belongs_to(const std::shared_ptr<ResourceBudget::Account> &account) noexcept
{
    const auto entered = ingress_.fetch_add(1, std::memory_order_acq_rel);
    const bool matches = (entered & kClosed) == 0 && account_ == account;
    leave();
    return matches;
}

bool AllocationAccount::claim_ongoing(size_t bytes) noexcept
{
    return claim(bytes, true);
}

bool AllocationAccount::claim(size_t bytes, bool ongoing) noexcept
{
    const auto entered = ingress_.fetch_add(1, std::memory_order_acq_rel);
    if ((entered & kClosed) != 0) {
        leave();
        return false;
    }
    auto current = allocated_.load(std::memory_order_relaxed);
    while (bytes <= std::numeric_limits<size_t>::max() - current) {
        if (!allocated_.compare_exchange_weak(current, current + bytes, std::memory_order_acq_rel)) {
            continue;
        }
        const bool accepted = !account_ || ResourceBudget::claim_allocation(account_, category_, bytes, ongoing);
        if (!accepted) {
            allocated_.fetch_sub(bytes, std::memory_order_relaxed);
        }
        leave();
        return accepted;
    }
    leave();
    return false;
}

void AllocationAccount::apply_release(size_t bytes, ResourceBudget::Wakeup *later) noexcept
{
    if (bytes == 0) {
        return;
    }
    [[maybe_unused]] const auto old = allocated_.fetch_sub(bytes, std::memory_order_relaxed);
    assert(old >= bytes);
    ResourceBudget::release_allocation(account_, category_, bytes, later);
}

void AllocationAccount::release(size_t bytes) noexcept
{
    release(bytes, nullptr, nullptr);
}

void AllocationAccount::release(size_t bytes, Hook hook, void *context) noexcept
{
    // A transfer waits for this access to end, so nothing in it may run a
    // budget waiter's completion: the waiters are woken after leave().
    ResourceBudget::Wakeup wakeup;
    const auto             entered = ingress_.fetch_add(1, std::memory_order_acq_rel);
    if (hook != nullptr) {
        hook(context, Step::kReleaseEntered, 0);
    }
    if ((entered & kClosed) != 0) {
        pending_release_.fetch_add(bytes, std::memory_order_relaxed);
        ingress_.fetch_or(kDirty, std::memory_order_release);
    }
    else {
        apply_release(bytes, &wakeup);
    }
    leave();
    wakeup.deliver();
}

void AllocationAccount::apply_record(size_t kind, size_t bytes, bool acquired) noexcept
{
    if (bytes == 0) {
        return;
    }
    if (acquired) {
        physical_[kind].fetch_add(bytes, std::memory_order_relaxed);
    }
    else {
        [[maybe_unused]] const auto old = physical_[kind].fetch_sub(bytes, std::memory_order_relaxed);
        assert(old >= bytes);
    }
    ResourceBudget::record_allocation(account_, static_cast<AllocationKind>(kind), bytes, acquired);
}

void AllocationAccount::record_allocation(AllocationKind kind, size_t bytes, bool acquired) noexcept
{
    const auto index = static_cast<size_t>(kind);
    if (kind == AllocationKind::kUnknown || index >= kKinds) {
        return;
    }
    const auto entered = ingress_.fetch_add(1, std::memory_order_acq_rel);
    if ((entered & kClosed) != 0) {
        (acquired ? pending_acquired_[index] : pending_freed_[index]).fetch_add(bytes, std::memory_order_relaxed);
        ingress_.fetch_or(kDirty, std::memory_order_release);
    }
    else {
        apply_record(index, bytes, acquired);
    }
    leave();
}

void AllocationAccount::reopen(Hook hook, void *context) noexcept
{
    // Woken on return, once the account accepts claims again.
    ResourceBudget::Wakeup wakeup;
    for (;;) {
        ingress_.fetch_and(~kDirty, std::memory_order_acq_rel);
        for (size_t kind = 1; kind < kKinds; ++kind) {
            apply_record(kind, pending_acquired_[kind].exchange(0, std::memory_order_acq_rel), true);
            if (hook != nullptr) {
                hook(context, Step::kAcquiredDrained, kind);
            }
            const auto freed = pending_freed_[kind].exchange(0, std::memory_order_acq_rel);
            const auto known = physical_[kind].load(std::memory_order_relaxed);
            apply_record(kind, std::min(freed, known), false);
            if (freed > known) {
                // An acquire record can arrive after its exchange but before
                // the matching free exchange. Keep the unmatched free until
                // the next pass instead of exposing an unsigned underflow.
                pending_freed_[kind].fetch_add(freed - known, std::memory_order_relaxed);
                ingress_.fetch_or(kDirty, std::memory_order_release);
            }
        }
        apply_release(pending_release_.exchange(0, std::memory_order_acq_rel), &wakeup);
        if (hook != nullptr) {
            hook(context, Step::kBeforeReopen, 0);
        }
        uint64_t expected = kClosed;
        if (ingress_.compare_exchange_strong(expected, 0, std::memory_order_release, std::memory_order_acquire)) {
            return;
        }
        if ((expected & kActive) != 0) {
            if (hook != nullptr) {
                hook(context, Step::kWaitForWriter, 0);
            }
            ingress_.wait(expected, std::memory_order_acquire);
        }
    }
}

Status AllocationAccount::rebind(std::shared_ptr<ResourceBudget::Account> account)
{
    return rebind(std::move(account), nullptr, nullptr);
}

Status AllocationAccount::rebind(std::shared_ptr<ResourceBudget::Account> account, Hook hook, void *context)
{
    const auto *current_domain = domain();
    if (!account || (current_domain != nullptr && ResourceBudget::allocation_domain(account) != current_domain)) {
        return Status::invalid_argument("backend metadata belongs to another host; reopen the backend object");
    }
    // Close first, then wait for the accesses already inside. One that enters
    // after the close only records a delta, so it is not waited for.
    auto seen = ingress_.load(std::memory_order_acquire);
    do {
        if ((seen & kClosed) != 0) {
            return Status::unavailable("backend metadata is being bound to another Tree");
        }
    } while (
        !ingress_.compare_exchange_weak(seen, seen | kClosed, std::memory_order_acq_rel, std::memory_order_acquire));
    for (auto now = seen | kClosed; (now & kActive) != 0; now = ingress_.load(std::memory_order_acquire)) {
        if (hook != nullptr) {
            hook(context, Step::kWaitForEntered, 0);
        }
        ingress_.wait(now, std::memory_order_acquire);
    }
    const auto *closed_domain = domain();
    if (closed_domain != nullptr && ResourceBudget::allocation_domain(account) != closed_domain) {
        reopen(nullptr, nullptr);
        return Status::invalid_argument("backend metadata belongs to another host; reopen the backend object");
    }
    if (hook != nullptr) {
        hook(context, Step::kClosed, 0);
    }
    std::array<size_t, kKinds> physical{};
    for (size_t kind = 0; kind < kKinds; ++kind) {
        physical[kind] = physical_[kind].load(std::memory_order_relaxed);
    }
    // The waiters of the old account are woken after the reopen below.
    ResourceBudget::Wakeup wakeup;
    const bool             moved =
        ResourceBudget::transfer_allocation(account_, account, category_, allocated_.load(), physical, &wakeup);
    if (moved) {
        account_ = std::move(account);
        domain_.store(ResourceBudget::allocation_domain(account_), std::memory_order_release);
    }
    if (hook != nullptr) {
        hook(context, Step::kTransferred, 0);
    }
    reopen(hook, context);
    wakeup.deliver();
    return moved ? Status::Ok() : Status::resource_exhausted("new Tree cannot adopt backend metadata capacity");
}
} // namespace crowdb::tree::detail
