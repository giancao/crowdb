// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "allocation_bound.h"
#include "flush_runtime_internal.h"

#include <cassert>
#include <stdexcept>
#include <utility>

namespace crowdb::tree::detail
{
namespace
{
thread_local bool executing_runtime_job = false;

struct RuntimeWorkerScope
{
    RuntimeWorkerScope() : previous(executing_runtime_job)
    {
        executing_runtime_job = true;
    }

    ~RuntimeWorkerScope()
    {
        executing_runtime_job = previous;
    }

    bool previous;
};
} // namespace

bool FlushRuntime::on_worker_thread() noexcept
{
    return executing_runtime_job;
}

void FlushRuntime::State::Receiver::set_value() const noexcept
{
    RuntimeWorkerScope worker_scope;
    auto              *owned   = job;
    auto              *state   = owned->state;
    auto               started = flush_runtime_now_ns();
    auto              &stats   = state->worker_stats[PoolStorage::current_worker_index()];
    State::WorkerStats::add(stats.started, 1);
    owned->lane->queued_.fetch_sub(1, std::memory_order_relaxed);
    if (owned->progress) {
        owned->progress->requested.exchange(false, std::memory_order_acq_rel);
    }
    State::WorkerStats::add(stats.queue_ns, started - owned->queued_at);
    owned->task(owned->context);
    auto progress = std::move(owned->progress);
    auto owner    = std::move(owned->context_owner);
    auto lane     = std::move(owned->lane);
    State::release_job(owned, *lane, progress != nullptr);
    if (progress) {
        progress->complete(owner);
    }
    owner.reset();
    if (progress) {
        progress->finish_work();
    }
    progress.reset();
    // Ownership cleanup still occupies this worker. Count it before publishing
    // completion, otherwise resource samples hide expensive retirement tails.
    State::WorkerStats::add(stats.execute_ns, flush_runtime_now_ns() - started);
    State::WorkerStats::add(stats.completed, 1);
    lane->finish_job();
    // A lane close callback may release its owners after notifying the host.
    // Runtime drain must still see this job until that callback has returned.
    state->finish();
}

void FlushRuntime::Lane::drain() noexcept
{
    auto count = jobs_.load(std::memory_order_acquire);
    while ((count & kJobs) != 0) {
        jobs_.wait(count, std::memory_order_acquire);
        count = jobs_.load(std::memory_order_acquire);
    }
}

bool FlushRuntime::Lane::try_start_job() noexcept
{
    auto count = jobs_.load(std::memory_order_relaxed);
    do {
        if ((count & kClosing) != 0) {
            return false;
        }
    } while (!jobs_.compare_exchange_weak(count, count + 1, std::memory_order_acq_rel, std::memory_order_relaxed));
    return true;
}

void FlushRuntime::Lane::finish_job() noexcept
{
    const auto previous = jobs_.fetch_sub(1, std::memory_order_acq_rel);
    if ((previous & kJobs) == 1) {
        jobs_.notify_all();
        if ((previous & kNotify) != 0) {
            complete_drain();
        }
    }
}

void FlushRuntime::Lane::close_async(AsyncCompletion complete) noexcept
{
    arm_drain(kClosing, std::move(complete));
}

void FlushRuntime::Lane::drain_async(AsyncCompletion complete) noexcept
{
    arm_drain(0, std::move(complete));
}

void FlushRuntime::Lane::arm_drain(size_t flags, AsyncCompletion complete) noexcept
{
    on_drained_         = std::move(complete);
    const auto previous = jobs_.fetch_or(flags | kNotify, std::memory_order_acq_rel);
    assert((previous & kNotify) == 0);
    if ((previous & kJobs) == 0) {
        complete_drain();
    }
}

void FlushRuntime::Lane::complete_drain() noexcept
{
    auto value = jobs_.load(std::memory_order_acquire);
    while ((value & (kJobs | kNotify)) == kNotify) {
        if (jobs_.compare_exchange_weak(value, value & ~kNotify, std::memory_order_acq_rel)) {
            auto done = std::exchange(on_drained_, {});
            done.complete(Status::Ok());
            return;
        }
    }
}

std::optional<size_t> FlushRuntime::allocation_bound(size_t workers) noexcept
{
    if (workers == 0 || workers > UINT16_MAX) {
        return {};
    }
    return AllocationBound(sizeof(State))
        .add(exec::static_thread_pool::allocation_bound(static_cast<uint32_t>(workers)))
        .add_product(workers, PoolStorage::worker_bytes())
        .add_product(workers, sizeof(exec::static_thread_pool::scheduler))
        .add_product(workers, sizeof(State::WorkerStats))
        .add(shared_allocation_bound<State::Activity>())
        .value();
}

FlushRuntime::FlushRuntime(size_t workers, size_t queue_target, std::shared_ptr<AllocationBudget> budget)
{
    if (!allocation_bound(workers)) {
        throw std::invalid_argument("invalid flush runtime worker count");
    }
    state_credit_ = AllocationLease(budget, sizeof(State), AllocationKind::kMetadata);
    state_        = std::make_unique<State>(workers, queue_target, budget);
}

FlushRuntime::~FlushRuntime()
{
    close();
    drain();
}

Status FlushRuntime::try_submit(std::shared_ptr<Lane> lane, Task task, void *context, std::shared_ptr<const void> owner)
{
    if (!lane || task == nullptr) {
        return Status::invalid_argument("flush runtime requires a lane and task");
    }
    auto value = state_->lifecycle->jobs.load(std::memory_order_acquire);
    do {
        if ((value & State::kClosed) != 0) {
            state_->rejected.fetch_add(1, std::memory_order_relaxed);
            return Status::unavailable("flush runtime closed");
        }
    } while (!state_->lifecycle->jobs.compare_exchange_weak(value, value + 1, std::memory_order_acq_rel));

    if (!lane->try_start_job()) {
        state_->rejected.fetch_add(1, std::memory_order_relaxed);
        state_->finish();
        return Status::unavailable("flush runtime lane closed");
    }
    try {
        MetadataAllocator<State::Job> allocator(lane->allocations_);
        auto *job = std::construct_at(allocator.allocate(1), state_.get(), std::move(lane), task, context,
                                      std::shared_ptr<ProgressState>{}, std::move(owner));
        state_->submit(*job);
        return Status::Ok();
    }
    catch (const std::bad_alloc &) {
        state_->rejected.fetch_add(1, std::memory_order_relaxed);
        lane->finish_job();
        state_->finish();
        return Status::resource_exhausted();
    }
}

void FlushRuntime::close() noexcept
{
    state_->lifecycle->jobs.fetch_or(State::kClosed, std::memory_order_acq_rel);
}

void FlushRuntime::drain() noexcept
{
    auto &jobs  = state_->lifecycle->jobs;
    auto  value = jobs.load(std::memory_order_acquire);
    while ((value & State::kJobs) != 0) {
        jobs.wait(value, std::memory_order_acquire);
        value = jobs.load(std::memory_order_acquire);
    }
}

void FlushRuntime::drain_async(AsyncCompletion complete) noexcept
{
    auto activity        = state_->lifecycle;
    activity->on_drained = std::move(complete);
    const auto previous  = activity->jobs.fetch_or(State::kClosed | State::kDrain, std::memory_order_acq_rel);
    assert((previous & State::kDrain) == 0);
    if ((previous & State::kJobs) == 0) {
        activity->complete();
    }
}

void FlushRuntime::stop_workers(AsyncCompletion complete) noexcept
{
    assert(!on_worker_thread());
    assert(state_->lifecycle->jobs.load(std::memory_order_acquire) == (State::kClosed | State::kDrain));
    state_->pool_storage.notify_on_exit(std::move(complete));
    state_->pool.request_stop();
}

FlushRuntime::Snapshot FlushRuntime::snapshot() const noexcept
{
    Snapshot result{};
    uint64_t started = 0;
    for (const auto &worker : state_->worker_stats) {
        result.completed += worker.completed.load(std::memory_order_relaxed);
        started += worker.started.load(std::memory_order_relaxed);
        result.queue_ns += worker.queue_ns.load(std::memory_order_relaxed);
        result.execute_ns += worker.execute_ns.load(std::memory_order_relaxed);
    }
    result.submitted = state_->submitted.load(std::memory_order_relaxed);
    result.rejected  = state_->rejected.load(std::memory_order_relaxed);
    result.queued    = result.submitted - std::min(started, result.submitted);
    result.inflight  = started - std::min(started, result.completed);
    return result;
}

size_t FlushRuntime::worker_count() const noexcept
{
    return state_->worker_count;
}

size_t FlushRuntime::queue_target() const noexcept
{
    return state_->queue_target;
}

} // namespace crowdb::tree::detail
