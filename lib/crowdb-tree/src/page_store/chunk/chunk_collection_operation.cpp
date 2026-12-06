// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_collection_operation.h"

#include "btree/allocation_bound.h"
#include "page_chunk_store_state.h"
#include "snapshot/chunk_root_retirement.h"

namespace crowdb::tree
{
struct ChunkCollectionOperation::State : std::enable_shared_from_this<State>
{
    std::shared_ptr<PageChunkStoreState> page_store_state;
    PageLoadBudget                       budget;
    detail::ChunkCollectionProgress      progress;
    size_t                               steps = 0;
    // The first step asks the host to retire old roots. The roots it retired
    // stay stored until the retirement has cleared what they leave behind
    // and had the host forget them; the sweeps follow.
    enum class Phase : uint8_t { kRetire, kRetirement, kSweep };
    Phase                                phase = Phase::kRetire;
    std::shared_ptr<ChunkRootRetirement> retirement;
    bool                                 owns_gate = false;
    AsyncCompletion                      completion;

    ~State()
    {
        release_gate();
        if (budget.reservation()) {
            budget.reservation()->seal();
        }
        if (budget.io) {
            budget.io->seal();
        }
    }

    void release_gate() noexcept
    {
        if (owns_gate) {
            owns_gate = false;
            page_store_state->collection_active.store(false, std::memory_order_release);
            page_store_state.reset();
        }
    }

    static void completed(void *raw, Status status)
    {
        auto &self = *static_cast<State *>(raw);
        ++self.steps;
        if (!status.ok() || self.done()) {
            self.release_gate();
        }
        auto done = std::exchange(self.completion, {});
        done.complete(std::move(status));
    }

    // Ends one step that is not a sweep. A failure ends the collection.
    void advance(Phase next, Status status)
    {
        phase = next;
        if (!status.ok()) {
            release_gate();
        }
        auto done = std::exchange(completion, {});
        done.complete(std::move(status));
    }

    static void retirement_asked(void *raw, Status status)
    {
        static_cast<State *>(raw)->advance(Phase::kRetirement, std::move(status));
    }

    static void retirement_stepped(void *raw, Status status)
    {
        auto &self = *static_cast<State *>(raw);
        self.advance(self.retirement->done() ? Phase::kSweep : Phase::kRetirement, std::move(status));
    }

    void submit_step(bool stopped, AsyncCompletion complete)
    {
        if (stopped) {
            release_gate();
            complete.complete(Status::unavailable());
            return;
        }
        completion         = std::move(complete);
        const auto &domain = *page_store_state->domain;
        const auto  then   = [this](AsyncCompleteFn next) {
            return AsyncCompletion{
                .context = this, .complete_fn = next, .owner = shared_from_this(), .allocations = budget.bytes};
        };
        if (phase == Phase::kRetire) {
            // A stage leaves only after every root that references it has
            // left. Nothing else on a running Tree asks the host to let old
            // roots go, so the collection asks before it sweeps; the host's
            // retention policy and pins decide how many leave. It never asks
            // past the root the Tree's own pages in memory have caught up
            // with: a page that still reads the place an older root lists
            // keeps that root, the way a reader's generation pin does.
            const auto current = page_store_state->root_generation.load(std::memory_order_acquire);
            const auto bound =
                std::min(current, page_store_state->caught_up_generation.load(std::memory_order_acquire));
            if (bound != 0) {
                domain.catalog->submit_reclaim_before(domain.tree, bound, &progress.roots_retired,
                                                      then(&retirement_asked));
                return;
            }
            // Nothing was ever persisted, so the store keeps no root; or the
            // store has roots and may only finish what an earlier collection
            // retired.
            phase = current == 0 ? Phase::kSweep : Phase::kRetirement;
        }
        if (phase == Phase::kRetirement) {
            // Also goes through the roots an earlier collection retired and
            // did not get to forget. The references a retired root holds are
            // released when the host forgets it; the stage sweep below then
            // finds the stages that lost their last root.
            if (!retirement) {
                auto status = ChunkRootRetirement::create(
                    page_store_state->domain, page_store_state->caught_up_generation.load(std::memory_order_acquire),
                    budget.bytes, &retirement, page_store_state->sparse_strips.get());
                if (!status.ok()) {
                    advance(Phase::kSweep, std::move(status));
                    return;
                }
            }
            retirement->submit_step(false, then(&retirement_stepped));
            return;
        }
        page_store_state->collector.candidates = page_store_state->sparse_strips.get();
        page_store_state->collector.submit_step(
            domain.catalog, domain.transport, domain.tree, domain.epoch, budget.bytes, &progress,
            domain.physical_registry,
            {.context = this, .complete_fn = &completed, .owner = shared_from_this(), .allocations = budget.bytes});
    }

    [[nodiscard]] bool done() const noexcept
    {
        // The retirement request is not a sweep step: at least one sweep step
        // runs after it, and it does not count against the eight.
        return steps == 8 || (steps != 0 && !progress.more);
    }
};

size_t ChunkCollectionOperation::allocation_bound() noexcept
{
    return detail::shared_allocation_bound<State>() + detail::shared_allocation_bound<ChunkCollectionOperation>() +
           detail::shared_allocation_bound<ChunkRootRetirement>() + ChunkProtocolOperation::allocation_bound() +
           detail::ChunkCollector::allocation_bound();
}

Status ChunkCollectionOperation::create(std::shared_ptr<PageChunkStoreState>        page_store_state,
                                        std::shared_ptr<AsyncPageStore>             store,
                                        std::shared_ptr<detail::FlushRuntime>       runtime,
                                        std::shared_ptr<detail::FlushRuntime::Lane> lane, PageLoadBudget budget,
                                        std::shared_ptr<ChunkCollectionOperation> *out)
try {
    if (!page_store_state || !store || !budget.bytes || out == nullptr || *out) {
        return Status::invalid_argument();
    }
    auto state              = detail::reserved_shared<State>(budget.bytes);
    state->page_store_state = std::move(page_store_state);
    state->budget           = budget;
    if (state->page_store_state->needs_recovery.load(std::memory_order_acquire) ||
        state->page_store_state->collection_active.exchange(true, std::memory_order_acq_rel)) {
        return Status::unavailable();
    }
    state->owns_gate = true;
    auto operation   = detail::reserved_construct<ChunkCollectionOperation>(
        budget.bytes, [&](auto *storage) { ::new (static_cast<void *>(storage)) ChunkCollectionOperation(state); });
    auto status = ChunkProtocolOperation::create_async(
        std::move(store), std::move(runtime), std::move(lane), budget, state,
        [state](bool stopped, AsyncCompletion complete) { state->submit_step(stopped, std::move(complete)); },
        [state] { return state->done(); }, &operation->protocol_);
    if (status.ok()) {
        *out = std::move(operation);
    }
    return status;
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}

detail::CallbackSender ChunkCollectionOperation::sender() noexcept
{
    return protocol_->sender();
}

const detail::ChunkCollectionProgress &ChunkCollectionOperation::result() const noexcept
{
    return state_->progress;
}

ChunkRootRetirementResult ChunkCollectionOperation::retirement() const noexcept
{
    return state_->retirement ? state_->retirement->result() : ChunkRootRetirementResult{};
}

void ChunkCollectionOperation::request_stop() noexcept
{
    protocol_->request_stop();
}
} // namespace crowdb::tree
