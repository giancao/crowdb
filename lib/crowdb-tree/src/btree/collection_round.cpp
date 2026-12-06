// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/collection_round.h"

#include "btree/allocation_bound.h"
#include "page_store/chunk/page_chunk_store_state.h"

namespace crowdb::tree
{
namespace
{
// One identity per tree is enough: the host records the pin under the tree
// and one round runs at a time. It is fixed, so whoever owns the tree next
// releases what a round that never ended left pinned.
constexpr detail::ChunkRoundPin kRoundPin{.high = 0x6763'2d72'6f75'6e64, .low = 1};
} // namespace

struct CollectionRound::State : std::enable_shared_from_this<State>
{
    enum class Phase : uint8_t {
        kPublished,
        kPersistent,
        kMark,
        kRelease,
        kDone,
    };

    PublicationCoordinator              *publisher = nullptr;
    std::shared_ptr<PageChunkStoreState> page_store_state;
    std::shared_ptr<detail::RootCatalog> catalog;
    uint64_t                             tree = 0;
    PageLoadBudget                       budget;
    Mark                                 mark;
    std::shared_ptr<PublicationRequest>  request;
    CollectionRoundRoots                 roots;
    CollectionRoundResult                result;
    Phase                                phase = Phase::kPublished;
    // The first failure after the persistent roots were fixed. The round
    // still releases its pin and reports this afterwards.
    Status          failure;
    bool            owns_gate = false;
    AsyncCompletion completion;

    using Step = void (State::*)(Status);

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

    template <Step step> AsyncCompletion then()
    {
        return {.context     = this,
                .complete_fn = +[](void *raw, Status status) { (static_cast<State *>(raw)->*step)(std::move(status)); },
                .owner       = shared_from_this(),
                .allocations = budget.bytes};
    }

    // Hands the step back to the runner, which starts the next one unless
    // this one failed or the round is done.
    void step_done(Status status)
    {
        auto done = std::exchange(completion, {});
        done.complete(std::move(status));
    }

    // Ends the round. The mappings held pages for the round only.
    void end(Status status)
    {
        roots = {};
        request.reset();
        phase = Phase::kDone;
        release_gate();
        step_done(failure.ok() ? std::move(status) : std::exchange(failure, {}));
    }

    void submit_step(bool stopped, AsyncCompletion complete)
    {
        completion = std::move(complete);
        if (stopped && phase != Phase::kRelease) {
            if (failure.ok()) {
                failure = Status::unavailable();
            }
            // A stopped round does not start its mark.
            phase = Phase::kRelease;
        }
        switch (phase) {
        case Phase::kPublished:
            request->on_done = [this](PublicationResult answer) { published(std::move(answer.status)); };
            if (!publisher->try_submit(request)) {
                end(Status::unavailable());
            }
            // Accepted: the answer may already have started the next step.
            return;
        case Phase::kPersistent:
            fix_persistent();
            return;
        case Phase::kMark:
            if (mark) {
                mark(roots, then<&State::marked>());
                return;
            }
            phase = Phase::kRelease;
            [[fallthrough]];
        case Phase::kRelease:
            if (!roots.persistent.pinned) {
                end(Status::Ok());
                return;
            }
            detail::submit_release_chunk_roots(catalog, tree, kRoundPin, then<&State::end>());
            return;
        case Phase::kDone:
            step_done(Status::Ok());
            return;
        }
    }

    void published(Status status)
    {
        if (!status.ok()) {
            end(std::move(status));
            return;
        }
        roots.published           = std::move(request->retained->roots);
        result.published_mappings = roots.published.size();
        phase                     = Phase::kPersistent;
        step_done(Status::Ok());
    }

    void fix_persistent()
    {
        const auto current = page_store_state->root_generation.load(std::memory_order_acquire);
        if (current == 0) {
            // Nothing was ever persisted, so the store keeps no root.
            phase = Phase::kMark;
            step_done(Status::Ok());
            return;
        }
        detail::submit_retain_chunk_roots(catalog, tree, current, kRoundPin, &roots.persistent,
                                          then<&State::persistent_fixed>());
    }

    void persistent_fixed(Status status)
    {
        if (!status.ok()) {
            // What a failed start may have left pinned is released by the
            // start of the next round.
            end(std::move(status));
            return;
        }
        result.persistent_roots = roots.persistent.generations.size();
        result.roots_retired    = roots.persistent.retired;
        phase                   = Phase::kMark;
        step_done(Status::Ok());
    }

    void marked(Status status)
    {
        if (!status.ok() && failure.ok()) {
            failure = std::move(status);
        }
        phase = Phase::kRelease;
        step_done(Status::Ok());
    }

    [[nodiscard]] bool done() const noexcept
    {
        return phase == Phase::kDone;
    }
};

size_t CollectionRound::allocation_bound() noexcept
{
    return detail::shared_allocation_bound<State>() + detail::shared_allocation_bound<CollectionRound>() +
           detail::shared_allocation_bound<PublicationRequest>() + detail::shared_allocation_bound<RetainedMappings>() +
           ChunkProtocolOperation::allocation_bound();
}

Status CollectionRound::create(PublicationCoordinator &publisher, std::shared_ptr<PageChunkStoreState> page_store_state,
                               std::shared_ptr<AsyncPageStore> store, std::shared_ptr<detail::FlushRuntime> runtime,
                               std::shared_ptr<detail::FlushRuntime::Lane> lane, PageLoadBudget budget, Mark mark,
                               std::shared_ptr<CollectionRound> *out)
try {
    if (!page_store_state || !page_store_state->domain || !page_store_state->domain->catalog || !store ||
        !budget.bytes || out == nullptr || *out) {
        return Status::invalid_argument();
    }
    auto state               = detail::reserved_shared<State>(budget.bytes);
    state->publisher         = &publisher;
    state->catalog           = page_store_state->domain->catalog;
    state->tree              = page_store_state->domain->tree;
    state->page_store_state  = std::move(page_store_state);
    state->budget            = budget;
    state->mark              = std::move(mark);
    state->request           = detail::reserved_shared<PublicationRequest>(budget.bytes, budget.bytes);
    state->request->retained = detail::reserved_shared<RetainedMappings>(budget.bytes);
    if (state->page_store_state->needs_recovery.load(std::memory_order_acquire) ||
        state->page_store_state->collection_active.exchange(true, std::memory_order_acq_rel)) {
        return Status::unavailable();
    }
    state->owns_gate = true;
    auto operation   = detail::reserved_construct<CollectionRound>(
        budget.bytes, [&](auto *storage) { ::new (static_cast<void *>(storage)) CollectionRound(state); });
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

detail::CallbackSender CollectionRound::sender() noexcept
{
    return protocol_->sender();
}

const CollectionRoundResult &CollectionRound::result() const noexcept
{
    return state_->result;
}

void CollectionRound::request_stop() noexcept
{
    protocol_->request_stop();
}
} // namespace crowdb::tree
