// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// One round of the independent collection: the roots whose pages it must
// treat as live, fixed at its start and held to its end.

#pragma once

#include "btree/tree_root.h"
#include "page_store/chunk/chunk_protocol_operation.h"
#include "page_store/chunk/chunk_root_retention.h"

namespace crowdb::tree
{
struct PageChunkStoreState;

// The roots a round fixes before it marks anything.
struct CollectionRoundRoots
{
    // Every publication that some in-memory root still comes from, oldest
    // first, the current root last. Taken before the persistent roots are
    // listed: a root persisted after this answer was cut from a publication
    // the answer already holds, and one persisted before it is in the list.
    std::vector<RetainedRoot> published;
    // The persistent roots the store keeps, the oldest pinned for the round.
    detail::ChunkRetainedRoots persistent;
};

struct CollectionRoundResult
{
    // Publications that in-memory roots held when the round started.
    uint64_t published_mappings = 0;
    // Persistent roots the store kept after the round asked it to retire.
    uint64_t persistent_roots = 0;
    uint64_t roots_retired    = 0;
};

class CollectionRound
{
    struct State;

  public:
    // The work between fixing the roots and letting them go. It runs once,
    // with the roots held. Whatever it reports, the round releases its pin
    // before it ends and then reports the failure.
    using Mark = detail::InlineFunction<void(const CollectionRoundRoots &, AsyncCompletion)>;

    static Status create(PublicationCoordinator &publisher, std::shared_ptr<PageChunkStoreState> page_store_state,
                         std::shared_ptr<AsyncPageStore> store, std::shared_ptr<detail::FlushRuntime> runtime,
                         std::shared_ptr<detail::FlushRuntime::Lane> lane, PageLoadBudget budget, Mark mark,
                         std::shared_ptr<CollectionRound> *out);
    [[nodiscard]] static size_t                allocation_bound() noexcept;
    [[nodiscard]] detail::CallbackSender       sender() noexcept;
    [[nodiscard]] const CollectionRoundResult &result() const noexcept;
    void                                       request_stop() noexcept;

  private:
    explicit CollectionRound(std::shared_ptr<State> state) : state_(std::move(state))
    {
    }

    std::shared_ptr<State>                  state_;
    std::shared_ptr<ChunkProtocolOperation> protocol_;
};
} // namespace crowdb::tree
