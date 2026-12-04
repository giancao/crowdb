// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "chunk_collector.h"
#include "chunk_protocol_operation.h"
#include "snapshot/chunk_root_retirement.h"

namespace crowdb::tree
{
struct PageChunkStoreState;

class ChunkCollectionOperation
{
    struct State;

  public:
    static Status create(std::shared_ptr<PageChunkStoreState> page_store_state, std::shared_ptr<AsyncPageStore> store,
                         std::shared_ptr<detail::FlushRuntime>       runtime,
                         std::shared_ptr<detail::FlushRuntime::Lane> lane, PageLoadBudget budget,
                         std::shared_ptr<ChunkCollectionOperation> *out);
    [[nodiscard]] static size_t                          allocation_bound() noexcept;
    [[nodiscard]] detail::CallbackSender                 sender() noexcept;
    [[nodiscard]] const detail::ChunkCollectionProgress &result() const noexcept;
    // What retiring roots cleared in this collection.
    [[nodiscard]] ChunkRootRetirementResult retirement() const noexcept;
    void                                    request_stop() noexcept;

  private:
    explicit ChunkCollectionOperation(std::shared_ptr<State> state) : state_(std::move(state))
    {
    }

    std::shared_ptr<State>                  state_;
    std::shared_ptr<ChunkProtocolOperation> protocol_;
};
} // namespace crowdb::tree
