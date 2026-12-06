// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "btree/inline_function.h"
#include "chunk_page_block.h"
#include "crowdb-tree/config.h"

namespace crowdb::tree
{
// One Tree's bounded hints from completed range retirement. Immutable snapshots
// let the checkpoint keep exactly its input while collection observes later replies.
class SparsePageStrips
{
  public:
    using Strip    = ChunkStripExclusions::Strip;
    using Snapshot = std::shared_ptr<const ChunkStripExclusions>;
    using Remove   = detail::InlineFunction<bool(const Strip &)>;

    SparsePageStrips(PageRelocationOptions options, std::shared_ptr<AllocationBudget> budget, uint64_t opened_ms)
        : options(options),
          budget(std::move(budget)),
          last_ms_(opened_ms)
    {
    }

    const PageRelocationOptions             options;
    const std::shared_ptr<AllocationBudget> budget;
    [[nodiscard]] static uint64_t           now_ms() noexcept;
    [[nodiscard]] bool                      due(uint64_t now) const noexcept;
    [[nodiscard]] Snapshot                  select(uint64_t now) noexcept;
    void                                    update(std::span<const Strip> additions, const Remove &remove) noexcept;
    void                                    completed(const Snapshot &selected) noexcept;

  private:
    detail::AtomicSharedPtr<const ChunkStripExclusions> pending_;
    std::atomic<uint64_t>                               last_ms_;
};
} // namespace crowdb::tree
