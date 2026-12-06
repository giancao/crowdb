// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "chunk_root_catalog.h"

#include <span>

namespace crowdb::tree
{
class ChunkPhysicalRegistry;
}

namespace crowdb::tree::detail
{
struct ChunkStageGcResult
{
    Status status;
    bool   deletion_acknowledged = false;
    bool   stage_removed         = false;
};

// The range of its chunk a stage owns, whatever it got to write there.
ChunkByteRange stage_range(const ChunkStageRecord &record) noexcept;

// What to do with a stage's range that ChunkDB would not mark deleted.
enum class StageRangeRetry : uint8_t {
    kFailed,  // the cursor covers the range: the refusal had another cause
    kLater,   // the chunk is open and its cursor has not reached the range
    kNothing, // the chunk was sealed below the range: it holds none of it
    kClamped, // the chunk was sealed inside the range: `range` is what it holds
};
StageRangeRetry stage_range_retry(const ChunkStageRecord &record, const ChunkLayout &layout,
                                  ChunkByteRange *range) noexcept;

// Retirement is a separate ownership decision. This finite page store step only
// consumes a durably retired identity; time, absence, or a write error alone
// never authorize reclamation.
//
// A stage is reclaimed by marking the range it owns deleted; ChunkDB frees
// the space. The chunk is never deleted here: its writer puts other stages
// into it. ChunkDB only marks what lies below the chunk's cursor. A range
// above it waits for the next round while the chunk is open, and is dropped
// once the chunk is sealed below it.
ChunkStageGcResult reclaim_retired_stage(RootCatalog &catalog, ChunkTransport &transport, uint64_t tree, uint64_t epoch,
                                         ChunkStageId id, const std::shared_ptr<AllocationBudget> &budget = {},
                                         const std::shared_ptr<ChunkPhysicalRegistry> &registry = {});

void submit_reclaim_retired_stage(std::shared_ptr<RootCatalog> catalog, std::shared_ptr<ChunkTransport> transport,
                                  uint64_t tree, uint64_t epoch, ChunkStageId id,
                                  std::shared_ptr<AllocationBudget>      budget,
                                  std::shared_ptr<ChunkPhysicalRegistry> registry, ChunkStageGcResult *out,
                                  AsyncCompletion complete, SparsePageStrips *candidates = nullptr);
} // namespace crowdb::tree::detail
