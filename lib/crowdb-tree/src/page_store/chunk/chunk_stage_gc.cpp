// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_stage_gc.h"

#include "chunk_frame.h"
#include "chunk_physical_registry.h"

namespace crowdb::tree::detail
{
ChunkByteRange stage_range(const ChunkStageRecord &record) noexcept
{
    return {.offset = record.offset, .length = record.capacity};
}

StageRangeRetry stage_range_retry(const ChunkStageRecord &record, const ChunkLayout &layout,
                                  ChunkByteRange *range) noexcept
{
    const uint64_t unit      = kChunkBitmapUnitBytes;
    const uint64_t confirmed = ((layout.acknowledged_bytes + unit - 1) / unit) * unit;
    if (record.offset + record.capacity <= confirmed) {
        return StageRangeRetry::kFailed;
    }
    if (!layout.sealed) {
        return StageRangeRetry::kLater;
    }
    if (record.offset >= confirmed) {
        return StageRangeRetry::kNothing;
    }
    *range = {.offset = record.offset, .length = confirmed - record.offset};
    return StageRangeRetry::kClamped;
}

ChunkStageGcResult reclaim_retired_stage(RootCatalog &catalog, ChunkTransport &transport, uint64_t tree, uint64_t epoch,
                                         ChunkStageId id, const std::shared_ptr<AllocationBudget> &budget,
                                         const std::shared_ptr<ChunkPhysicalRegistry> &registry)
try {
    ChunkStageGcResult result;
    if (!catalog.stage_schema_supported() || !transport.fixed_staging_supported()) {
        result.status = Status::not_supported();
        return result;
    }
    if (epoch < id.owner_epoch) {
        result.status = Status::unavailable("stage belongs to a newer writer");
        return result;
    }
    std::optional<ChunkStageRecord> record{
        ChunkStageRecord{.tree_id             = 0,
                         .id                  = {},
                         .revision            = 0,
                         .chunk_high          = 0,
                         .chunk_low           = 0,
                         .capacity            = 0,
                         .manifest_generation = 0,
                         .purpose             = 0,
                         .state               = ChunkStageState::Reserved,
                         .packs = decltype(ChunkStageRecord::packs)(MetadataAllocator<ChunkStagePack>(budget))}
    };
    result.status = catalog.load_stage(tree, id, &record);
    if (!result.status.ok() || !record) {
        return result;
    }
    if (record->state == ChunkStageState::Retired) {
        if (record->revision == UINT64_MAX) {
            result.status = Status::corruption();
            return result;
        }
        auto deleting = *record;
        ++deleting.revision;
        deleting.state = ChunkStageState::Deleting;
        result.status  = catalog.compare_stage(tree, epoch, record, deleting);
        if (!result.status.ok()) {
            return result;
        }
        record = std::move(deleting);
    }
    if (record->state == ChunkStageState::Deleting) {
        ChunkAllocationIdentity physical;
        result.status = transport.inspect_fixed_allocation({record->chunk_high, record->chunk_low},
                                                           record->id.owner_epoch, &physical);
        if (!result.status.ok() && result.status.code() != Code::kNotFound) {
            return result;
        }
        std::optional<ChunkAllocationIdentity> receipt;
        if (result.status.ok()) {
            receipt = physical;
            if (registry) {
                std::shared_ptr<ChunkPhysicalPack> observed;
                result.status =
                    registry->prepare(record->id, {record->chunk_high, record->chunk_low}, budget, &observed);
                if (result.status.ok()) {
                    result.status = registry->observe(observed, physical, budget);
                }
                if (!result.status.ok()) {
                    return result;
                }
            }
        }
        // No drain precedes marking the range deleted: ChunkDB reuses a
        // strip's space only after the window in which a late write could
        // still arrive.
        const ChunkId chunk{record->chunk_high, record->chunk_low};
        bool          emptied = false;
        if (record->capacity != 0) {
            auto range    = stage_range(*record);
            result.status = transport.delete_chunk_ranges(chunk, std::span(&range, 1), &emptied);
            if (result.status.code() == Code::kUnavailable) {
                ChunkLayout layout;
                if (!transport.query_chunk(chunk, &layout).ok()) {
                    return result;
                }
                switch (stage_range_retry(*record, layout, &range)) {
                case StageRangeRetry::kFailed:
                    return result;
                case StageRangeRetry::kLater:
                    // The stage stays Deleting for the next round.
                    result.status = Status::Ok();
                    return result;
                case StageRangeRetry::kNothing:
                    result.status = Status::Ok();
                    break;
                case StageRangeRetry::kClamped:
                    result.status = transport.delete_chunk_ranges(chunk, std::span(&range, 1), &emptied);
                    break;
                }
            }
            if (!result.status.ok()) {
                return result;
            }
        }
        result.deletion_acknowledged = emptied;
        // The ledger entry is the chunk's: it goes when the chunk holds no
        // strip any more.
        if (registry && emptied) {
            result.status = registry->deleted(record->id, chunk, receipt, budget);
            if (!result.status.ok()) {
                return result;
            }
        }
        if (record->revision == UINT64_MAX) {
            result.status = Status::corruption();
            return result;
        }
        auto reclaimed = *record;
        ++reclaimed.revision;
        reclaimed.state = ChunkStageState::Reclaimed;
        result.status   = catalog.compare_stage(tree, epoch, record, reclaimed);
        if (!result.status.ok()) {
            return result;
        }
        record = std::move(reclaimed);
    }
    if (record->state != ChunkStageState::Reclaimed) {
        result.status = Status::unavailable("stage still protects a live or unresolved pack");
        return result;
    }
    // A persisted Reclaimed record says the stage's range is marked deleted.
    result.status        = catalog.compare_stage(tree, epoch, record, {});
    result.stage_removed = result.status.ok();
    return result;
}
catch (const std::bad_alloc &) {
    return {.status = Status::resource_exhausted()};
}
} // namespace crowdb::tree::detail
