// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "common/test_stage_catalog.h"

#include <gtest/gtest.h>

#include <functional>

namespace crowdb::tree::detail
{
class TestFixedTransport final : public ChunkTransport
{
  public:
    explicit TestFixedTransport(std::shared_ptr<TestStageCatalog> catalog) : catalog(std::move(catalog))
    {
    }

    std::shared_ptr<TestStageCatalog> catalog;
    MemoryChunkTransport              memory;
    bool                              unknown_allocate = false;
    bool                              fail_fence       = false;
    bool                              fail_write       = false;
    size_t                            allocations      = 0;

    uint64_t                                      physical_epoch = 1;
    std::function<void()>                         before_drain;
    std::function<bool(ChunkTransportCompletion)> after_drain_async;
    bool                                          absent_after_delete = false;
    bool                                          fail_drain          = false;
    mutable size_t                                drains              = 0;
    bool                                          unknown_delete      = false;
    bool                                          physically_deleted  = false;
    size_t                                        deletions           = 0;
    // Range deletions: how many were asked for, the ranges of the last one,
    // and whether marking them leaves the chunk with a strip.
    size_t                                        range_deletions = 0;
    std::vector<ChunkByteRange>                   last_ranges;
    bool                                          ranges_leave_chunk = false;
    bool                                          fail_range_delete  = false;
    std::function<void()>                         before_range_delete;
    std::function<bool(ChunkTransportCompletion)> after_range_delete_async;

    [[nodiscard]] Status drain_fixed_chunk(ChunkId /*unused*/) const override
    {
        ++drains;
        if (before_drain) {
            before_drain();
        }
        if (physically_deleted && absent_after_delete) {
            return Status::not_found();
        }
        return fail_drain ? Status::unavailable() : Status::Ok();
    }

    void submit_drain_fixed_chunk(ChunkId chunk, ChunkTransportCompletion complete) const override
    {
        auto status = drain_fixed_chunk(chunk);
        if (status.ok() && after_drain_async && after_drain_async(complete)) {
            return;
        }
        complete.complete(std::move(status));
    }

    Status inspect_fixed_allocation(ChunkId id, uint64_t epoch, ChunkAllocationIdentity *out) const override
    {
        if (physically_deleted && absent_after_delete) {
            return Status::not_found();
        }
        if (epoch != physical_epoch) {
            return Status::unavailable();
        }
        *out = {.chunk = id, .owner_epoch = epoch, .created_ms = 1, .physical_bytes = 8192};
        return Status::Ok();
    }

    Status delete_chunk(ChunkId /*id*/) override
    {
        ++deletions;
        physically_deleted = true;
        return unknown_delete ? Status::unavailable() : Status::Ok();
    }

    Status delete_chunk_ranges(ChunkId /*id*/, std::span<const ChunkByteRange> ranges, bool *chunk_deleted) override
    {
        ++range_deletions;
        last_ranges.assign(ranges.begin(), ranges.end());
        if (before_range_delete) {
            before_range_delete();
        }
        if (fail_range_delete) {
            return Status::unavailable();
        }
        physically_deleted = physically_deleted || !ranges_leave_chunk;
        if (chunk_deleted != nullptr) {
            *chunk_deleted = !ranges_leave_chunk;
        }
        return unknown_delete ? Status::unavailable() : Status::Ok();
    }

    void submit_delete_chunk_ranges(ChunkId chunk, std::span<const ChunkByteRange> ranges, bool *chunk_deleted,
                                    ChunkTransportCompletion complete) override
    {
        auto status = delete_chunk_ranges(chunk, ranges, chunk_deleted);
        if (status.ok() && after_range_delete_async && after_range_delete_async(complete)) {
            return;
        }
        complete.complete(std::move(status));
    }

    bool fixed_staging_supported() const noexcept override
    {
        return true;
    }

    Status allocate_fixed_chunk(ChunkId id, uint64_t capacity, uint64_t epoch, PagePurpose purpose) override
    {
        if (!catalog->record.has_value()) {
            ADD_FAILURE() << "allocation submitted before its durable stage";
            return Status::corruption();
        }
        EXPECT_EQ(catalog->record->state, ChunkStageState::Reserved);
        EXPECT_EQ(catalog->record->chunk_high, id.high);
        EXPECT_EQ(catalog->record->chunk_low, id.low);
        ++allocations;
        ChunkId result;
        auto    status = memory.allocate_mirror_chunk(capacity, epoch, &result, purpose);
        EXPECT_EQ(result, id);
        return unknown_allocate ? Status::unavailable() : status;
    }

    [[nodiscard]] Status verify_fixed_read_fence(ChunkId /*unused*/, uint32_t /*unused*/,
                                                 ChunkIoContext /*unused*/) const override
    {
        return fail_fence ? Status::not_supported() : Status::Ok();
    }

    Status write_fixed_mirror(ChunkId id, uint32_t mirror, uint64_t offset, const uint8_t *data, size_t length,
                              ChunkIoContext /*unused*/) override
    {
        return write_mirror(id, mirror, offset, data, length);
    }

    Status read_fixed_mirror(ChunkId id, uint32_t mirror, uint64_t offset, uint8_t *data, size_t length,
                             ChunkIoContext /*unused*/) const override
    {
        return read_mirror(id, mirror, offset, data, length);
    }

    Status write_mirror(ChunkId id, uint32_t mirror, uint64_t offset, const uint8_t *data, size_t length)
    {
        return fail_write ? Status::unavailable() : memory.write_mirror(id, mirror, offset, data, length);
    }

    Status advance_write(ChunkId id, uint64_t expected, uint64_t bytes) override
    {
        return memory.advance_write(id, expected, bytes);
    }

    Status read_mirror(ChunkId id, uint32_t mirror, uint64_t offset, uint8_t *data, size_t length) const
    {
        return memory.read_mirror(id, mirror, offset, data, length);
    }

    Status query_chunk(ChunkId id, ChunkLayout *out) const override
    {
        return memory.query_chunk(id, out);
    }

    Status seal_chunk(ChunkId id, uint64_t epoch, uint64_t bytes) override
    {
        return memory.seal_chunk(id, epoch, bytes);
    }

    Status append_strips(ChunkId id, uint64_t bytes) override
    {
        return memory.append_strips(id, bytes);
    }

    Status record_written(ChunkId id, uint64_t boundary) override
    {
        return memory.record_written(id, boundary);
    }
};
} // namespace crowdb::tree::detail
