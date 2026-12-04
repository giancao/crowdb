// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "common/test_chunk_root_catalog.h"

#include <functional>

namespace crowdb::tree::test_chunk
{
class TestRootTransport : public detail::ChunkTransport
{
  public:
    explicit TestRootTransport(std::shared_ptr<TestRootCatalog> catalog) : catalog(std::move(catalog))
    {
    }

    std::shared_ptr<TestRootCatalog>                                   catalog;
    detail::MemoryChunkTransport                                       memory;
    std::map<std::array<uint64_t, 2>, detail::ChunkAllocationIdentity> receipts;
    std::function<void()>                                              before_allocate;
    std::function<void()>                                              before_write;
    // The next mirror writes, cursor advances and seals that fail, by count.
    size_t                                                          fail_writes          = 0;
    size_t                                                          fail_advances        = 0;
    size_t                                                          fail_seals           = 0;
    size_t                                                          fail_range_deletions = 0;
    std::function<bool(detail::ChunkTransportCompletion)>           after_allocate_async;
    std::function<bool(uint32_t, detail::ChunkTransportCompletion)> after_write_async;
    std::function<bool(detail::ChunkTransportCompletion)>           after_read_async;
    size_t                                                          writes        = 0;
    size_t                                                          written_bytes = 0;
    // Chunks created, strip appends, cursor advances, seals and range
    // deletions asked for.
    size_t                                                        allocations     = 0;
    size_t                                                        appends         = 0;
    size_t                                                        advances        = 0;
    size_t                                                        seals           = 0;
    size_t                                                        range_deletions = 0;
    std::map<std::array<uint64_t /*unused*/, 2>, detail::ChunkId> ids;

    bool fixed_staging_supported() const noexcept override
    {
        return true;
    }

    Status allocate_fixed_chunk(detail::ChunkId id, uint64_t bytes, uint64_t epoch, PagePurpose purpose) override
    {
        if (before_allocate) {
            before_allocate();
        }
        bool protected_allocation = false;
        for (const auto &[stage, record] : catalog->records) {
            (void)stage;
            protected_allocation |= record.chunk_high == id.high && record.chunk_low == id.low &&
                                    record.state == detail::ChunkStageState::Reserved;
        }
        if (!protected_allocation) {
            return Status::corruption();
        }
        ++allocations;
        detail::ChunkId physical;
        auto            status = memory.allocate_mirror_chunk(bytes, epoch, &physical, purpose);
        if (status.ok()) {
            ids.emplace(std::array{id.high, id.low}, physical);
            receipts.emplace(std::array{id.high, id.low}, detail::ChunkAllocationIdentity{.chunk       = id,
                                                                                          .owner_epoch = epoch,
                                                                                          .created_ms  = physical.low,
                                                                                          .physical_bytes = bytes * 2});
        }
        return status;
    }

    void submit_allocate_fixed_chunk(detail::ChunkId id, uint64_t bytes, uint64_t epoch, PagePurpose purpose,
                                     detail::ChunkTransportCompletion completion) override
    {
        auto status = allocate_fixed_chunk(id, bytes, epoch, purpose);
        if (status.ok() && after_allocate_async && after_allocate_async(completion)) {
            return;
        }
        completion.complete(std::move(status));
    }

    Status inspect_fixed_allocation(detail::ChunkId id, uint64_t epoch,
                                    detail::ChunkAllocationIdentity *out) const override
    {
        auto found = receipts.find({id.high, id.low});
        if (found == receipts.end()) {
            return Status::not_found();
        }
        if (found->second.owner_epoch != epoch) {
            return Status::unavailable();
        }
        *out = found->second;
        return {};
    }

    Status verify_fixed_read_fence(detail::ChunkId /*unused*/, uint32_t /*unused*/,
                                   detail::ChunkIoContext /*unused*/) const override
    {
        return Status::Ok();
    }

    Status write_fixed_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, const uint8_t *data, size_t size,
                              detail::ChunkIoContext /*unused*/) override
    {
        if (before_write) {
            before_write();
        }
        if (fail_writes != 0) {
            --fail_writes;
            return Status::unavailable();
        }
        return write_mirror(id, mirror, offset, data, size);
    }

    void submit_write_fixed_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, const uint8_t *data,
                                   size_t size, detail::ChunkIoContext context,
                                   detail::ChunkTransportCompletion completion) override
    {
        auto status = write_fixed_mirror(id, mirror, offset, data, size, context);
        if (status.ok() && after_write_async && after_write_async(mirror, completion)) {
            return;
        }
        completion.complete(std::move(status));
    }

    Status read_fixed_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, uint8_t *data, size_t size,
                             detail::ChunkIoContext /*unused*/) const override
    {
        return read_mirror(id, mirror, offset, data, size);
    }

    void submit_read_fixed_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, uint8_t *data, size_t size,
                                  detail::ChunkIoContext           context,
                                  detail::ChunkTransportCompletion complete) const override
    {
        auto status = read_fixed_mirror(id, mirror, offset, data, size, context);
        if (status.ok() && after_read_async && after_read_async(complete)) {
            return;
        }
        complete.complete(std::move(status));
    }

    Status write_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, const uint8_t *data, size_t size)
    {
        ++writes;
        written_bytes += size;
        return memory.write_mirror(ids.at({id.high, id.low}), mirror, offset, data, size);
    }

    Status read_mirror(detail::ChunkId id, uint32_t mirror, uint64_t offset, uint8_t *data, size_t size) const
    {
        return memory.read_mirror(ids.at({id.high, id.low}), mirror, offset, data, size);
    }

    Status advance_write(detail::ChunkId id, uint64_t expected, uint64_t bytes) override
    {
        ++advances;
        if (fail_advances != 0) {
            --fail_advances;
            return Status::unavailable();
        }
        return memory.advance_write(ids.at({id.high, id.low}), expected, bytes);
    }

    Status seal_chunk(detail::ChunkId id, uint64_t epoch, uint64_t bytes) override
    {
        ++seals;
        if (fail_seals != 0) {
            --fail_seals;
            return Status::unavailable();
        }
        return memory.seal_chunk(ids.at({id.high, id.low}), epoch, bytes);
    }

    Status append_strips(detail::ChunkId id, uint64_t bytes) override
    {
        ++appends;
        auto status = memory.append_strips(ids.at({id.high, id.low}), bytes);
        if (status.ok()) {
            receipts.at({id.high, id.low}).physical_bytes += bytes * 2;
        }
        return status;
    }

    Status record_written(detail::ChunkId id, uint64_t boundary) override
    {
        return memory.record_written(ids.at({id.high, id.low}), boundary);
    }

    Status delete_chunk_ranges(detail::ChunkId id, std::span<const detail::ChunkByteRange> ranges,
                               bool *chunk_deleted) override
    {
        ++range_deletions;
        if (fail_range_deletions != 0) {
            --fail_range_deletions;
            return Status::unavailable("injected range deletion failure");
        }
        const auto found = ids.find({id.high, id.low});
        if (found == ids.end()) {
            if (chunk_deleted != nullptr) {
                *chunk_deleted = true;
            }
            return Status::Ok();
        }
        return memory.delete_chunk_ranges(found->second, ranges, chunk_deleted);
    }

    // A chunk nothing was written into is given up.
    Status delete_chunk(detail::ChunkId /*unused*/) override
    {
        return Status::Ok();
    }

    Status query_chunk(detail::ChunkId id, detail::ChunkLayout *out) const override
    {
        return memory.query_chunk(ids.at({id.high, id.low}), out);
    }
};

} // namespace crowdb::tree::test_chunk
