// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_reservation.h"
#include "chunk_page_block.h"
#include "crowdb-common/log.h"

#include <array>
#include <atomic>

namespace crowdb::tree
{
namespace
{
using Open    = detail::ChunkAppendTargets::Open;
using Pending = detail::ChunkAppendTargets::Pending;

// Chunks handled at once. A writer keeps four open; replaced ones are rare.
constexpr size_t kSettledAtOnce = 8;

// Brings ChunkDB's record of the writer's chunks up to what it wrote, in two
// phases. The first advances the cursor of every chunk that is behind; a root
// is published only if all of them got there. The second ends the chunks
// that get no more writes: the replaced ones, and on a close the open ones
// too. A chunk it cannot end stays listed and is tried again with the next
// root; that does not hold the root back. The chunks are independent, so
// their calls run side by side.
struct WriteSettlement : std::enable_shared_from_this<WriteSettlement>
{
    struct Job
    {
        WriteSettlement *owner = nullptr;
        Open             chunk;
    };

    std::shared_ptr<const PageChunkStoreDomain> domain;
    std::shared_ptr<AllocationBudget>           budget;
    AsyncCompletion                             completion;
    bool                                        close  = false;
    bool                                        ending = false;
    std::array<Job, kSettledAtOnce>             jobs;
    size_t                                      count = 0;
    std::atomic<size_t>                         remaining{0};
    std::atomic<bool>                           failed{false};
    // Written by the first job that fails, read once every job is done.
    Status failure;

    detail::ChunkTransportCompletion reply(Job &job, void (*fn)(void *, Status))
    {
        return {.complete_fn = fn, .context = &job, .owner = shared_from_this(), .allocations = budget};
    }

    void finish(Status status) noexcept
    {
        auto done = std::exchange(completion, {});
        done.complete(std::move(status));
    }

    void run() noexcept
    try {
        std::array<Open, kSettledAtOnce> chunks;
        auto                             which = Pending::kUnconfirmed;
        if (ending) {
            which = close ? Pending::kAll : Pending::kReplaced;
        }
        count = domain->append->pending(which, chunks);
        if (count == 0) {
            round_done();
            return;
        }
        for (size_t index = 0; index < count; ++index) {
            jobs[index] = {.owner = this, .chunk = chunks[index]};
        }
        remaining.store(count, std::memory_order_release);
        // A job may finish before the next one starts, and the last one to
        // finish starts what follows, so nothing comes after the loop.
        const auto self  = shared_from_this();
        const auto total = count;
        for (size_t index = 0; index < total; ++index) {
            start(jobs[index]);
        }
    }
    catch (const std::bad_alloc &) {
        finish(Status::resource_exhausted());
    }
    catch (...) {
        finish(Status::internal_error());
    }

    void start(Job &job) noexcept
    try {
        const auto &chunk = job.chunk;
        if (!ending) {
            domain->transport->submit_advance_write(chunk.chunk, chunk.confirmed, chunk.written, reply(job, &advanced));
        }
        else if (chunk.written == 0) {
            // Nothing was written into it, and its allocation may never have arrived.
            domain->transport->submit_delete_chunk(chunk.chunk, reply(job, &ended));
        }
        else if (chunk.confirmed < chunk.written) {
            // Its cursor could not be brought up: a seal would cut off what
            // the writer wrote. ChunkDB's finalizer decides where it ends.
            done(Status::Ok());
        }
        else {
            domain->transport->submit_seal_chunk(chunk.chunk, domain->epoch, chunk.written, reply(job, &ended));
        }
    }
    catch (const std::bad_alloc &) {
        done(ending ? Status::Ok() : Status::resource_exhausted());
    }
    catch (...) {
        done(ending ? Status::Ok() : Status::internal_error());
    }

    static void advanced(void *raw, Status status) noexcept
    {
        auto &job = *static_cast<Job *>(raw);
        if (status.ok()) {
            job.owner->domain->append->confirmed(job.chunk.chunk, job.chunk.written);
        }
        job.owner->done(std::move(status));
    }

    static void ended(void *raw, Status status) noexcept
    {
        auto &job = *static_cast<Job *>(raw);
        if (status.ok()) {
            job.owner->domain->append->closed(job.chunk.chunk);
        }
        else {
            CRB_LOG_WARN("Tree chunk could not be sealed yet: {}", status.to_string());
        }
        job.owner->done(Status::Ok());
    }

    void done(Status status) noexcept
    {
        if (!status.ok() && !failed.exchange(true, std::memory_order_acq_rel)) {
            failure = std::move(status);
        }
        if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            round_done();
        }
    }

    void round_done() noexcept
    {
        if (ending) {
            finish(Status::Ok());
            return;
        }
        if (failed.load(std::memory_order_acquire)) {
            if (!close) {
                finish(std::move(failure));
                return;
            }
            // A closing writer has no root to hold back.
            CRB_LOG_WARN("Tree chunk left open for the finalizer: {}", failure.to_string());
        }
        else if (count == jobs.size()) {
            run(); // More chunks were behind than one round holds.
            return;
        }
        ending = true;
        run();
    }
};

void settle(const std::shared_ptr<const PageChunkStoreDomain> &domain, const std::shared_ptr<AllocationBudget> &budget,
            bool close, AsyncCompletion complete)
try {
    if (!domain || !domain->append) {
        complete.complete(Status::Ok());
        return;
    }
    auto state        = detail::reserved_shared<WriteSettlement>(budget);
    state->domain     = domain;
    state->budget     = budget;
    state->close      = close;
    state->completion = std::move(complete);
    state->run();
}
catch (const std::bad_alloc &) {
    complete.complete(Status::resource_exhausted());
}
} // namespace

Status confirm_chunk_writes(const PageChunkStoreDomain &domain)
{
    if (!domain.append) {
        return Status::Ok();
    }
    std::array<Open, kSettledAtOnce> chunks;
    for (;;) {
        const auto count = domain.append->pending(Pending::kUnconfirmed, chunks);
        for (size_t index = 0; index < count; ++index) {
            const auto &chunk  = chunks[index];
            auto        status = domain.transport->advance_write(chunk.chunk, chunk.confirmed, chunk.written);
            if (!status.ok()) {
                return status;
            }
            domain.append->confirmed(chunk.chunk, chunk.written);
        }
        if (count < chunks.size()) {
            break;
        }
    }
    // A replaced chunk gets no more writes: it is sealed, or deleted if
    // nothing was written into it. One that cannot be sealed yet is tried
    // again with the next root.
    const auto count = domain.append->pending(Pending::kReplaced, chunks);
    for (size_t index = 0; index < count; ++index) {
        const auto &chunk = chunks[index];
        const auto status = chunk.written == 0 ? domain.transport->delete_chunk(chunk.chunk)
                                               : domain.transport->seal_chunk(chunk.chunk, domain.epoch, chunk.written);
        if (status.ok()) {
            domain.append->closed(chunk.chunk);
        }
    }
    return Status::Ok();
}

void submit_confirm_chunk_writes(const std::shared_ptr<const PageChunkStoreDomain> &domain,
                                 const std::shared_ptr<AllocationBudget> &budget, AsyncCompletion complete)
{
    settle(domain, budget, false, std::move(complete));
}

void submit_close_chunk_writes(const std::shared_ptr<const PageChunkStoreDomain> &domain, AsyncCompletion complete)
{
    settle(domain, {}, true, std::move(complete));
}
} // namespace crowdb::tree
