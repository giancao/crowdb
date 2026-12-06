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

// An open chunk whose lease ran out is not this writer's any more: nothing
// more goes into it, and the next batch of its pipe starts a new chunk
// without first failing here.
void give_up_lost_chunks(const PageChunkStoreDomain &domain)
{
    std::array<Open, kSettledAtOnce> chunks;
    const auto                       count = domain.append->pending(Pending::kAll, chunks);
    for (size_t index = 0; index < count; ++index) {
        if (!chunks[index].replaced && !chunks[index].broken && domain.transport->abandoned(chunks[index].chunk)) {
            domain.append->abandon(chunks[index].chunk);
        }
    }
}

// Ends the writer's chunks that get no more writes: the replaced ones, and on
// a close the open ones too. The writer knows where it wrote, so it seals
// there; ChunkDB is told nothing about a chunk that stays open, whose record
// may be far behind. A chunk that cannot be ended stays listed and is tried
// again with the next root; that does not hold a root back. The chunks are
// independent, so their calls run side by side.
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
    bool                                        close = false;
    std::array<Job, kSettledAtOnce>             jobs;
    std::atomic<size_t>                         remaining{0};

    detail::ChunkTransportCompletion reply(Job &job, void (*fn)(void *, Status))
    {
        return {.complete_fn = fn, .context = &job, .owner = shared_from_this(), .allocations = budget};
    }

    void finish() noexcept
    {
        auto done = std::exchange(completion, {});
        done.complete(Status::Ok());
    }

    void run() noexcept
    try {
        give_up_lost_chunks(*domain);
        std::array<Open, kSettledAtOnce> chunks;
        const auto count = domain->append->pending(close ? Pending::kAll : Pending::kReplaced, chunks);
        if (count == 0) {
            finish();
            return;
        }
        for (size_t index = 0; index < count; ++index) {
            jobs[index] = {.owner = this, .chunk = chunks[index]};
        }
        remaining.store(count, std::memory_order_release);
        // A job may finish before the next one starts, and the last one to
        // finish completes the settlement, so nothing comes after the loop.
        const auto self = shared_from_this();
        for (size_t index = 0; index < count; ++index) {
            start(jobs[index]);
        }
    }
    catch (...) {
        // Nothing here holds a root back: what was not ended is tried again.
        finish();
    }

    void start(Job &job) noexcept
    try {
        const auto &chunk = job.chunk;
        if (domain->transport->abandoned(chunk.chunk)) {
            // Its lease ran out, so this writer is not its owner any more and
            // does not seal it: ChunkDB's own task finds where it ends.
            domain->append->closed(chunk.chunk);
            done();
        }
        else if (chunk.written == 0) {
            // Nothing was written into it, and its allocation may never have arrived.
            domain->transport->submit_delete_chunk(chunk.chunk, reply(job, &ended));
        }
        else {
            domain->transport->submit_seal_chunk(chunk.chunk, domain->epoch, chunk.written, reply(job, &ended));
        }
    }
    catch (...) {
        done();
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
        job.owner->done();
    }

    void done() noexcept
    {
        if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            finish();
        }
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
    give_up_lost_chunks(domain);
    // A replaced chunk gets no more writes: it is sealed where its writer
    // wrote, or deleted if nothing was written into it. One that cannot be
    // sealed yet is tried again with the next root.
    std::array<Open, kSettledAtOnce> chunks;
    const auto                       count = domain.append->pending(Pending::kReplaced, chunks);
    for (size_t index = 0; index < count; ++index) {
        const auto &chunk = chunks[index];
        if (domain.transport->abandoned(chunk.chunk)) {
            // Not this writer's to seal any more.
            domain.append->closed(chunk.chunk);
            continue;
        }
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
