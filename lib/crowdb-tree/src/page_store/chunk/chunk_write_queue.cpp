// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_write_queue.h"

#include "chunk_frame.h"
#include "chunk_physical_registry.h"
#include "crowdb-common/log.h"
#include "page_store/local/scheduled_page_store.h"

namespace crowdb::tree
{
struct ChunkWriteQueue::Request
{
    std::shared_ptr<Request>            queued_owner;
    Request                            *next = nullptr;
    std::shared_ptr<ScheduledPageStore> store;
    std::shared_ptr<ChunkPageBlock>     page_block;
    std::span<const uint8_t>            input;
    AsyncCompletion                     complete;
};

struct ChunkWriteQueue::Batch
{
    std::shared_ptr<ChunkWriteQueue> queue;
    Request                         *head = nullptr;
    size_t                           pipe = 0;
    // Bytes the batch takes from its chunk, and where they go when the
    // writer keeps chunks open.
    size_t                   bytes = 0;
    detail::ChunkAppendPlace place;
    bool                     appended = false;

    void write(AsyncCompletion complete)
    {
        auto       &first  = *head->page_block;
        const auto &domain = *first.domain;
        auto        status = domain.catalog->protection()->check_read_owner();
        if (!status.ok()) {
            complete.complete(std::move(status));
            return;
        }
        std::vector<detail::ChunkFixedPackStore::Write, MetadataAllocator<detail::ChunkFixedPackStore::Write>> inputs{
            MetadataAllocator<detail::ChunkFixedPackStore::Write>(queue->metadata_)};
        // This pipe's open chunk takes the batch behind the previous one. The
        // chunk the first member reserved an id for is only created when the
        // open one cannot take it.
        appended = static_cast<bool>(domain.append);
        if (appended) {
            place = domain.append->place(pipe, first.pack.purpose, bytes, first.pack.chunk, domain.max_chunk_bytes);
        }
        const auto chunk = appended ? place.chunk : first.pack.chunk;
        for (auto *item = head; item != nullptr; item = item->next) {
            auto &page_block = *item->page_block;
            // Every member shares the writer pin. Its final owner releases the
            // entire allocation; dropping one page cannot expose its peers.
            page_block.pin        = first.pin;
            page_block.pack.stage = first.pack.stage;
            page_block.pack.chunk = chunk;
            inputs.push_back({.input = item->input, .out = &page_block.pack});
        }
        first.pin->arm();
        detail::ChunkFixedPackStore store(domain.tree, domain.epoch, domain.mirrors, domain.catalog, domain.transport,
                                          domain.physical_registry);
        if (appended) {
            store.submit_append_many(first.pack.stage, place, first.pack.purpose, inputs, queue->metadata_,
                                     std::move(complete), &first.physical, first.physical_budget);
        }
        else {
            store.submit_write_many(first.pack.stage, first.pack.chunk, first.pack.purpose, inputs, queue->metadata_,
                                    std::move(complete), &first.physical, first.physical_budget);
        }
    }

    void finish(Status status) noexcept
    {
        const auto physical = head->page_block->physical;
        for (auto *item = head; item != nullptr; item = item->next) {
            item->page_block->physical         = physical;
            item->page_block->physical_metrics = ChunkPhysicalRegistry::extent(physical);
        }
        if (status.ok()) {
            status = head->page_block->domain->catalog->protection()->check_read_owner();
        }
        if (appended) {
            // The next batch of this pipe goes behind this one, or, after a
            // failure, into a new chunk.
            const auto purpose = head->page_block->pack.purpose;
            if (status.ok()) {
                head->page_block->domain->append->written(pipe, purpose, place, bytes);
            }
            else {
                head->page_block->domain->append->failed(pipe, purpose, place);
            }
        }
        queue->active_[pipe].store(false, std::memory_order_release);
        while (head != nullptr) {
            auto *item = head;
            head       = head->next;
            auto owner = std::move(item->queued_owner);
            try {
                item->complete.complete(status);
            }
            catch (...) {
                CRB_LOG_ERROR("Chunk write completion receiver threw");
            }
        }
        queue->wake();
    }

    static void completed(void *raw, Status status)
    {
        static_cast<Batch *>(raw)->finish(std::move(status));
    }
};

void ChunkWriteQueue::push(Request *request) noexcept
{
    auto *head = pending_.load(std::memory_order_relaxed);
    do {
        request->next = head;
    } while (!pending_.compare_exchange_weak(head, request, std::memory_order_release, std::memory_order_relaxed));
}

void ChunkWriteQueue::submit(std::shared_ptr<ScheduledPageStore> store, std::shared_ptr<ChunkPageBlock> page_block,
                             std::span<const uint8_t> input, AsyncCompletion complete)
try {
    if (!page_block || !page_block->domain || !complete ||
        !chunk_page_block_matches(*page_block, page_block->domain->page_store_id, input.size()) ||
        page_block->pack.stage.owner_epoch != page_block->domain->epoch ||
        detail::chunk_allocated_length(input.size(), page_block->pack.purpose) > page_block->domain->max_chunk_bytes) {
        complete.complete(Status::invalid_argument("write requires one reserved Chunk pack"));
        return;
    }
    auto request          = std::allocate_shared<Request>(MetadataAllocator<Request>(metadata_));
    request->store        = std::move(store);
    request->page_block   = std::move(page_block);
    request->input        = input;
    request->complete     = std::move(complete);
    request->queued_owner = request;
    push(request.get());
    wake();
}
catch (const std::bad_alloc &) {
    complete.complete(Status::resource_exhausted("Chunk write queue allocation failed"));
}

void ChunkWriteQueue::wake() noexcept
{
    for (size_t pipe = 0; pipe < active_.size(); ++pipe) {
        start(pipe);
    }
}

void ChunkWriteQueue::start(size_t pipe) noexcept
{
    if (active_[pipe].exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    auto *incoming = pending_.exchange(nullptr, std::memory_order_acquire);
    if (incoming == nullptr) {
        active_[pipe].store(false, std::memory_order_release);
        if (pending_.load(std::memory_order_acquire) != nullptr) {
            start(pipe);
        }
        return;
    }
    // Reverse the producer stack so an old queued page is never starved.
    Request *ordered = nullptr;
    while (incoming != nullptr) {
        auto *next     = incoming->next;
        incoming->next = ordered;
        ordered        = incoming;
        incoming       = next;
    }
    std::shared_ptr<Batch> batch;
    try {
        batch        = std::allocate_shared<Batch>(MetadataAllocator<Batch>(metadata_));
        batch->queue = weak_from_this().lock();
        batch->pipe  = pipe;
    }
    catch (const std::bad_alloc &) {
        active_[pipe].store(false, std::memory_order_release);
        while (ordered != nullptr) {
            auto *item = ordered;
            ordered    = ordered->next;
            auto owner = std::move(item->queued_owner);
            item->complete.complete(Status::resource_exhausted("Chunk write batch allocation failed"));
        }
        wake();
        return;
    }
    const auto domain  = ordered->page_block->domain;
    const auto purpose = ordered->page_block->pack.purpose;
    Request  **tail    = &batch->head;
    size_t     bytes   = 0;
    size_t     count   = 0;
    while (ordered != nullptr) {
        auto *item        = ordered;
        ordered           = ordered->next;
        const auto length = detail::chunk_allocated_length(item->input.size(), item->page_block->pack.purpose);
        if (item->page_block->domain == domain && item->page_block->pack.purpose == purpose &&
            count < detail::kMaxStagePacks && length <= domain->max_chunk_bytes - bytes) {
            item->next = nullptr;
            *tail      = item;
            tail       = &item->next;
            bytes += length;
            ++count;
        }
        else {
            push(item);
        }
    }
    batch->bytes = bytes;
    auto status =
        batch->head->store->submit_async_step([batch](AsyncCompletion complete) { batch->write(std::move(complete)); },
                                              {.context     = batch.get(),
                                               .complete_fn = &Batch::completed,
                                               .owner       = batch,
                                               .allocations = metadata_,
                                               .cause       = batch->head->complete.cause},
                                              0, bytes);
    if (!status.ok()) {
        batch->finish(std::move(status));
    }
}
} // namespace crowdb::tree
