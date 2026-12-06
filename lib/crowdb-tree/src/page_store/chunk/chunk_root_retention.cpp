// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_root_retention.h"

#include "btree/allocation_reservation.h"

namespace crowdb::tree::detail
{
namespace
{
// One start of a round. Each catalog call completes into the next step; the
// object stays alive through the completion it handed out.
struct RetainRoots : std::enable_shared_from_this<RetainRoots>
{
    std::shared_ptr<RootCatalog> catalog;
    uint64_t                     tree    = 0;
    uint64_t                     current = 0;
    ChunkRoundPin                pin;
    uint32_t                     page = 0;
    ChunkRetainedRoots          *out  = nullptr;
    AsyncCompletion              completion;
    std::vector<uint64_t>        listed;

    using Step = void (RetainRoots::*)(Status);

    template <Step step> AsyncCompletion then()
    {
        return {.context = this,
                .complete_fn =
                    +[](void *raw, Status status) {
                        // The completion that called this owns the last reference
                        // it knows of; keep the object through the step.
                        auto self = static_cast<RetainRoots *>(raw)->shared_from_this();
                        (self.get()->*step)(std::move(status));
                    },
                .owner       = shared_from_this(),
                .allocations = completion.allocations,
                .cause       = completion.cause};
    }

    void finish(Status status)
    {
        auto done = std::exchange(completion, {});
        done.complete(std::move(status));
    }

    // A round that ended without releasing its pin, in a process that died
    // for example, left the identity pointing at an old generation. The host
    // would refuse to move it and would not retire anything from there on.
    void release_previous()
    {
        catalog->submit_unpin_generation(tree, pin.high, pin.low, then<&RetainRoots::previous_released>());
    }

    void previous_released(Status status)
    {
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        catalog->submit_reclaim_before(tree, current, &out->retired, then<&RetainRoots::retired>());
    }

    void retired(Status status)
    {
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        list();
    }

    void list()
    {
        const auto after = out->generations.empty() ? 0 : out->generations.back();
        catalog->submit_list_generations(tree, after, page, &listed, then<&RetainRoots::page_listed>());
    }

    void page_listed(Status status)
    {
        if (!status.ok()) {
            finish(std::move(status));
            return;
        }
        const bool more = listed.size() == page;
        try {
            out->generations.insert(out->generations.end(), listed.begin(), listed.end());
        }
        catch (const std::bad_alloc &) {
            finish(Status::resource_exhausted());
            return;
        }
        if (more) {
            list();
            return;
        }
        if (out->generations.empty()) {
            finish(Status::Ok());
            return;
        }
        catalog->submit_pin_generation(tree, pin.high, pin.low, out->generations.front(),
                                       then<&RetainRoots::pin_taken>());
    }

    void pin_taken(Status status)
    {
        out->pinned = status.ok();
        finish(std::move(status));
    }
};
} // namespace

void submit_retain_chunk_roots(std::shared_ptr<RootCatalog> catalog, uint64_t tree, uint64_t current, ChunkRoundPin pin,
                               ChunkRetainedRoots *out, AsyncCompletion completion, uint32_t page)
{
    if (!catalog || tree == 0 || out == nullptr || page == 0 || page > CT_ROOT_GENERATION_LIST_MAX) {
        completion.complete(Status::invalid_argument());
        return;
    }
    *out = {};
    std::shared_ptr<RetainRoots> round;
    try {
        round = reserved_shared<RetainRoots>(completion.allocations);
    }
    catch (const std::bad_alloc &) {
        completion.complete(Status::resource_exhausted());
        return;
    }
    round->catalog    = std::move(catalog);
    round->tree       = tree;
    round->current    = current;
    round->pin        = pin;
    round->page       = page;
    round->out        = out;
    round->completion = std::move(completion);
    round->release_previous();
}

void submit_release_chunk_roots(const std::shared_ptr<RootCatalog> &catalog, uint64_t tree, ChunkRoundPin pin,
                                AsyncCompletion completion)
{
    if (!catalog || tree == 0) {
        completion.complete(Status::invalid_argument());
        return;
    }
    catalog->submit_unpin_generation(tree, pin.high, pin.low, std::move(completion));
}
} // namespace crowdb::tree::detail
