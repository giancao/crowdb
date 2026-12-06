// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_reservation.h"
#include "chunk_c_api_internal.h"
#include "chunk_protection_callback.h"
#include "crowdb-common/log.h"

namespace crowdb::tree::detail
{
namespace
{
// One accepted retention call. The host may complete it before the submission
// returns or long after; the terminal is published once both are known.
struct RetentionCallback
{
    std::shared_ptr<const RootCatalog> catalog;
    std::shared_ptr<RetentionCallback> callback_owner;
    ct_root_catalog_callbacks          callbacks;
    void                              *context = nullptr;
    AsyncCompletion                    completion;
    uint64_t                          *retired     = nullptr;
    std::vector<uint64_t>             *generations = nullptr;
    // The two ends of the retired range, or the manifest of one root.
    uint64_t             *first      = nullptr;
    uint64_t             *end        = nullptr;
    ChunkRootBytes       *root       = nullptr;
    uint64_t              after      = 0;
    uint32_t              limit      = 0;
    uint64_t              count      = 0;
    const uint8_t        *blob       = nullptr;
    size_t                length     = 0;
    ct_status             reply      = 0;
    ct_status             submission = 0;
    std::atomic<unsigned> events{0};
    std::atomic<bool>     reported{false};

    explicit RetentionCallback(AsyncCompletion done) : completion(std::move(done))
    {
    }

    ~RetentionCallback()
    {
        if (blob != nullptr) {
            callbacks.free_blob(context, blob, length);
        }
    }

    static void counted(void *raw, ct_status status, uint64_t value) noexcept
    {
        auto &call     = *static_cast<RetentionCallback *>(raw);
        auto  retained = std::move(call.callback_owner);
        call.reply     = status;
        call.count     = value;
        call.events.fetch_or(1, std::memory_order_acq_rel);
        call.publish();
    }

    static void finished(void *raw, ct_status status) noexcept
    {
        counted(raw, status, 0);
    }

    static void listed(void *raw, ct_status status, const uint8_t *bytes, size_t size) noexcept
    {
        auto &call     = *static_cast<RetentionCallback *>(raw);
        auto  retained = std::move(call.callback_owner);
        call.reply     = status;
        call.blob      = bytes;
        call.length    = size;
        call.events.fetch_or(1, std::memory_order_acq_rel);
        call.publish();
    }

    void submitted(ct_status status) noexcept
    {
        submission = status;
        if (status != 0) {
            callback_owner.reset();
        }
        events.fetch_or(2, std::memory_order_acq_rel);
        publish();
    }

    Status decode()
    {
        auto status = protection_callback::status(submission != 0 ? submission : reply);
        if (!status.ok()) {
            return status;
        }
        if (retired != nullptr) {
            *retired = count;
            return status;
        }
        const size_t width = sizeof(uint64_t);
        if (blob == nullptr && length != 0) {
            return Status::corruption();
        }
        if (root != nullptr) {
            if (blob == nullptr) {
                return Status::not_found();
            }
            root->assign(blob, blob + length);
            return status;
        }
        if (first != nullptr) {
            if (length != 2 * width) {
                return Status::corruption();
            }
            uint64_t ends[2]{};
            for (size_t byte = 0; byte < 2 * width; ++byte) {
                ends[byte / width] |= static_cast<uint64_t>(blob[byte]) << (8 * (byte % width));
            }
            // A range that ends before it starts would make the caller walk
            // roots the host never retired.
            if (ends[1] < ends[0]) {
                return Status::corruption();
            }
            *first = ends[0];
            *end   = ends[1];
            return status;
        }
        if (generations == nullptr) {
            return status;
        }
        if (length % width != 0 || length / width > limit || (blob == nullptr && length != 0)) {
            return Status::corruption();
        }
        std::vector<uint64_t> parsed;
        parsed.reserve(length / width);
        auto previous = after;
        for (size_t offset = 0; offset < length; offset += width) {
            uint64_t generation = 0;
            for (size_t byte = 0; byte < width; ++byte) {
                generation |= static_cast<uint64_t>(blob[offset + byte]) << (8 * byte);
            }
            // Ascending and above the cursor: a host that repeats or reorders
            // a generation would make the caller walk a root twice or miss one.
            if (generation <= previous) {
                return Status::corruption();
            }
            previous = generation;
            parsed.push_back(generation);
        }
        *generations = std::move(parsed);
        return status;
    }

    void publish() noexcept
    {
        const auto observed = events.load(std::memory_order_acquire);
        if ((observed & 2U) == 0 || (submission == 0 && (observed & 1U) == 0) ||
            reported.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        Status status;
        try {
            status = decode();
        }
        catch (const std::bad_alloc &) {
            status = Status::resource_exhausted();
        }
        catch (...) {
            status = Status::internal_error();
        }
        auto done = std::move(completion);
        try {
            done.complete(std::move(status));
        }
        catch (...) {
            CRB_LOG_ERROR("Retention catalog receiver threw after terminal");
        }
    }
};
} // namespace

Status CallbackRootCatalog::bind_async_retention(const ct_root_catalog_retention_async_callbacks &callbacks)
{
    if (async_retention_.version != 0 || callbacks.version != 1 || callbacks.struct_bytes != sizeof(callbacks) ||
        callbacks.reclaim_before == nullptr || callbacks.list_generations == nullptr ||
        callbacks.pin_generation == nullptr || callbacks.unpin_generation == nullptr ||
        callbacks.retired_roots == nullptr || callbacks.load_retiring_root == nullptr ||
        callbacks.forget_roots == nullptr) {
        return Status::invalid_argument();
    }
    async_retention_ = callbacks;
    return Status::Ok();
}

void CallbackRootCatalog::submit_reclaim_before(uint64_t tree, uint64_t generation, uint64_t *retired,
                                                AsyncCompletion completion)
try {
    if (async_retention_.version == 0) {
        RootCatalog::submit_reclaim_before(tree, generation, retired, std::move(completion));
        return;
    }
    if (tree == 0 || retired == nullptr) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->retired        = retired;
    call->callback_owner = call;
    call->submitted(
        async_retention_.reclaim_before(context_, tree, generation, &RetentionCallback::counted, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}

void CallbackRootCatalog::submit_list_generations(uint64_t tree, uint64_t after, uint32_t limit,
                                                  std::vector<uint64_t> *out, AsyncCompletion completion) const
try {
    if (async_retention_.version == 0) {
        completion.complete(Status::not_supported());
        return;
    }
    if (tree == 0 || out == nullptr || limit == 0 || limit > CT_ROOT_GENERATION_LIST_MAX) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->generations    = out;
    call->after          = after;
    call->limit          = limit;
    call->callback_owner = call;
    call->submitted(
        async_retention_.list_generations(context_, tree, after, limit, &RetentionCallback::listed, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}
void CallbackRootCatalog::submit_pin_generation(uint64_t tree, uint64_t transition_high, uint64_t transition_low,
                                                uint64_t generation, AsyncCompletion completion)
try {
    if (async_retention_.version == 0) {
        RootCatalog::submit_pin_generation(tree, transition_high, transition_low, generation, std::move(completion));
        return;
    }
    if (tree == 0 || generation == 0) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->callback_owner = call;
    call->submitted(async_retention_.pin_generation(context_, tree, transition_high, transition_low, generation,
                                                    &RetentionCallback::finished, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}

void CallbackRootCatalog::submit_unpin_generation(uint64_t tree, uint64_t transition_high, uint64_t transition_low,
                                                  AsyncCompletion completion)
try {
    if (async_retention_.version == 0) {
        RootCatalog::submit_unpin_generation(tree, transition_high, transition_low, std::move(completion));
        return;
    }
    if (tree == 0) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->callback_owner = call;
    call->submitted(async_retention_.unpin_generation(context_, tree, transition_high, transition_low,
                                                      &RetentionCallback::finished, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}
void CallbackRootCatalog::submit_retired_roots(uint64_t tree, uint64_t *first, uint64_t *end,
                                               AsyncCompletion completion) const
try {
    if (async_retention_.version == 0) {
        completion.complete(Status::not_supported());
        return;
    }
    if (tree == 0 || first == nullptr || end == nullptr) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->first          = first;
    call->end            = end;
    call->callback_owner = call;
    call->submitted(async_retention_.retired_roots(context_, tree, &RetentionCallback::listed, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}

void CallbackRootCatalog::submit_load_retiring_root(uint64_t tree, uint64_t generation, ChunkRootBytes *out,
                                                    AsyncCompletion completion) const
try {
    if (async_retention_.version == 0) {
        completion.complete(Status::not_supported());
        return;
    }
    if (tree == 0 || generation == 0 || out == nullptr) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->root           = out;
    call->callback_owner = call;
    call->submitted(
        async_retention_.load_retiring_root(context_, tree, generation, &RetentionCallback::listed, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}

void CallbackRootCatalog::submit_forget_roots(uint64_t tree, uint64_t before, uint64_t *floor,
                                              AsyncCompletion completion)
try {
    if (async_retention_.version == 0) {
        completion.complete(Status::not_supported());
        return;
    }
    if (tree == 0 || floor == nullptr) {
        completion.complete(Status::invalid_argument());
        return;
    }
    auto call            = reserved_shared<RetentionCallback>(completion.allocations, completion);
    call->catalog        = shared_from_this();
    call->callbacks      = callbacks_;
    call->context        = context_;
    call->retired        = floor;
    call->callback_owner = call;
    call->submitted(async_retention_.forget_roots(context_, tree, before, &RetentionCallback::counted, call.get()));
}
catch (const std::bad_alloc &) {
    completion.complete(Status::resource_exhausted());
}
catch (...) {
    completion.complete(Status::internal_error());
}
} // namespace crowdb::tree::detail

ct_status ct_callback_root_catalog_set_retention_async_v1(ct_root_catalog                                 *catalog,
                                                          const ct_root_catalog_retention_async_callbacks *callbacks)
try {
    auto *target = catalog == nullptr
                     ? nullptr
                     : dynamic_cast<crowdb::tree::detail::CallbackRootCatalog *>(catalog->catalog.get());
    return target == nullptr || callbacks == nullptr
             ? static_cast<ct_status>(crowdb::tree::Code::kInvalidArgument)
             : static_cast<ct_status>(target->bind_async_retention(*callbacks).code());
}
catch (...) {
    return static_cast<ct_status>(crowdb::tree::Code::kInternal);
}
