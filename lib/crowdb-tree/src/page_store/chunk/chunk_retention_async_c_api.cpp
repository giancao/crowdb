// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "chunk_c_api_internal.h"
#include "chunk_root_retention.h"

namespace
{
using namespace crowdb::tree;
using namespace crowdb::tree::detail;

// One host-side retention call: keeps the catalog and the output alive until
// the catalog reports the terminal, then hands the result to the C callback.
struct RetentionCall
{
    std::shared_ptr<RetentionCall>  accepted_owner;
    std::shared_ptr<RootCatalog>    catalog;
    uint64_t                        retired = 0;
    std::vector<uint64_t>           generations;
    ChunkRetainedRoots              roots;
    ct_catalog_count_complete       counted  = nullptr;
    ct_catalog_generations_complete listed   = nullptr;
    ct_catalog_round_complete       rounded  = nullptr;
    ct_catalog_status_complete      released = nullptr;
    void                           *context  = nullptr;
    std::atomic<bool>               terminal{false};

    static void finished(void *raw, Status status)
    {
        auto &self = *static_cast<RetentionCall *>(raw);
        if (self.terminal.exchange(true, std::memory_order_acq_rel)) {
            return;
        }
        auto       retained = std::move(self.accepted_owner);
        const auto code     = static_cast<ct_status>(status.code());
        if (self.counted != nullptr) {
            self.counted(self.context, code, status.ok() ? self.retired : 0);
            return;
        }
        if (self.released != nullptr) {
            self.released(self.context, code);
            return;
        }
        if (self.rounded != nullptr) {
            self.rounded(self.context, code, self.roots.retired, self.roots.generations.data(),
                         self.roots.generations.size(), self.roots.pinned ? 1 : 0);
            return;
        }
        const bool ok = status.ok();
        self.listed(self.context, code, ok ? self.generations.data() : nullptr, ok ? self.generations.size() : 0);
    }
};

template <typename Submit> ct_status run(ct_root_catalog *catalog, void *context, Submit submit)
try {
    if (catalog == nullptr || !catalog->catalog) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto call            = std::make_shared<RetentionCall>();
    call->catalog        = catalog->catalog;
    call->context        = context;
    call->accepted_owner = call;
    try {
        submit(*call, AsyncCompletion{.context = call.get(), .complete_fn = &RetentionCall::finished});
    }
    catch (const std::bad_alloc &) {
        RetentionCall::finished(call.get(), Status::resource_exhausted());
    }
    catch (...) {
        RetentionCall::finished(call.get(), Status::internal_error());
    }
    return 0;
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}
} // namespace

ct_status ct_root_catalog_reclaim_before_async_v1(ct_root_catalog *catalog, uint64_t tree, uint64_t generation,
                                                  ct_catalog_count_complete complete, void *context)
{
    if (complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return run(catalog, context, [&](RetentionCall &call, AsyncCompletion done) {
        call.counted = complete;
        call.catalog->submit_reclaim_before(tree, generation, &call.retired, std::move(done));
    });
}

ct_status ct_root_catalog_list_generations_async_v1(ct_root_catalog *catalog, uint64_t tree, uint64_t after,
                                                    uint32_t limit, ct_catalog_generations_complete complete,
                                                    void *context)
{
    if (complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return run(catalog, context, [&](RetentionCall &call, AsyncCompletion done) {
        call.listed = complete;
        call.catalog->submit_list_generations(tree, after, limit, &call.generations, std::move(done));
    });
}

ct_status ct_root_catalog_retain_roots_async_v1(ct_root_catalog *catalog, uint64_t tree, uint64_t current,
                                                uint64_t pin_high, uint64_t pin_low, ct_catalog_round_complete complete,
                                                void *context)
{
    if (complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return run(catalog, context, [&](RetentionCall &call, AsyncCompletion done) {
        call.rounded = complete;
        submit_retain_chunk_roots(call.catalog, tree, current, {.high = pin_high, .low = pin_low}, &call.roots,
                                  std::move(done));
    });
}

ct_status ct_root_catalog_release_roots_async_v1(ct_root_catalog *catalog, uint64_t tree, uint64_t pin_high,
                                                 uint64_t pin_low, ct_catalog_status_complete complete, void *context)
{
    if (complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return run(catalog, context, [&](RetentionCall &call, AsyncCompletion done) {
        call.released = complete;
        submit_release_chunk_roots(call.catalog, tree, {.high = pin_high, .low = pin_low}, std::move(done));
    });
}
