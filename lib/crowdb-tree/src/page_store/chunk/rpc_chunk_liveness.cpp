// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-common/log.h"
#include "rpc_chunk_transport_internal.h"

namespace crowdb::tree::detail
{
crowdb_rpc_server_t RpcChunkTransport::Impl::timer_server(ChunkId chunk) const noexcept
{
    std::scoped_lock lock(renewal_mutex);
    if (!timer_route.has_value()) {
        try {
            RpcChunkRouteLease selected;
            auto               status = chunkdb_routes.resolve(chunk, false, &selected);
            if (status.ok() && selected.route.server != nullptr) {
                timer_route.emplace(std::move(selected));
            }
            else {
                // This retains a local event-loop owner only. RPC requests
                // themselves always resolve the original chunk's authority.
                RpcChunkRouteLease bootstrap;
                status = chunkdb_routes.resolve({}, false, &bootstrap);
                if (status.ok() && bootstrap.route.server != nullptr) {
                    timer_route.emplace(std::move(bootstrap));
                }
            }
        }
        catch (...) {
            CRB_LOG_DEBUG("Chunk liveness could not resolve a timer owner");
        }
    }
    if (timer_route.has_value()) {
        return reinterpret_cast<crowdb_rpc_server_t>(timer_route->route.server);
    }
    return nullptr;
}

void RpcChunkTransport::Impl::start_liveness(ChunkId chunk, uint64_t due_ms) const noexcept
{
    auto *const server = timer_server(chunk);
    if (server == nullptr) {
        return;
    }
    uint64_t old_timer = 0;
    {
        std::scoped_lock lock(renewal_mutex);
        if (liveness_stopped.load() || (scheduled_wake != nullptr && scheduled_wake->due_ms <= due_ms)) {
            return;
        }
        auto owner = weak_from_this().lock();
        if (owner == nullptr) {
            return;
        }
        auto *wake = new (std::nothrow) Wake{.owner = std::move(owner), .due_ms = due_ms};
        if (wake == nullptr) {
            return;
        }
        const auto now   = monotonic_millis();
        auto       delay = static_cast<uint32_t>(std::min<uint64_t>(due_ms > now ? due_ms - now : 1, UINT32_MAX));
        const auto timer = crowdb_rpc_server_schedule(server, delay, &Impl::liveness_ready, wake);
        if (timer == 0) {
            delete wake;
            return;
        }
        scheduled_wake = wake;
        old_timer      = std::exchange(liveness_timer, timer);
    }
    if (old_timer != 0) {
        static_cast<void>(crowdb_rpc_server_cancel_scheduled(server, old_timer));
    }
}

void RpcChunkTransport::Impl::stop_liveness() noexcept
{
    uint64_t            timer  = 0;
    crowdb_rpc_server_t server = nullptr;
    {
        std::scoped_lock lock(renewal_mutex);
        liveness_stopped.store(true);
        scheduled_wake = nullptr;
        timer          = std::exchange(liveness_timer, 0);
        if (timer_route.has_value()) {
            server = reinterpret_cast<crowdb_rpc_server_t>(timer_route->route.server);
        }
    }
    if (timer != 0 && server != nullptr) {
        static_cast<void>(crowdb_rpc_server_cancel_scheduled(server, timer));
    }
}

void RpcChunkTransport::Impl::liveness_ready(void *context, int fired) noexcept
{
    std::unique_ptr<Wake> wake(static_cast<Wake *>(context));
    const auto           &owner = wake->owner;
    {
        std::scoped_lock lock(owner->renewal_mutex);
        if (owner->scheduled_wake != wake.get()) {
            return;
        }
        owner->scheduled_wake = nullptr;
        owner->liveness_timer = 0;
    }
    if (fired != 0 && !owner->liveness_stopped.load()) {
        try {
            owner->renew_due_liveness();
        }
        catch (...) {
            CRB_LOG_ERROR("Chunk liveness renewal could not be submitted; existing fence deadlines remain active");
        }
    }
}

void RpcChunkTransport::Impl::renew_due_liveness() const
{
    const auto current = chunks.load(std::memory_order_acquire);
    if (current == nullptr) {
        return;
    }
    const uint64_t now = monotonic_millis();
    for (const auto &chunk : *current) {
        if (chunk.layout.sealed || chunk.self_fence_deadline_ms == 0 || now >= chunk.self_fence_deadline_ms) {
            continue;
        }
        if (now < chunk.renew_at_ms) {
            start_liveness(chunk.layout.chunk_id, chunk.renew_at_ms);
        }
        else {
            renew_liveness(chunk.layout.chunk_id);
        }
    }
}
} // namespace crowdb::tree::detail
