// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "btree/prepared_split_overlay.h"
#include "btree/tree_core_access.h"
#include "crowdb-tree/crowdb-tree.h"

#include <chrono>
#include <future>
#include <memory>

namespace crowdb::tree::test_split
{
// The prefix a test hands from a parent to a child over the prepared overlay.
// The overlay is armed before the parent writes the prefix: it carries what
// the parent applies from then on, up to the frontier it is installed at.
struct TestSplitOverlay
{
    std::shared_ptr<PreparedSplitOverlay> token;
    uint64_t                              start = UINT64_MAX;
    InstalledSplitOverlay                 installed;

    Status arm(Crowdbtree &parent, Crowdbtree &child, size_t records = 4096, size_t bytes = 4 * 1024 * 1024)
    {
        return PreparedSplitOverlay::arm(*TreeCoreAccess::get(parent), *TreeCoreAccess::get(child),
                                         {.max_records = records, .max_bytes = bytes}, &token, &start);
    }

    // The child holds the parent's slots through `replayed`; the overlay
    // gives it the ones after, through `frontier`.
    Status install(uint64_t replayed, uint64_t frontier)
    {
        auto status = token->prepare(replayed);
        if (!status.ok()) {
            return status;
        }
        return token->try_install(frontier, &installed);
    }
};

// Publish an installed prefix into the child's own storage and wait for it.
inline Status publish_installed_split(Crowdbtree &parent, uint64_t generation, uint64_t frontier, Crowdbtree &child,
                                      const KeyRange &range)
{
    auto published = std::make_shared<std::promise<Status>>();
    auto completed = published->get_future();
    auto status    = TreeCoreAccess::get(parent)->publish_installed_split_view_async(
        generation, frontier, *TreeCoreAccess::get(child), range,
        [published](Status result) { published->set_value(std::move(result)); });
    if (!status.ok()) {
        return status;
    }
    if (completed.wait_for(std::chrono::seconds(10)) != std::future_status::ready) {
        return Status::unavailable("split publication did not complete");
    }
    return completed.get();
}
} // namespace crowdb::tree::test_split
