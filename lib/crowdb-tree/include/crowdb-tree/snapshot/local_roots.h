// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "crowdb-tree/config.h"

#include <vector>

namespace crowdb::tree
{
struct LocalRootInfo
{
    uint64_t snapshot_seq;
    uint64_t last_applied_slot;
    uint64_t commit_time_ms;
};

// Host-thread maintenance on a stopped Local Tree. The host owns exclusive
// access to the underlying media. Listing verifies the committed catalog and
// returns its retained roots oldest first. Checking also validates the graph.
Status list_local_roots(const Config &config, std::vector<LocalRootInfo> *out);
Status check_local_root(const Config &config, uint64_t snapshot_seq);
// Verify the selected root and durably publish its catalog prefix. A normal
// open subsequently resumes at the selected root's original coverage.
Status set_latest_local_root(const Config &config, uint64_t snapshot_seq);
} // namespace crowdb::tree
