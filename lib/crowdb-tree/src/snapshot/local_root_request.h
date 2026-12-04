// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "crowdb-tree/snapshot/local_roots.h"

namespace crowdb::tree
{
class TreeCore;
struct LocalRootSet;

// Lives through the synchronous maintenance call. Normal open passes nullptr.
struct LocalRootRequest
{
    std::vector<LocalRootInfo>         *listing    = nullptr;
    uint64_t                            sequence   = 0;
    bool                                set_latest = false;
    bool                                publish    = false;
    std::shared_ptr<const LocalRootSet> pinned     = nullptr;
};

Status run_local_root_request(const Config &options, LocalRootRequest &request);

Status inspect_local_roots(const TreeCore &core, LocalRootRequest &request);

} // namespace crowdb::tree
