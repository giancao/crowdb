// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "snapshot/local_root_request.h"

namespace crowdb::tree
{
Status list_local_roots(const Config &config, std::vector<LocalRootInfo> *out)
{
    if (out == nullptr) {
        return Status::invalid_argument();
    }
    std::vector<LocalRootInfo> roots;
    LocalRootRequest           request{.listing = &roots};
    auto                       status = run_local_root_request(config, request);
    if (status.ok()) {
        *out = std::move(roots);
    }
    return status;
}

Status check_local_root(const Config &config, uint64_t snapshot_seq)
{
    LocalRootRequest request{.sequence = snapshot_seq};
    return run_local_root_request(config, request);
}

Status set_latest_local_root(const Config &config, uint64_t snapshot_seq)
{
    LocalRootRequest request{.sequence = snapshot_seq, .set_latest = true};
    return run_local_root_request(config, request);
}
} // namespace crowdb::tree
