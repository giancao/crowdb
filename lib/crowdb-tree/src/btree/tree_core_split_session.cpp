// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_internal.h"

namespace crowdb::tree
{
bool SplitSourceSession::covers(uint64_t floor, uint64_t end) const noexcept
{
    if (floor >= end) {
        return true;
    }
    return interval && interval->floor <= floor && interval->frontier >= end;
}

Status TreeCore::release_split_view(uint64_t generation)
{
    State::Ingress ingress(*state_);
    if (ingress.owner == nullptr) {
        return Status::unavailable("split ingress closed");
    }
    detail::SplitGate gate(state_->split_busy);
    if (!gate.held()) {
        return Status::unavailable("split administration is busy");
    }
    if (!state_->split_sources || !state_->split_sources->active || generation == 0 ||
        generation != state_->split_sources->session) {
        return Status::invalid_argument("split source generation is not active");
    }
    state_->split_sources.reset();
    return Status::Ok();
}
} // namespace crowdb::tree
