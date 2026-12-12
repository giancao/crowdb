// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_internal.h"

namespace crowdb::tree
{
Status TreeCore::clear_split_overlay(TreeCore &source)
{
    if (&source == this) {
        return Status::invalid_argument("split source must differ from destination");
    }
    State::Ingress ingress(*state_);
    State::Ingress source_ingress(*source.state_);
    if (ingress.owner == nullptr || source_ingress.owner == nullptr) {
        return Status::unavailable("split ingress closed");
    }
    detail::SplitGate gate(state_->split_busy);
    if (!gate.held()) {
        return Status::unavailable("split administration is busy");
    }
    const auto view = capture();
    if (view->sources->inheritance) {
        return view->sources->inheritance->owner_identity != source.state_->sources->identity()
                 ? Status::invalid_argument("split overlay source does not match")
                 : Status::unavailable("split prefix publication is incomplete");
    }
    if (state_->split_handoff && state_->split_handoff->source_identity != source.state_->sources->identity()) {
        return Status::invalid_argument("split overlay source does not match");
    }
    state_->split_handoff.reset();
    return Status::Ok();
}
} // namespace crowdb::tree
