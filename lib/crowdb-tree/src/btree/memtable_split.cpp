// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core.h"

namespace crowdb::tree
{
Status Crowdbtree::clear_split_memtable_overlay(Crowdbtree &source)
{
    return core_->clear_split_overlay(*source.core_);
}

Status Crowdbtree::release_split_memtable_view(uint64_t generation)
{
    return core_->release_split_view(generation);
}
} // namespace crowdb::tree
