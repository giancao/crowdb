// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "c_api_maintenance_start.h"

#include "btree/tree_core_checkpoint_internal.h"
#include "page_store/checkpoint_page_store.h"
#include "page_store/chunk/sparse_page_strips.h"
using namespace crowdb::tree;
using crowdb::tree::c_api_detail::begin_report;

int32_t ct_flush_report_async(ct_tree *tree, ct_future **out)
{
    return begin_report<FlushOperation>(
        tree, out, ct_future_impl::Kind::kFlushReport,
        [](TreeCore &core, std::shared_ptr<FlushOperation> *operation) { return core.prepare_flush(operation); });
}

int32_t ct_writeback_async(ct_tree *tree, ct_future **out)
{
    return begin_report<CheckpointOperation>(tree, out, ct_future_impl::Kind::kCheckpointReport,
                                             [](TreeCore &core, std::shared_ptr<CheckpointOperation> *operation) {
                                                 return core.prepare_writeback(operation);
                                             });
}

int32_t ct_flush_with_persistent_report_async(ct_tree *tree, ct_future **out)
{
    return ct_checkpoint_report_with_options_async(tree, 1, 0, out);
}

int32_t ct_checkpoint_report_with_options_async(ct_tree *tree, int persistent, int with_page_relocation,
                                                ct_future **out)
{
    if ((persistent != 0 && persistent != 1) || (with_page_relocation != 0 && with_page_relocation != 1) ||
        (persistent == 0 && with_page_relocation != 0)) {
        if (out != nullptr) {
            *out = nullptr;
        }
        return static_cast<int32_t>(Code::kInvalidArgument);
    }
    if (persistent == 0) {
        return ct_writeback_async(tree, out);
    }
    return begin_report<CheckpointOperation>(
        tree, out, ct_future_impl::Kind::kCheckpointReport,
        [with_page_relocation](TreeCore &core, std::shared_ptr<CheckpointOperation> *operation) {
            auto options                 = checkpoint_detail::defaults(core);
            options.with_page_relocation = with_page_relocation != 0;
            return core.prepare_checkpoint(options, operation);
        });
}

int ct_page_relocation_due(ct_tree *tree)
{
    auto *core = tree != nullptr ? TreeCoreAccess::get(*c_api_tree(tree)) : nullptr;
    if (core == nullptr) {
        return 0;
    }
    const auto &store = core->page_chunk_store();
    return static_cast<int>(store && store->sparse_strips && store->sparse_strips->due(SparsePageStrips::now_ms()));
}
