// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "flush_batch_internal.h"
#include "maintenance_publication_internal.h"
#include "maintenance_split_layout.h"
#include "page_load.h"

namespace crowdb::tree
{
// One page task owns its leaf work or joins its direct children. Only the
// parent consumes sibling outputs; no child publishes an ancestor change.
struct FlushBatch::State::Subtree
{
    struct Children;
    struct Writes;

    struct Child
    {
        Subtree                *task;
        uint64_t                pid;
        std::optional<OwnedKey> lower;
        bool                    touched;
        bool                    shrank = false;
    };

    Subtree(State &state, uint64_t page_id, PageKeyRange range, bool selected);
    ~Subtree();
    detail::CallbackSender                         sender() noexcept;
    void                                           start(detail::CallbackComplete callback, void *argument);
    void                                           schedule() noexcept;
    static void                                    run(void *raw) noexcept;
    void                                           step();
    void                                           fork();
    void                                           leaf();
    Status                                         coalesce_leaf(const PageMaintenanceLimits &limits);
    void                                           join();
    void                                           finish_pages();
    void                                           persist_next();
    Status                                         prepare_root();
    [[nodiscard]] InnerEncodeFences                fences(uint64_t page_id) const;
    [[nodiscard]] std::optional<uint64_t>          fence_leaf(uint64_t page_id, bool upper, size_t depth) const;
    [[nodiscard]] FinalPageSummary                 child_summary(uint64_t page_id, IndexSummary live) const;
    [[nodiscard]] IndexSummary                     index_summary(uint64_t page_id) const;
    [[nodiscard]] IndexSummary                     previous_summary(uint64_t page_id) const;
    [[nodiscard]] IndexSummary                     child_totals(const InnerPageState &page);
    void                                           set_index_summary(uint64_t page_id, IndexSummary summary);
    [[nodiscard]] std::shared_ptr<const PageEntry> find_page(uint64_t page_id) const;
    [[nodiscard]] Subtree                         *page_owner(uint64_t page_id);
    void                                           complete(Status result) noexcept;
    void                                           prepare_builder();
    static size_t                                  fork_bytes() noexcept;
    void                                           reset_work();
    std::optional<Status>                          load() noexcept;
    Status collect(PublicationTransaction &transaction, detail::ReservedVector<IndexSummaries::Change> &summaries,
                   uint64_t &handoff_bytes);
    [[nodiscard]] std::shared_ptr<const PageEntry> lookup(uint64_t page_id) const;

    State       &owner;
    uint64_t     pid;
    PageKeyRange bounds;
    bool         active;
    bool         finished   = false;
    bool         handed_off = false;
    bool         shrank     = false;
#ifdef CROWDB_TREE_TEST_UTIL
    bool handoff_test_waited = false;
#endif
    bool     children_ready = false;
    bool     joined         = false;
    size_t   persist_at     = 0;
    uint64_t final_root     = kInvalidPageId;

    struct FinalPage
    {
        Subtree                         *task;
        uint64_t                         pid;
        uint32_t                         level;
        Writes                          *writes      = nullptr;
        std::shared_ptr<const PageEntry> replacement = nullptr;
    };

    detail::ReservedVector<FinalPage> final_pages;
    // Most joins produce one PID. Allocate a list only for a split or merge.
    std::optional<std::pair<uint64_t, IndexSummary>>          first_index_summary;
    detail::ReservedVector<std::pair<uint64_t, IndexSummary>> more_index_summaries;
    std::shared_ptr<Writes>                                   page_writes;
    std::optional<TreeMetricsOperation>                       layout_metrics;
    Status                                                    status;
    std::shared_ptr<const PageEntry>                          expected;
    std::shared_ptr<const InnerPageState>                     inner;
    InnerDecode                                               decode_index;
    std::atomic<unsigned>                                     index_load_events{0};
    std::shared_ptr<PageState>                                loaded_leaf;
    LeafDecode                                                decode_bases;
    std::shared_ptr<Range>                                    range;
    detail::ReservedUnique<detail::SplitWindowCursor>         layout;
    detail::ReservedUnique<detail::MaintenanceBuilder>        builder;
    detail::MaintenanceChildren                               output;
    detail::ReservedVector<std::shared_ptr<Subtree>>          children;
    detail::ReservedUnique<Children>                          child_join;
    detail::CallbackComplete                                  done    = nullptr;
    void                                                     *context = nullptr;
};
} // namespace crowdb::tree
