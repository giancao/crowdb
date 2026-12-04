// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/maintenance_publication_internal.h"
#include "btree/tree_core_internal.h"
#include "host_completion.h"
#include "snapshot/published_snapshot.h"

#include <ranges>

namespace crowdb::tree
{
namespace
{
struct RoutePage
{
    uint64_t                              pid;
    uint32_t                              level;
    std::shared_ptr<const InnerPageState> inner;
};

// Only the final routing path is loaded. Right-only leaves can be unlinked
// without reading their primary frame or any of their overflow values.
Status rightmost(const TreeRoot &root, PageLoader &loader, size_t max_depth, detail::ReservedVector<RoutePage> &path,
                 uint64_t &pid, std::shared_ptr<const PageEntry> &page)
{
    pid = root.root_page_id;
    for (;;) {
        page = root.mapping.get(pid);
        if (!page) {
            return Status::corruption("prune route references a missing page");
        }
        if (page->level == 0) {
            return page->leaf ? Status::Ok() : Status::corruption("prune route ends without a leaf");
        }
        if (path.size() >= max_depth) {
            return Status::corruption("prune route exceeds the maximum tree depth");
        }
        auto inner = page->inner;
        if (!inner) {
            if (!page->inner_page_block) {
                return Status::corruption("prune route has no inner frame");
            }
            detail::HostCompletion loaded;
            Status                 status;
            loader.load_inner(page->inner_page_block, [&](Status reply, std::shared_ptr<const InnerPageState> decoded) {
                status = std::move(reply);
                inner  = std::move(decoded);
                loaded.signal();
            });
            loaded.wait();
            if (!status.ok()) {
                return status;
            }
        }
        if (!inner || inner->children.empty() || inner->children.size() - 1 != inner->separators.size()) {
            return Status::corruption("invalid rightmost inner page");
        }
        path.push_back({.pid = pid, .level = page->level, .inner = inner});
        pid = inner->children.back();
    }
}

Status clip_boundary(detail::MaintenanceBuilder &builder, PageLoader &loader, uint64_t pid,
                     const std::shared_ptr<const PageEntry> &entry, Slice end, bool *changed)
{
    const auto &limits = builder.options.pages;
    auto        leaf   = detail::reserved_shared<PageState>(limits.metadata, *entry->leaf, limits.metadata);
    for (auto &base : leaf->bases) {
        if (base.resident) {
            continue;
        }
        detail::HostCompletion loaded;
        Status                 status;
        loader.load_leaf(base, [&](Status reply, std::shared_ptr<const LeafBase> frame) {
            status        = std::move(reply);
            base.resident = std::move(frame);
            loaded.signal();
        });
        loaded.wait();
        if (!status.ok()) {
            return status;
        }
    }
    // A reopened pruned root has no in-memory marker. Its last physical key
    // proves that the boundary leaf is already clean.
    LogicalPageCursor tail(leaf, leaf->range, UINT64_MAX, limits.max_sources, true, limits.metadata);
    if (!tail.status().ok() || tail.needs_base()) {
        return tail.status().ok() ? Status::unavailable("prune requires a loaded boundary leaf") : tail.status();
    }
    if (!tail.valid() || tail.key() < end) {
        return Status::Ok();
    }
    PageVersion                      version;
    auto                             status = detail::next_page_version(*leaf, nullptr, &version);
    std::shared_ptr<const PageState> kept;
    if (status.ok()) {
        status = clip_leaf_prefix(leaf, end, limits, version, &kept);
    }
    if (!status.ok()) {
        return status;
    }
    const auto layout = plan_leaf_layout(kept, limits);
    if (!layout.status.ok() || layout.readiness != MaintenanceReadiness::kReady) {
        return layout.status.ok() ? Status::unavailable("prune leaf layout is deferred") : layout.status;
    }
    *changed = true;
    return builder.make_leaf(pid, entry, std::move(kept), layout.total_primary_bytes);
}

// A right-only sibling has no retained values. Its primary and overflow
// frames stay untouched while this publication unlinks its PID.
size_t trailing_leaves(const detail::ReservedVector<RoutePage> &path, Slice end, size_t budget)
{
    if (path.empty()) {
        return 0;
    }
    const auto &last    = *path.back().inner;
    size_t      first   = 0;
    const bool  outside = std::any_of(path.begin(), path.end() - 1, [&](const RoutePage &node) {
        return !node.inner->separators.empty() && !(Slice(node.inner->separators.back()) < end);
    });
    if (!outside) {
        auto cut = std::lower_bound(last.separators.begin(), last.separators.end(), end,
                                    [](const OwnedKey &key, Slice bound) { return Slice(key) < bound; });
        first    = static_cast<size_t>(cut - last.separators.begin()) + 1;
    }
    return std::min(last.children.size() - first, budget - path.size());
}

Status update_route(detail::MaintenanceBuilder &builder, const detail::ReservedVector<RoutePage> &path, size_t removed)
{
    for (const auto &parent : std::views::reverse(path)) {
        InnerPageState inner(*parent.inner, builder.options.metadata);
        inner.children.resize(inner.children.size() - removed);
        inner.separators.resize(inner.children.empty() ? 0 : inner.children.size() - 1);
        removed = inner.children.empty() ? 1 : 0;
        if (removed != 0) {
            auto status = builder.replace(parent.pid, {});
            if (!status.ok()) {
                return status;
            }
            continue;
        }
        detail::MaintenanceChildren children(builder.options.metadata);
        auto                        status = builder.partition_inner(parent.pid, parent.level, inner, &children);
        if (!status.ok() || children.pids.size() != 1) {
            return status.ok() ? Status::unavailable("prune requires a stable index shape") : status;
        }
    }
    return builder.shrink_root();
}
} // namespace

Status TreeCore::prune_suffix(Slice upper, uint64_t cutover, bool *complete)
try {
    if (complete == nullptr || detail::FlushRuntime::on_worker_thread()) {
        return Status::invalid_argument("prune requires a host worker and completion output");
    }
    *complete = false;
    if (publisher().capture_complete()->coverage < cutover) {
        auto status = flush();
        if (!status.ok()) {
            return status;
        }
    }
    std::shared_ptr<PublishedReadViewContext> snapshot;
    auto                                      status = capture_read_only_view(&snapshot);
    if (!status.ok()) {
        return status;
    }
    const auto view = snapshot->view();
    if (view->coverage < cutover || view->pending_handoff || view->checkpoint_inflight) {
        return Status::unavailable("prune requires the split cutover prefix");
    }
    auto options           = state_->preparation.maintenance;
    options.max_candidates = options.max_visits = options.visits_per_step = options.max_steps = 1;
    options.publication.pages.gc_floor                                                        = view->gc_floor;
    const auto bound =
        page_maintenance_reserve_bound(view->mapping, 0, options, publisher().tracks_cache_residency(), true);
    if (!bound) {
        return Status::resource_exhausted();
    }
    std::shared_ptr<detail::AllocationReservation> credit;
    status = prepare_import_credit(*bound, &credit);
    if (!status.ok()) {
        return status;
    }

    struct Seal
    {
        detail::AllocationReservation &credit;

        ~Seal()
        {
            credit.seal();
        }
    } seal{*credit};

    options.publication.metadata = credit;
    const auto snapshot_bound    = page_maintenance_snapshot_reserve_bound(view->mapping, options);
    if (!snapshot_bound) {
        return Status::resource_exhausted();
    }
    auto reserved =
        detail::ResourceBudget::try_reserve(binding()->account(), detail::BudgetClass::kRouting, *snapshot_bound);
    if (!reserved) {
        return Status::resource_exhausted("prune cannot reserve snapshot routing metadata");
    }
    auto routing = detail::AllocationReservation::create(std::move(*reserved));
    Seal seal_routing{*routing};
    options.publication.snapshot_metadata = routing;
    SnapshotReadWindow window;
    status = snapshot->prepare_window(&window);
    if (!status.ok()) {
        return status;
    }
    auto record = detail::reserved_shared<InstallRecord>(
        credit, InstallToken{.generation = view->generation, .batch = view->commit_seq, .range = UINT64_MAX - 3});
    detail::MaintenanceBuilder        builder(view, std::move(record), options.publication);
    detail::ReservedVector<RoutePage> path{detail::ReservationAllocator<RoutePage>(credit)};
    std::shared_ptr<const PageEntry>  leaf;
    uint64_t                          pid = 0;
    status = rightmost(*view, *window.loader, options.publication.max_path_pages, path, pid, leaf);
    if (!status.ok()) {
        return status;
    }
    if (options.publication.max_changed_pages <= path.size()) {
        return Status::resource_exhausted("prune budget cannot cover a leaf and its routing path");
    }
    const size_t remove  = trailing_leaves(path, upper, options.publication.max_changed_pages);
    bool         changed = remove > 0;
    if (changed) {
        const auto &children = path.back().inner->children;
        for (auto it = children.end() - static_cast<ptrdiff_t>(remove); it != children.end() && status.ok(); ++it) {
            status = builder.replace(*it, {});
        }
    }
    else {
        status = clip_boundary(builder, *window.loader, pid, leaf, upper, &changed);
    }
    if (!status.ok() || !changed) {
        *complete = status.ok();
        return status;
    }
    status = update_route(builder, path, remove);
    MaintenancePublicationResult result(credit);
    if (status.ok()) {
        status = builder.finish(&result);
    }
    if (!status.ok()) {
        return status;
    }
    auto request                           = detail::reserved_shared<PublicationRequest>(credit, credit);
    request->transaction                   = std::move(result.transaction);
    request->transaction.expected_l1_seq   = view->l1_seq;
    request->transaction.expected_coverage = view->coverage;
    detail::HostCompletion done;
    request->on_done = [&](PublicationResult published) {
        status = std::move(published.status);
        done.signal();
    };
    if (!publisher().try_submit(request)) {
        return Status::unavailable("prune publication deferred");
    }
    done.wait();
    *complete = status.ok() && remove == 0;
    return status;
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted("split parent prune exceeded its maintenance budget");
}
} // namespace crowdb::tree
