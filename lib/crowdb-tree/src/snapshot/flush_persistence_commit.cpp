// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_bound.h"
#include "crowdb-common/log.h"
#include "page_store/checkpoint_page_store.h"
#include "page_store/chunk/sparse_page_strips.h"
#include "snapshot/flush_persistence.h"
#include "snapshot/primary_page_block.h"

#include <cassert>

namespace crowdb::tree
{
struct FlushPersistence::Commit : std::enable_shared_from_this<Commit>
{
    struct Receiver
    {
        using receiver_concept = stdexec::receiver_tag;
        std::shared_ptr<Commit> owner;

        void set_value() noexcept
        {
            owner->resume(Status::Ok());
        }

        void set_error(Status status) noexcept
        {
            owner->resume(std::move(status));
        }

        void set_stopped() noexcept
        {
            owner->resume(Status::unavailable());
        }
    };

    using Connected = stdexec::connect_result_t<detail::CallbackSender, Receiver>;

    struct Attempt
    {
        Attempt(detail::CallbackSender sender, std::shared_ptr<Commit> owner)
            : connected(stdexec::connect(sender, Receiver{std::move(owner)}))
        {
        }

        Connected connected;
    };

    std::shared_ptr<FlushPersistence>           owner;
    std::shared_ptr<const TreeRoot>             view;
    FlushBatch::MaintenanceComplete             done;
    CheckpointWork                              work;
    std::shared_ptr<const CapturedDurablePages> pages;
    std::shared_ptr<LocalCheckpointOperation>   local;
    std::shared_ptr<PageStoreCheckpoint>        chunk;
    std::optional<Attempt>                      attempt;
    Status                                      status;
    std::optional<TreeMetricsOperation>         metrics;
    ApplyDispatcher::Node                       node{&Commit::run, this};

    void start()
    {
        metrics.emplace(owner->preparation_->core->publisher().work_metrics(), TreeStage::SnapshotCommit,
                        tree_metrics_now_ns());
        auto &p      = *owner->preparation_;
        auto  source = owner->pages_ ? std::shared_ptr<const CapturedDurablePages>(owner->pages_) : owner->inherited_;
        CapturedWritePlan plan;
        plan.segments = source ? source->frames.segment_count() : 0;
        auto result   = p.work(*view, &plan, &work);
        if (!result.ok()) {
            reconcile(std::move(result));
            return;
        }
        const auto        &stats = view->stats;
        const IndexSummary root_summary =
            stats.kv_unknown_pages == 0 ? IndexSummary{.live_kv          = stats.kv_known_count,
                                                       .live_key_bytes   = stats.key_known_bytes,
                                                       .live_value_bytes = stats.kv_known_bytes - stats.key_known_bytes,
                                                       .exact            = true}
                                        : IndexSummary{};
        if (!source || source->coverage != view->coverage || source->generation != view->generation ||
            !source->index_summaries.same(view->index_summaries) || source->root_summary != root_summary ||
            source->root_page_id != view->root_page_id || source->next_page_id != view->next_page_id || owner->pages_) {
            if (!owner->pages_) {
                owner->pages_ = detail::reserved_shared<CapturedDurablePages>(work.budget.bytes, work.budget.bytes);
                if (source) {
                    owner->pages_->frames.inherit(source->frames);
                    owner->pages_->overflow_counts_known  = source->overflow_counts_known;
                    owner->pages_->stored_reference_count = source->stored_reference_count;
                }
            }
            auto &catalog = *owner->pages_;
            catalog.frames.budget(work.budget.bytes);
            result = catalog.initialize_overflow_counts();
            if (!result.ok()) {
                reconcile(std::move(result));
                return;
            }

            struct Deletions
            {
                CapturedDurablePages *pages;
                Status                status;
            } deletions{.pages = &catalog, .status = Status::Ok()};

            uint64_t next = 0;
            while (deletions.status.ok() && !view->snapshot_changes.visit_from(
                                                next, 64, &deletions, +[](void *raw, const SnapshotPageChange &change) {
                                                    auto &d = *static_cast<Deletions *>(raw);
                                                    if (d.status.ok() && !change.after.present) {
                                                        d.status = d.pages->erase_primary(change.page_id);
                                                    }
                                                })) {
            }
            if (!deletions.status.ok()) {
                reconcile(std::move(deletions.status));
                return;
            }
            catalog.coverage        = view->coverage;
            catalog.generation      = view->generation;
            catalog.root_page_id    = view->root_page_id;
            catalog.next_page_id    = view->next_page_id;
            catalog.index_summaries = view->index_summaries;
            catalog.root_summary    = root_summary;
            catalog.page_store_id   = p.core->local_page_store()
                                        ? p.core->local_page_store()->ledger->limits().page_store_id
                                        : p.core->page_chunk_store()->page_store_identity();
            catalog.frames.refresh_counts();
            pages = owner->pages_;
            source.reset();
        }
        else {
            pages = std::move(source);
        }
        const auto shape              = pages->frames.shape();
        owner->report_.primary_frames = shape.reachable_leaf_pages + shape.reachable_inner_pages;
        owner->report_.reused_frames  = pages->frames.size() >= owner->report_.written_frames
                                          ? pages->frames.size() - owner->report_.written_frames
                                          : 0;
        owner->pending_leaves_.reset();
        owner->selection_metadata_.reset();
        owner->initial_.reset();
        owner->report_.captured_coverage = view->coverage;
        if (p.core->page_chunk_store()) {
            result = p.core->page_chunk_store()->prepare_checkpoint(
                {.pages      = pages,
                 .view       = *view,
                 .wal_offset = owner->wal_offset_,
                 .store      = p.ticket->page_store(p.core->async_page_store()),
                 .runtime    = p.core->binding()->cpu(),
                 .lane       = p.core->binding()->lane(),
                 .budget     = work.budget,
                 .owner      = owner},
                &chunk);
        }
        else {
            auto metadata                  = p.options.metadata;
            metadata.exclusion             = p.options.write.frames.exclusion;
            metadata.retire_previous_roots = metadata.retire_previous_roots || metadata.exclusion.length != 0;
            result                         = LocalCheckpointOperation::create(
                pages, p.core->local_page_store()->checkpoints, p.ticket->page_store(p.core->async_page_store()),
                p.core->binding()->cpu(), p.core->binding()->lane(), metadata, work.budget, &local);
        }
        if (!result.ok()) {
            reconcile(std::move(result));
            return;
        }
        attempt.emplace(chunk ? chunk->sender() : local->sender(), shared_from_this());
        stdexec::start(attempt->connected);
    }

    void resume(Status result) noexcept
    {
        status = std::move(result);
        owner->preparation_->cpu_progress->request(node, weak_from_this().lock());
    }

    static void run(void *raw) noexcept
    {
        auto self = static_cast<Commit *>(raw)->weak_from_this().lock();
        assert(self);
        try {
            self->written();
        }
        catch (const std::bad_alloc &) {
            self->fail(Status::resource_exhausted("flush commit reservation exhausted"));
        }
        catch (...) {
            self->fail(Status::internal_error("flush commit failed"));
        }
    }

    void fail(Status error) noexcept
    {
        try {
            reconcile(std::move(error));
        }
        catch (...) {
            finish(Status::internal_error());
        }
    }

    void written()
    {
        attempt.reset();
        if (chunk) {
            chunk->completed();
            if (chunk->committed()) {
                status = Status::Ok();
            }
        }
        if (status.ok()) {
            owner->report_.durable_committed = true;
            // The checkpoint still owns publication, so a later ordinary
            // flush cannot publish before this reset.
            owner->preparation_->core->publisher().note_persistent_flush();
            // This round installed every page it wrote when it published
            // its capture, before the root was committed.
            if (const auto store = owner->preparation_->core->page_chunk_store()) {
                store->pages_installed(0);
            }
            if (auto *diagnostics = owner->preparation_->options.diagnostics) {
                diagnostics->written_frames.store(owner->report_.written_frames, std::memory_order_release);
                diagnostics->total_written_frames.fetch_add(owner->report_.written_frames, std::memory_order_relaxed);
            }
            owner->report_.writeback_completed = true;
            if (local) {
                pages = local->result().checkpoint->pages;
            }
        }
        reconcile(std::move(status));
    }

    void reconcile(Status result)
    {
        auto &p       = *owner->preparation_;
        auto &report  = owner->report_;
        report.status = std::move(result);
        std::shared_ptr<SnapshotBaseline> baseline;
        if (report.durable_committed) {
            report.durable_coverage     = p.core->durable_coverage();
            report.snapshot_sequence    = p.core->snapshot_sequence();
            baseline                    = detail::reserved_shared<SnapshotBaseline>(p.finish);
            baseline->generation        = view->generation;
            baseline->capture_token     = report.checkpoint_token;
            baseline->coverage          = report.durable_coverage;
            baseline->snapshot_sequence = report.snapshot_sequence;
            baseline->page_store_id     = pages->page_store_id;
            baseline->gc_floor          = view->gc_floor;
            baseline->wal_offset        = p.core->page_chunk_store() ? owner->wal_offset_ : 0;
            baseline->pages             = pages;
        }
        auto request                = detail::reserved_shared<PublicationRequest>(p.finish, p.finish);
        request->transaction.record = detail::reserved_shared<InstallRecord>(
            p.finish, InstallToken{.generation = view->generation, .sequence = report.checkpoint_token});
        request->transaction.checkpoint = {.action   = report.durable_committed ? CheckpointAction::Commit
                                                                                : CheckpointAction::Abort,
                                           .token    = report.checkpoint_token,
                                           .baseline = std::move(baseline)};
        if (report.durable_committed && view->stats.kv_unknown_pages == 0) {
            auto summary                         = pages->frames.shape();
            summary.covered_slot                 = view->coverage;
            summary.live_kv                      = view->stats.kv_known_count;
            summary.live_key_bytes               = view->stats.key_known_bytes;
            summary.live_logical_bytes           = view->stats.kv_known_bytes;
            summary.live_value_bytes             = summary.live_logical_bytes - summary.live_key_bytes;
            request->transaction.summary         = summary;
            request->transaction.expected_l1_seq = view->l1_seq;
        }
        request->on_done = [self = shared_from_this()](PublicationResult published) {
            self->finish(published.status.ok() ? self->owner->report_.status : std::move(published.status));
        };
        if (!p.core->publisher().try_submit_checkpoint_completion(request)) {
            finish(Status::unavailable("flush completion publication unavailable"));
        }
    }

    void finish(Status result) noexcept
    {
        if (metrics) {
            (void)metrics->finish(result.ok() ? TreeOutcome::Success : TreeOutcome::Error, tree_metrics_now_ns());
        }
        owner->report_.status = result;
        owner->finished_      = true;
        if (result.ok() && owner->preparation_->options.with_page_relocation) {
            const auto &store = owner->preparation_->core->page_chunk_store();
            if (store && store->sparse_strips) {
                store->sparse_strips->completed(owner->preparation_->options.write.frames.exclusion.strips);
            }
        }
        owner->pages_.reset();
        owner->inherited_.reset();
        owner->initial_.reset();
        if (result.ok() && owner->report_.durable_committed) {
            checkpoint_detail::schedule_free_blocks(*owner->preparation_->core, owner->preparation_->ticket);
        }
        try {
            done(std::move(result), 0);
        }
        catch (...) {
            CRB_LOG_ERROR("persistent flush completion receiver threw");
        }
    }
};

void FlushPersistence::commit(std::shared_ptr<const TreeRoot> view, FlushBatch::MaintenanceComplete done)
try {
    auto commit   = detail::reserved_shared<Commit>(preparation_->control);
    commit->owner = shared_from_this();
    commit->view  = std::move(view);
    commit->done  = done;
    commit->start();
}
catch (const std::bad_alloc &) {
    done(Status::resource_exhausted("flush metadata control reserve exhausted"), 0);
}

size_t FlushPersistence::commit_control_allocation_bound() noexcept
{
    return detail::shared_allocation_bound<Commit>();
}
} // namespace crowdb::tree
