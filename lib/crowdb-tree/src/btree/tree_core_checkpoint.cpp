// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_bound.h"
#include "btree/tree_core_checkpoint_internal.h"
#include "btree/tree_core_internal.h"
#include "crowdb-common/log.h"
#include "page_store/checkpoint_page_store.h"
#include "snapshot/flush_persistence.h"
#include "snapshot/operation_wait.h"

namespace crowdb::tree
{
Status TreeCore::prepare_checkpoint(const CheckpointOptions &options, std::shared_ptr<CheckpointOperation> *out)
{
    return prepare_checkpoint(options, out, {});
}

Status TreeCore::prepare_checkpoint(const CheckpointOptions &options, std::shared_ptr<CheckpointOperation> *out,
                                    std::shared_ptr<TreeOperationLifetime::Ticket> accepted)
try {
    if (options.with_page_relocation && options.mode != CheckpointMode::Durable) {
        return Status::invalid_argument("page relocation requires a durable checkpoint");
    }
    State::Ingress admission(*state_);
    if ((!accepted && admission.owner == nullptr) || (!local_page_store() && !page_chunk_store()) ||
        async_page_store() == nullptr) {
        return Status::unavailable("checkpoint requires an open reloadable backend");
    }
    if (out == nullptr || *out) {
        return Status::invalid_argument();
    }
    std::shared_ptr<checkpoint_detail::Preparation> preparation;
    auto status = prepare_checkpoint_state(options, std::move(accepted), &preparation);
    if (!status.ok()) {
        return status;
    }
    const auto &credit = preparation->control;
    using namespace detail;
    std::shared_ptr<FlushPersistence> persistence;
    if (options.mode == CheckpointMode::Durable) {
        persistence = reserved_shared<FlushPersistence>(
            credit, preparation, page_chunk_store() ? page_chunk_store()->requested_wal_offset() : 0);
    }
    return CheckpointOperation::create(
        preparation, publisher(), local_page_store(), preparation->ticket->page_store(async_page_store()),
        binding()->cpu(), binding()->lane(), preparation->options,
        {.bytes = credit, .io = {}, .cpu_progress = state_->apply_dispatcher}, preparation->finish, {},
        [preparation, persistence, controller = state_->flush.get(),
         initial_options = &state_->preparation](std::shared_ptr<FlushOperation> *handoff) {
            if (persistence) {
                auto flush_options        = *initial_options;
                flush_options.store       = preparation->ticket->page_store(preparation->core->async_page_store());
                flush_options.persistent  = true;
                flush_options.persistence = persistence;
                return controller->prepare(flush_options, handoff, &preparation->handoff_blocked);
            }
            return preparation->core->prepare_flush(handoff, preparation->ticket);
        },
        [preparation](const TreeRoot &view, const CapturedWritePlan *plan, CheckpointWork *work) {
            return preparation->work(view, plan, work);
        },
        out, persistence ? CheckpointOperation::PrepareCleanup{} : CheckpointOperation::PrepareCleanup{[preparation] {
            checkpoint_detail::schedule_free_blocks(*preparation->core, preparation->ticket);
        }},
        {},
        [preparation, persistence, progress = state_->apply_progress] {
            if (persistence) {
                const auto result = persistence->result();
                if (result && result->status.ok() && result->durable_committed) {
                    preparation->core->resume_capacity();
                }
            }
            progress->advance();
        },
        {}, page_chunk_store(),
        [preparation](std::shared_ptr<const TreeRoot> view, uint64_t pid,
                      std::shared_ptr<PageSplitOperation> *operation) {
            return preparation->structure(std::move(view), pid, operation);
        },
        persistence ? CheckpointOperation::AfterFlush{[persistence] { return persistence->result(); }}
                    : CheckpointOperation::AfterFlush{});
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}

Status TreeCore::prepare_checkpoint_state(const CheckpointOptions                         &options,
                                          std::shared_ptr<TreeOperationLifetime::Ticket>   accepted,
                                          std::shared_ptr<checkpoint_detail::Preparation> *out)
{
    using namespace detail;
    const auto &credit                    = state_->work_allocations;
    auto        preparation               = reserved_shared<checkpoint_detail::Preparation>(credit);
    preparation->control                  = credit;
    preparation->finish                   = credit;
    preparation->work_allocations         = state_->work_allocations;
    preparation->core                     = this;
    preparation->options                  = options;
    preparation->structure_options        = state_->preparation.maintenance;
    preparation->options.diagnostics      = &state_->checkpoint_diagnostics;
    preparation->options.handoff_progress = state_->apply_progress;
    preparation->options.handoff_blocked  = &preparation->handoff_blocked;
    preparation->cpu_progress             = state_->apply_dispatcher;
    if (accepted) {
        // A finite child shares its parent's accepted lifetime; no second
        // per-Tree operation slot is consumed.
        preparation->ticket = std::move(accepted);
    }
    else {
        auto status = operation_lifetime().acquire(credit, &preparation->ticket);
        if (!status.ok()) {
            return status;
        }
    }
    *out = std::move(preparation);
    return Status::Ok();
}

Status TreeCore::prepare_capacity_flush(FlushPreparationOptions                       *out,
                                        std::shared_ptr<TreeOperationLifetime::Ticket> accepted)
{
    auto options  = checkpoint_detail::defaults(*this);
    options.cause = TreeWorkCause::CachePressure;
    std::shared_ptr<checkpoint_detail::Preparation> preparation;
    auto status = prepare_checkpoint_state(options, std::move(accepted), &preparation);
    if (!status.ok()) {
        return status;
    }
    // Only the host's paired checkpoint request advances the WAL replay point.
    auto persistence = detail::reserved_shared<FlushPersistence>(
        preparation->control, preparation, page_chunk_store() ? page_chunk_store()->durable_wal_offset() : 0);
    out->persistent  = true;
    out->persistence = std::move(persistence);
    return Status::Ok();
}

Status TreeCore::prepare_writeback(std::shared_ptr<CheckpointOperation> *out)
{
    auto options               = checkpoint_detail::defaults(*this);
    options.mode               = CheckpointMode::Writeback;
    options.cause              = TreeWorkCause::CachePressure;
    options.select_oldest_page = true;
    return prepare_checkpoint(options, out);
}

Status TreeCore::checkpoint(uint64_t *coverage, uint64_t *sequence)
{
    std::shared_ptr<CheckpointOperation> operation;
    auto                                 status = prepare_checkpoint(checkpoint_detail::defaults(*this), &operation);
    if (status.ok()) {
        status = detail::wait_snapshot_operation(operation);
    }
    if (status.ok()) {
        if (coverage != nullptr) {
            *coverage = operation->result().durable_coverage;
        }
        if (sequence != nullptr) {
            *sequence = operation->result().snapshot_sequence;
        }
        operation.reset();
    }
    return status;
}
} // namespace crowdb::tree
