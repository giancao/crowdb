// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/allocation_account.h"
#include "btree/collection_round.h"
#include "btree/tree_core_internal.h"
#include "page_store/chunk/chunk_collection_operation.h"
#include "page_store/chunk/page_chunk_store_state.h"

namespace crowdb::tree
{
namespace
{
// What a maintenance operation on the Chunk catalog is admitted with.
struct ChunkMaintenanceAdmission
{
    std::shared_ptr<PageChunkStoreState> page_store_state;
    PageLoadBudget                       budget;
    std::shared_ptr<AsyncPageStore>      store;
};

Status admit_chunk_maintenance(TreeCore &core, ChunkMaintenanceAdmission *out)
{
    out->page_store_state = std::dynamic_pointer_cast<PageChunkStoreState>(core.page_chunk_store());
    if (!out->page_store_state) {
        return Status::not_supported();
    }
    std::shared_ptr<detail::AllocationAccount> allocations;
    auto status = detail::AllocationAccount::create_ongoing(core.binding()->account(), detail::BudgetClass::kReclaim,
                                                            &allocations);
    if (!status.ok()) {
        return status;
    }
    out->budget.bytes        = std::move(allocations);
    out->budget.cpu_progress = core.binding()->backend_progress();

    std::shared_ptr<TreeOperationLifetime::Ticket> ticket;
    status = core.operation_lifetime().acquire(out->budget.bytes, &ticket);
    if (!status.ok()) {
        return status;
    }
    out->store = ticket->page_store(out->page_store_state->store.get());
    return Status::Ok();
}
} // namespace

Status TreeCore::prepare_chunk_collection(std::shared_ptr<ChunkCollectionOperation> *out)
try {
    if (out == nullptr || *out) {
        return Status::invalid_argument();
    }
    State::Ingress ingress(*state_);
    if (ingress.owner == nullptr) {
        return Status::unavailable();
    }
    ChunkMaintenanceAdmission admitted;
    auto                      status = admit_chunk_maintenance(*this, &admitted);
    if (!status.ok()) {
        return status;
    }
    return ChunkCollectionOperation::create(std::move(admitted.page_store_state), std::move(admitted.store),
                                            binding()->cpu(), binding()->lane(), admitted.budget, out);
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}

Status
TreeCore::prepare_collection_round(detail::InlineFunction<void(const CollectionRoundRoots &, AsyncCompletion)> mark,
                                   std::shared_ptr<CollectionRound>                                           *out)
try {
    if (out == nullptr || *out) {
        return Status::invalid_argument();
    }
    State::Ingress ingress(*state_);
    if (ingress.owner == nullptr) {
        return Status::unavailable();
    }
    ChunkMaintenanceAdmission admitted;
    auto                      status = admit_chunk_maintenance(*this, &admitted);
    if (!status.ok()) {
        return status;
    }
    return CollectionRound::create(publisher(), std::move(admitted.page_store_state), std::move(admitted.store),
                                   binding()->cpu(), binding()->lane(), admitted.budget, std::move(mark), out);
}
catch (const std::bad_alloc &) {
    return Status::resource_exhausted();
}
} // namespace crowdb::tree
