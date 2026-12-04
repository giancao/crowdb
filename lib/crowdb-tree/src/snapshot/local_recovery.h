// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "snapshot/local_checkpoint.h"
#include "snapshot/local_root_request.h"

namespace crowdb::tree
{
struct LocalRecoveryLimits
{
    size_t max_segments            = 1U << 16;
    size_t max_frames              = 1024 * 1024;
    size_t max_blob_bytes          = 1024 * 1024;
    size_t max_frame_bytes         = 1024 * 1024;
    size_t max_overflow_references = 1024 * 1024;
    size_t max_dependency_steps    = 1024 * 1024;
    // Applied by the commits of the recovered domain.
    RootRetentionPolicy retention{};
    LocalRootRequest   *request = nullptr;
};

struct LocalRecoveryResult
{
    bool                                     incomplete_history = false;
    Status                                   status;
    std::shared_ptr<ExtentLedger>            ledger;
    std::shared_ptr<LocalCheckpointRegistry> registry;
    // The roots of the recovered root catalog, oldest first.
    std::shared_ptr<const LocalRootSet> roots;
    // During manual publication these roots still belong to the on-disk catalog.
    std::shared_ptr<LocalRootSet> superseded;
    // Pages of the latest committed root, validated before publication.
    std::shared_ptr<const CapturedDurablePages> latest;
};

// Recover an exclusive local allocation domain from the highest valid commit
// record. Its catalog and newest root must verify before the Tree can open.
// Bounded reads of the newest root's frames rebuild its overflow dependencies.
// Retained roots share extent protection. The previous commit's catalog and
// its additional roots stay protected until that record is overwritten.
class LocalRecoveryOperation
{
    struct State;

  public:
    static Status create(std::shared_ptr<AsyncPageStore> store, std::shared_ptr<detail::FlushRuntime> runtime,
                         std::shared_ptr<detail::FlushRuntime::Lane> lane, ExtentLedgerLimits domain,
                         LocalRecoveryLimits limits, PageLoadBudget budget,
                         std::shared_ptr<LocalRecoveryOperation> *out);
    [[nodiscard]] detail::CallbackSender     sender() noexcept;
    [[nodiscard]] const LocalRecoveryResult &result() const noexcept;
    void                                     request_stop() noexcept;

  private:
    explicit LocalRecoveryOperation(std::shared_ptr<State> state);

    static void                          submit(void *source, detail::CallbackComplete complete, void *context);
    std::shared_ptr<State>               state_;
    std::shared_ptr<LocalRecoveryResult> result_;
};
} // namespace crowdb::tree
