// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "snapshot/local_checkpoint.h"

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
};

struct LocalRecoveryResult
{
    Status                                   status;
    std::shared_ptr<ExtentLedger>            ledger;
    std::shared_ptr<LocalCheckpointRegistry> registry;
    // The roots of the recovered root catalog, oldest first.
    std::shared_ptr<const LocalRootSet> roots;
    // Pages of the newest root that validated; this is the root to open.
    std::shared_ptr<const CapturedDurablePages> latest;
};

// Startup-only bootstrap of an exclusive local allocation domain. It reads
// the newest commit record whose root catalog verifies and protects the
// metadata and page/overflow extents of every root the catalog lists before
// enabling allocation. Only the newest root is opened: its frames are checked
// through bounded windows to rebuild precise overflow dependencies, and a
// root that fails this check is dropped in favour of the next older one. The
// other commit record's catalog and the roots only it lists stay protected
// until the next commit overwrites that record. Raw payloads are not
// retained. Routing/live publication construction is a separate consumer of
// the recovered mapping.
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
