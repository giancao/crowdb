// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "flush_report_sender.h"
#include "flush_reservation.h"
#include "source_admission.h"

namespace crowdb::tree
{
class ApplyProgress;
class SourcePause;

struct FlushReservePlan
{
    std::shared_ptr<const TreeRoot>      view    = nullptr;
    std::shared_ptr<const SourceCatalog> sources = nullptr;
    detail::FlushReserveBounds           bounds{};
    std::shared_ptr<SourcePause>         pause = nullptr;
};

class FlushOperation
{
    struct State;

  public:
    ~FlushOperation();
    FlushOperation(const FlushOperation &)                                 = delete;
    FlushOperation                      &operator=(const FlushOperation &) = delete;
    [[nodiscard]] detail::CallbackSender sender() noexcept;
    [[nodiscard]] FlushReportSender      report_sender() noexcept;
    // Host-only: wait for an existing connection, then run this finite operation.
    // The optional output is the terminal snapshot from this connection.
    // Asynchronous sender connections reject concurrent use instead.
    [[nodiscard]] Status wait(FlushResult *out = nullptr);
    void                 request_stop() noexcept;
    // Read only after terminal. A retry preserves batch/capture identities.
    [[nodiscard]] const FlushResult &result() const noexcept;

  private:
    friend class FlushController;

    explicit FlushOperation(std::shared_ptr<State> state) : state_(std::move(state))
    {
    }

    static void            submit(void *source, detail::CallbackComplete complete, void *context);
    static void            submit_report(void *source, FlushReportComplete complete, void *context);
    std::shared_ptr<State> state_;
};

// One controller per Tree owns repair state even if a caller drops its handle.
// Before enabling writes, the host must publish SourceAdmission::catalog()'s
// complete initial membership with the initial Tree mapping. Runtime, source
// admission, publisher and contiguous tracker outlive all operation callbacks.
class FlushController
{
  public:
#ifdef CROWDB_TREE_TEST_UTIL
    void set_handoff_wait_for_tests(std::function<bool(uint64_t, std::function<void()>)> callback);
#endif
    FlushController(PublicationCoordinator &publisher, detail::FlushRuntime &runtime, SourceAdmission &sources,
                    const std::atomic<uint64_t> &contiguous, std::shared_ptr<detail::FlushRuntime::Lane> lane,
                    FlushBatchOptions options = {}, FlushBatch::Maintenance maintenance = {},
                    std::shared_ptr<detail::AllocationReservation> lifecycle = {},
                    std::shared_ptr<ApplyProgress>                 progress  = {});
    [[nodiscard]] static size_t allocation_bound() noexcept;
    [[nodiscard]] size_t        source_window() const noexcept;
    [[nodiscard]] Status        check_rotation(const FlushPreparationOptions &preparation, const TreeRoot &view,
                                               const SourceCatalog &catalog, WriteFootprint sealed) const;
    ~FlushController();
    FlushController(const FlushController &)            = delete;
    FlushController &operator=(const FlushController &) = delete;

    // The caller has already acquired whole-batch metadata credit against the
    // named immutable state. A stale sequence fails before source closure.
    // Omitting the sequence captures it here for standalone callers. Existing
    // repair work is returned unchanged; only a completed operation permits a
    // new capture. The supplied maintenance callback owns its reclaim admission.
    [[nodiscard]] Status prepare(std::shared_ptr<AllocationBudget> metadata, std::shared_ptr<FlushOperation> *out,
                                 std::optional<uint64_t> expected_commit_seq = {});
    // Derive the complete handoff bound from source admission caps and the
    // immutable mapping, acquire all progress partitions, then prepare their
    // loader/maintenance consumers. Rejection leaves sources open.
    [[nodiscard]] Status prepare(const FlushPreparationOptions &preparation, std::shared_ptr<FlushOperation> *out);
    [[nodiscard]] Status prepare(const FlushPreparationOptions &preparation, std::shared_ptr<FlushOperation> *out,
                                 bool *blocked);
    // Return existing repair work, or a complete immutable-state reserve plan.
    // The caller may await each named partition without holding this gate.
    [[nodiscard]] Status prepare_or_plan(const FlushPreparationOptions   &preparation,
                                         std::shared_ptr<FlushOperation> *existing, FlushReservePlan *plan);
    [[nodiscard]] Status prepare_prepaid(const FlushPreparationOptions &preparation, const FlushReservePlan &plan,
                                         detail::FlushCredits credits, std::shared_ptr<FlushOperation> *out);
    // Reject new prepare calls without cancelling accepted work. The host
    // awaits operation terminals and releases writers before draining and
    // destroying the shared runtime, source admission or publisher.
    void close() noexcept;
    // Teardown requests discard through the existing preparation owner without
    // waiting. An active preparer consumes the request when leaving. Running
    // operations retain their own state; the controller must not retain page store
    // tickets while the host awaits their drain.
    void release_pending() noexcept;

  private:
    struct State;
    Status prepare_impl(std::shared_ptr<AllocationBudget> metadata, std::shared_ptr<FlushOperation> *out,
                        std::optional<uint64_t> expected_commit_seq, const FlushPreparationOptions *preparation,
                        const FlushReservePlan *plan = nullptr, detail::FlushCredits *credits = nullptr,
                        bool *blocked = nullptr);
    detail::ReservedUnique<State> state_;
};
} // namespace crowdb::tree
