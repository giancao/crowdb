// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "flush_operation_internal.h"
#include "host_completion.h"

namespace crowdb::tree
{
Status FlushOperation::wait(FlushResult *out)
{
    if (detail::FlushRuntime::on_worker_thread()) {
        return Status::unavailable("a runtime worker cannot wait for a flush");
    }

    struct Completion
    {
        detail::HostCompletion done;
        Status                 status;
        FlushResult            report;
    } completion;

    auto callback = [](void *context, detail::CallbackSignal signal, Status status, FlushResult report) {
        auto &result = *static_cast<Completion *>(context);
        if (signal == detail::CallbackSignal::kValue) {
            result.report = std::move(report);
        }
        else {
            result.status =
                signal == detail::CallbackSignal::kStopped ? Status::unavailable("flush stopped") : std::move(status);
        }
        result.done.signal();
    };
    auto state = state_;
    while (!state->start(nullptr, &completion, callback, false)) {
        auto observed = state->lifecycle.load(std::memory_order_acquire);
        while ((observed & State::kRunning) != 0) {
            state->lifecycle.wait(observed, std::memory_order_acquire);
            observed = state->lifecycle.load(std::memory_order_acquire);
        }
    }
    completion.done.wait();
    auto status = std::move(completion.status);
    if (status.ok()) {
        status = completion.report.handoff_status.ok() ? completion.report.maintenance_status
                                                       : completion.report.handoff_status;
    }
    if (out != nullptr) {
        *out = std::move(completion.report);
    }
    return status;
}
} // namespace crowdb::tree
