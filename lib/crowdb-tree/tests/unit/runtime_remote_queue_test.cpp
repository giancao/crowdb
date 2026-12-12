// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "btree/flush_runtime.h"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <chrono>
#include <exec/static_thread_pool.hpp>
#include <future>
#include <latch>
#include <thread>
#include <vector>

namespace crowdb::tree::detail
{
namespace
{
TEST(RuntimeRemoteQueue, CompletesWorkForBothTargetsWhileOneWorkerIsOccupied)
{
    using namespace std::chrono_literals;
    FlushRuntime runtime(2, 32);
    auto         lane = std::make_shared<FlushRuntime::Lane>(32);

    struct Gate
    {
        std::promise<void> started;
        std::latch         release{1};
    } gate;

    std::array<std::promise<void>, 2> jobs;
    ASSERT_TRUE(runtime
                    .try_submit(
                        lane,
                        [](void *arg) noexcept {
                            auto &blocked = *static_cast<Gate *>(arg);
                            blocked.started.set_value();
                            blocked.release.wait();
                        },
                        &gate)
                    .ok());
    // Ensure the long-running task is inside its callback before submitting to both targets.
    auto started = gate.started.get_future().wait_for(2s);
    EXPECT_EQ(started, std::future_status::ready);
    for (auto &job : jobs) {
        EXPECT_TRUE(runtime
                        .try_submit(
                            lane, [](void *arg) noexcept { static_cast<std::promise<void> *>(arg)->set_value(); }, &job)
                        .ok());
    }
    for (auto &job : jobs) {
        EXPECT_EQ(job.get_future().wait_for(2s), std::future_status::ready);
    }
    gate.release.count_down();
    runtime.drain();
}

TEST(RuntimeRemoteQueue, ConcurrentSubmittersExecuteEachJobOnce)
{
    constexpr size_t                                            producers    = 4;
    constexpr size_t                                            per_producer = 1024;
    FlushRuntime                                                runtime(4, 128);
    auto                                                        lane = std::make_shared<FlushRuntime::Lane>(128);
    std::array<std::atomic<unsigned>, producers * per_producer> calls{};
    std::latch                                                  start(producers);
    std::vector<std::thread>                                    threads;
    threads.reserve(producers);
    for (size_t p = 0; p < producers; ++p) {
        threads.emplace_back([&, p] {
            start.arrive_and_wait();
            for (size_t j = 0; j < per_producer; ++j) {
                EXPECT_TRUE(runtime
                                .try_submit(
                                    lane,
                                    [](void *arg) noexcept {
                                        static_cast<std::atomic<unsigned> *>(arg)->fetch_add(1,
                                                                                             std::memory_order_relaxed);
                                    },
                                    &calls[(p * per_producer) + j])
                                .ok());
            }
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }
    runtime.drain();
    for (const auto &count : calls) {
        EXPECT_EQ(count.load(), 1U);
    }
}

TEST(RuntimeRemoteQueue, BulkWorkKeepsEveryLogicalPartition)
{
    exec::static_thread_pool               pool(4);
    std::array<std::atomic<unsigned>, 129> calls{};
    for (unsigned round = 1; round <= 64; ++round) {
        const auto scheduler = pool.get_scheduler();
        auto       bulk = stdexec::starts_on(scheduler, stdexec::just()) |
                          stdexec::bulk(stdexec::par_unseq, calls.size(),
                                        [&](size_t i) noexcept { calls[i].fetch_add(1, std::memory_order_relaxed); });
        ASSERT_TRUE(stdexec::sync_wait(std::move(bulk)).has_value());
        for (const auto &count : calls) {
            EXPECT_EQ(count.load(), round);
        }
    }
}
} // namespace
} // namespace crowdb::tree::detail
