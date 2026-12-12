// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/flush_controller_test.h"
#include "btree/tree_core_access.h"
#include "crowdb-tree/crowdb-tree.h"

#include <gtest/gtest.h>

#include <barrier>
#include <chrono>
#include <thread>

namespace crowdb::tree
{
namespace
{

// Opening a native cursor waits for the publication that reserves its page
// ids. Called on a runtime worker it returns at once and opens nothing; the
// same call succeeds on the host thread afterwards.
TEST(SourceHostWait, NativeCursorRejectsWorkerWait)
{
    Config             config;
    TreeRuntimeOptions host;
    host.workers         = 1;
    host.backend_workers = 1;
    ASSERT_TRUE(TreeRuntime::create(host, &config.runtime).ok());
    Crowdbtree tree(config);
    ASSERT_TRUE(tree.put("key", "value").ok());

    struct Request
    {
        Crowdbtree                          *tree;
        Status                               cursor;
        std::unique_ptr<NativeFrameIterator> frames;
        std::atomic<bool>                    done{false};
    } request{.tree = &tree, .cursor = Status::Ok(), .frames = nullptr};

    auto call = [](void *context) noexcept {
        auto &state  = *static_cast<Request *>(context);
        state.cursor = state.tree->open_native_frame_iterator(nullptr, &state.frames);
        state.done.store(true, std::memory_order_release);
        state.done.notify_one();
    };
    auto *core = TreeCoreAccess::get(tree);
    ASSERT_TRUE(core->binding()->cpu()->try_submit(core->binding()->lane(), call, &request).ok());
    while (!request.done.load(std::memory_order_acquire)) {
        request.done.wait(false);
    }
    EXPECT_EQ(request.cursor.code(), Code::kUnavailable) << request.cursor.to_string();
    EXPECT_EQ(request.frames, nullptr);

    const auto status = tree.open_native_frame_iterator(nullptr, &request.frames);
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_NE(request.frames, nullptr);
}

TEST(SourceHostWait, PreparedFlushPreservesInputsAndResumesAnOrdinaryWriter)
{
    Config             config;
    TreeRuntimeOptions host;
    host.workers         = 1;
    host.backend_workers = 1;
    ASSERT_TRUE(TreeRuntime::create(host, &config.runtime).ok());
    config.memtable_flush_bytes   = SIZE_MAX;
    config.memtable_flush_entries = UINT32_MAX;
    Crowdbtree tree(config);
    auto      *core = TreeCoreAccess::get(tree);
    ASSERT_TRUE(tree.put("first", "before").ok());
    core->binding()->drain();
    std::shared_ptr<FlushOperation> prepared;
    ASSERT_TRUE(core->prepare_flush(&prepared).ok());
    const auto        baseline = core->operation_lifetime().outstanding();
    std::atomic<bool> done{false};
    Status            written;
    std::thread       writer([&] {
        written = tree.put("second", "unmoved");
        done.store(true, std::memory_order_release);
    });
    const auto        until = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (core->operation_lifetime().outstanding() <= baseline && !done.load(std::memory_order_acquire) &&
           std::chrono::steady_clock::now() < until) {
        std::this_thread::yield();
    }
    EXPECT_GT(core->operation_lifetime().outstanding(), baseline);
    EXPECT_FALSE(done.load(std::memory_order_acquire));
    const auto flushed = prepared->wait();
    writer.join();
    ASSERT_TRUE(flushed.ok()) << flushed.to_string();
    ASSERT_TRUE(written.ok()) << written.to_string();
    EXPECT_EQ(tree.contiguous_slot(), 2U);
    EXPECT_EQ(tree.get_view("second").value().to_string(), "unmoved");
}

TEST(SourceHostWait, ConcurrentFlushCallersJoinFiniteWorkWithoutFailingAdmission)
{
    Config             config;
    TreeRuntimeOptions host;
    host.workers         = 1;
    host.backend_workers = 1;
    ASSERT_TRUE(TreeRuntime::create(host, &config.runtime).ok());
    config.memtable_flush_bytes   = SIZE_MAX;
    config.memtable_flush_entries = UINT32_MAX;
    Crowdbtree tree(config);
    for (size_t i = 0; i < 100; ++i) {
        ASSERT_TRUE(tree.put(std::to_string(i), "value").ok());
    }
    std::barrier               start(4);
    std::array<Status, 4>      results;
    std::array<std::thread, 4> workers;
    for (size_t i = 0; i < workers.size(); ++i) {
        workers[i] = std::thread([&, i] {
            start.arrive_and_wait();
            for (size_t step = 0; step < 16; ++step) {
                results[i] = tree.flush();
                if (!results[i].ok()) {
                    return;
                }
            }
        });
    }
    for (auto &worker : workers) {
        worker.join();
    }
    for (const auto &result : results) {
        EXPECT_TRUE(result.ok()) << result.to_string();
    }
    EXPECT_EQ(TreeCoreAccess::get(tree)->capture()->coverage, 100U);
}
} // namespace
} // namespace crowdb::tree
