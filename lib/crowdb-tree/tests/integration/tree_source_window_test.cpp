// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_access.h"
#include "crowdb-tree/crowdb-tree.h"

#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <latch>
#include <thread>

namespace crowdb::tree
{
namespace
{
TEST(TreeSourceWindow, LargeConfiguredCountMakesContinuousProgressWithinTheReadWindow)
{
    Config config;
    config.memtable_flush_entries = 32;
    config.memtable_flush_bytes   = SIZE_MAX;
    config.max_memtable_count     = 1024;
    Crowdbtree tree(config);
    auto      *core = TreeCoreAccess::get(tree);
    for (size_t index = 0; index < 4096; ++index) {
        const auto status = tree.put("key-" + std::to_string(index), "value");
        ASSERT_TRUE(status.ok()) << index << ": " << status.to_string();
        ASSERT_LE(core->capture()->sources->tables.size(), core->read_limits().max_memtables - 1);
    }
    EXPECT_EQ(core->config().max_memtable_count, 1024U);
    EXPECT_GT(core->capture()->coverage, 0U);
    auto status = tree.flush();
    ASSERT_TRUE(status.ok()) << status.to_string();
    for (size_t index = 0; index < 4096; ++index) {
        GetView value;
        status = core->get("key-" + std::to_string(index), &value);
        ASSERT_TRUE(status.ok()) << index << ": " << status.to_string();
        ASSERT_EQ(value.value().to_string(), "value");
    }
    ASSERT_TRUE(tree.put("after-drain", "next").ok());
}

TEST(TreeSourceWindow, FiveThousandSequentialVersionsFlushWithDefaultQuotas)
{
    Crowdbtree tree(Config{});
    auto      *core = TreeCoreAccess::get(tree);
    for (uint64_t slot = 1; slot <= 5000; ++slot) {
        Batch batch;
        batch.ops.push_back({.key = "key", .kind = OpKind::kPut, .value = std::to_string(slot)});
        const auto status = tree.apply(slot, batch);
        ASSERT_TRUE(status.ok()) << "slot " << slot << ": " << status.to_string();
        // Source-window coverage requires each previous write's physical
        // retirement to finish before admitting the next bounded allocation.
        core->binding()->account()->drain_retirements();
    }
    const auto status = tree.flush();
    ASSERT_TRUE(status.ok()) << status.to_string();
    EXPECT_EQ(tree.contiguous_slot(), 5000U);
    EXPECT_EQ(tree.get_view("key").value().to_string(), "5000");
}

#ifdef CROWDB_TREE_TEST_UTIL
TEST(TreeSourceWindow, WriterCreditReturnsOnlyAfterPhysicalRetirement)
{
    Config             config;
    TreeRuntimeOptions host;
    host.workers = 1;
    ASSERT_TRUE(TreeRuntime::create(host, &config.runtime).ok());
    config.runtime_binding.limits.writer_bytes = 2 * 1024 * 1024;
    Crowdbtree tree(config);
    auto      *core    = TreeCoreAccess::get(tree);
    const auto binding = core->binding();
    binding->drain();

    struct Gate
    {
        std::latch entered{1}, release{1};
    } gate;

    const std::string   payload(32 * 1024, 'v');
    std::future<Status> writes;

    auto unblock = [binding](Gate *gate) {
        gate->release.count_down();
        binding->drain();
    };
    std::unique_ptr<Gate, decltype(unblock)> cleanup(&gate, unblock);
    ASSERT_TRUE(binding->cpu()
                    ->try_submit(
                        binding->lane(),
                        [](void *context) noexcept {
                            auto &gate = *static_cast<Gate *>(context);
                            gate.entered.count_down();
                            gate.release.wait();
                        },
                        &gate)
                    .ok());
    gate.entered.wait();
    writes                  = std::async(std::launch::async, [&] {
        for (uint64_t slot = 1; slot <= 128; ++slot) {
            Batch batch{.ops = {{.key = "key", .kind = OpKind::kPut, .value = std::to_string(slot) + payload}}};
            auto  status = tree.apply(slot, batch);
            if (!status.ok()) {
                return status;
            }
        }
        return Status::Ok();
    });
    constexpr auto category = static_cast<size_t>(detail::BudgetClass::kAdmittedWriter);
    const auto     deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (binding->account()->snapshot().allocated[category] <= config.runtime_binding.limits.writer_bytes / 2 &&
           std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(writes.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
    EXPECT_GT(tree.contiguous_slot(), 1U);
    EXPECT_LT(tree.contiguous_slot(), 128U);
    EXPECT_GT(binding->account()->retirements_pending_for_tests(), 0U);
    const auto held = binding->account()->snapshot().allocated[category];
    EXPECT_GT(held, config.runtime_binding.limits.writer_bytes / 2);
    cleanup.reset();
    const auto status = writes.get();
    ASSERT_TRUE(status.ok()) << status.to_string();
    binding->account()->drain_retirements();
    EXPECT_LT(binding->account()->snapshot().allocated[category], held / 2);
    EXPECT_EQ(tree.contiguous_slot(), 128U);
    EXPECT_EQ(tree.get_view("key").value().to_string(), "128" + payload);
    const Batch next{.ops = {{.key = "key", .kind = OpKind::kPut, .value = "continued"}}};
    ASSERT_TRUE(tree.apply(129, next).ok());
    EXPECT_EQ(tree.contiguous_slot(), 129U);
    EXPECT_EQ(tree.get_view("key").value().to_string(), "continued");
}
#endif

} // namespace
} // namespace crowdb::tree
