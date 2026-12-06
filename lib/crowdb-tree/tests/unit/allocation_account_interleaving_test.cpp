// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "allocation_account_test_support.h"

#include <atomic>
#include <thread>

namespace crowdb::tree::detail
{
namespace
{
using namespace test_allocation_account;

void publish(std::atomic<bool> &flag) noexcept
{
    flag.store(true, std::memory_order_release);
    flag.notify_one();
}

void await(std::atomic<bool> &flag) noexcept
{
    flag.wait(false, std::memory_order_acquire);
}

TEST(AllocationAccountInterleaving, TransferWaitsForAnAccessThatEnteredBeforeIt)
{
    TestAccounts test;
    ASSERT_TRUE(test.budget->claim(59));
    std::atomic<bool> entered{false};
    std::atomic<bool> resume{false};
    std::atomic<bool> waiting{false};
    std::atomic<bool> completed{false};
    Status            result;
    std::thread       writer([&] {
        AllocationAccountTestAccess::release_for_tests(*test.budget, 59, [&](Step, size_t) noexcept {
            publish(entered);
            await(resume);
        });
    });
    await(entered);
    std::thread transfer([&] {
        result =
            AllocationAccountTestAccess::rebind_for_tests(*test.budget, test.next, [&](Step step, size_t) noexcept {
                if (step == Step::kWaitForEntered) {
                    publish(waiting);
                }
            });
        publish(completed);
    });
    await(waiting);
    EXPECT_FALSE(completed.load(std::memory_order_acquire));
    // Nothing moves while the release is inside, and the closed account admits no growth.
    EXPECT_EQ(test.next->snapshot().allocated[kRouting], 0U);
    EXPECT_EQ(test.old->snapshot().allocated[kRouting], test.base + 59);
    EXPECT_FALSE(test.budget->claim(1));
    publish(resume);
    writer.join();
    transfer.join();
    ASSERT_TRUE(result.ok()) << result.to_string();
    // The release finished on the old account before the transfer took the rest.
    EXPECT_EQ(test.old->snapshot().allocated[kRouting], 0U);
    EXPECT_TRUE(test.budget->claim(1));
    test.budget->release(1);
    test.expect_only_control(test.next);
    test.finish();
}

TEST(AllocationAccountInterleaving, ASecondTransferIsRefusedWhileOneIsInProgress)
{
    TestAccounts test;
    ASSERT_TRUE(test.budget->claim(67));
    Status     second;
    bool       tried = false;
    const auto first =
        AllocationAccountTestAccess::rebind_for_tests(*test.budget, test.next, [&](Step step, size_t) noexcept {
            if (!tried && step == Step::kClosed) {
                tried  = true;
                second = test.budget->rebind(test.old);
            }
        });
    ASSERT_TRUE(first.ok()) << first.to_string();
    EXPECT_TRUE(tried);
    EXPECT_EQ(second.code(), Code::kUnavailable);
    EXPECT_EQ(test.next->snapshot().allocated[kRouting], test.base + 67);
    EXPECT_EQ(test.old->snapshot().allocated[kRouting], 0U);
    test.budget->release(67);
    test.expect_only_control(test.next);
    test.finish();
}

TEST(AllocationAccountInterleaving, ReopenWaitsForEnteredWriterBeforeAcceptingNewClaims)
{
    TestAccounts test;
    ASSERT_TRUE(test.budget->claim(61));
    std::atomic<bool> release_started{false};
    std::atomic<bool> writer_entered{false};
    std::atomic<bool> resume_writer{false};
    std::atomic<bool> reopen_waiting{false};
    std::atomic<bool> completed{false};
    Status            result;
    std::thread       writer([&] {
        await(release_started);
        AllocationAccountTestAccess::release_for_tests(*test.budget, 61, [&](Step, size_t) noexcept {
            publish(writer_entered);
            await(resume_writer);
        });
    });
    std::thread       transfer([&] {
        bool injected = false;
        result =
            AllocationAccountTestAccess::rebind_for_tests(*test.budget, test.next, [&](Step step, size_t) noexcept {
                if (!injected && step == Step::kBeforeReopen) {
                    injected = true;
                    publish(release_started);
                    await(writer_entered);
                }
                if (step == Step::kWaitForWriter) {
                    publish(reopen_waiting);
                }
            });
        publish(completed);
    });
    await(reopen_waiting);
    EXPECT_FALSE(completed.load(std::memory_order_acquire));
    EXPECT_FALSE(test.budget->claim(1));
    publish(resume_writer);
    writer.join();
    transfer.join();
    ASSERT_TRUE(result.ok()) << result.to_string();
    EXPECT_TRUE(test.budget->claim(1));
    test.budget->release(1);
    test.expect_only_control(test.next);
    test.finish();
}
} // namespace
} // namespace crowdb::tree::detail
