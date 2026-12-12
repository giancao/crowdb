// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "btree/tree_core_access.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <future>

namespace crowdb::tree
{
TEST(TreeCoreFlushReadBudget, CapturedLeafOnlyTreeLeavesDefaultRoutingCreditForReads)
{
    Config options;
    ASSERT_TRUE(TreeRuntime::create({}, &options.runtime).ok());
    Crowdbtree tree(options);
    ASSERT_TRUE(tree.put("key", "value").ok());
    auto *core = TreeCoreAccess::get(tree);
    ASSERT_EQ(core->capture()->stats.inner_pages, 0U);
    ASSERT_EQ(core->cache()->retained_page_limit(), 256U);
    // Hold a flush after it captured its sources, before its leaf handoff.
    std::promise<std::function<void()>> paused;
    std::atomic<bool>                   armed{true};
    core->set_flush_handoff_wait_for_tests([&](uint64_t, std::function<void()> ready) {
        if (!armed.exchange(false)) {
            return false;
        }
        paused.set_value(std::move(ready));
        return true;
    });
    auto flushed = std::async(std::launch::async, [&] { return tree.flush(); });
    auto resume  = paused.get_future();
    if (resume.wait_for(std::chrono::seconds(5)) != std::future_status::ready) {
        armed.store(false);
        ADD_FAILURE() << "flush did not reach its leaf handoff";
        (void)flushed.get();
        core->set_flush_handoff_wait_for_tests({});
        return;
    }
    GetView    value;
    const auto read = core->get("key", &value);
    EXPECT_TRUE(read.ok()) << read.to_string();
    EXPECT_EQ(value.value().to_string(), "value");
    // Always finish the accepted flush before the host's blocking close.
    resume.get()();
    EXPECT_TRUE(flushed.get().ok());
    core->set_flush_handoff_wait_for_tests({});
}
} // namespace crowdb::tree
