// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "runtime_tree_access.h"

#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <vector>
#ifdef CROWDB_TREE_TEST_UTIL
namespace crowdb::tree
{
struct MemTableAccess_for_tests
{
    // A flush that has closed its sources and drained their writers. It waits
    // before its first leaf handoff, or has finished when the captured prefix
    // holds nothing to hand off.
    struct Capture
    {
        struct Pause
        {
            std::mutex              mutex;
            std::condition_variable changed;
            std::function<void()>   resume;
            bool                    reached  = false;
            bool                    finished = false;
        };

        Capture()                           = default;
        Capture(Capture &&)                 = default;
        Capture &operator=(Capture &&)      = default;
        Capture(const Capture &)            = delete;
        Capture &operator=(const Capture &) = delete;

        ~Capture()
        {
            release();
        }

        // Whether the flush is held before its first leaf handoff.
        [[nodiscard]] bool waiting() const
        {
            std::scoped_lock lock(pause->mutex);
            return static_cast<bool>(pause->resume);
        }

        void release()
        {
            std::function<void()> resume;
            if (pause) {
                std::scoped_lock lock(pause->mutex);
                resume = std::exchange(pause->resume, {});
            }
            if (resume) {
                resume();
            }
        }

        std::shared_ptr<Pause> pause;
        std::future<Status>    flushed;
        // The sources the flush captured: the last one was active before it.
        std::vector<std::shared_ptr<MemTable>> tables;
    };

    static Capture capture(Crowdbtree &tree)
    {
        Capture    result;
        const auto before = RuntimeTreeAccess_for_tests::capture(tree);
        result.tables.assign(before->sources->tables.begin(), before->sources->tables.end());
        auto pause = std::make_shared<Capture::Pause>();
        RuntimeTreeAccess_for_tests::core(tree).set_flush_handoff_wait_for_tests(
            [pause](uint64_t, std::function<void()> ready) {
                std::scoped_lock lock(pause->mutex);
                if (pause->reached) {
                    return false;
                }
                pause->reached = true;
                pause->resume  = std::move(ready);
                pause->changed.notify_all();
                return true;
            });
        result.pause   = pause;
        result.flushed = std::async(std::launch::async, [&tree, pause] {
            auto             status = tree.flush();
            std::scoped_lock lock(pause->mutex);
            pause->finished = true;
            pause->changed.notify_all();
            return status;
        });
        std::unique_lock lock(pause->mutex);
        pause->changed.wait(lock, [&] { return pause->reached || pause->finished; });
        return result;
    }

    static auto active(Crowdbtree &tree)
    {
        return RuntimeTreeAccess_for_tests::capture(tree)->sources->tables.back();
    }

    static auto sources(Crowdbtree &tree)
    {
        return RuntimeTreeAccess_for_tests::capture(tree)->sources->tables;
    }

    // Let the captured flush hand off its prefix and wait for it to finish.
    static void publish(Crowdbtree &tree, Capture &capture)
    {
        capture.release();
        auto status = capture.flushed.get();
        RuntimeTreeAccess_for_tests::core(tree).set_flush_handoff_wait_for_tests({});
        if (!status.ok()) {
            throw std::runtime_error(status.to_string());
        }
    }
};
} // namespace crowdb::tree
#endif
