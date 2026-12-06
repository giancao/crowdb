// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// How a collection starts a round on a Chunk page store: retire, list what
// the host keeps, pin the oldest of it.
#include "page_store/chunk/chunk_root_retention.h"

#include <gtest/gtest.h>

#include <string>

namespace crowdb::tree::detail
{
namespace
{
// A host that keeps a fixed set of generations, records the order of the
// calls it receives and can be told to fail one of them.
struct ScriptedCatalog : RootCatalog
{
    std::vector<uint64_t>    kept;
    uint64_t                 retire_count = 0;
    std::vector<std::string> calls;
    std::string              failing;

    [[nodiscard]] Status answer(const std::string &call)
    {
        calls.push_back(call);
        return call.starts_with(failing) && !failing.empty() ? Status::io_error() : Status::Ok();
    }

    void submit_reclaim_before(uint64_t tree, uint64_t generation, uint64_t *retired,
                               AsyncCompletion completion) override
    {
        auto status = answer("retire " + std::to_string(tree) + " below " + std::to_string(generation));
        if (status.ok()) {
            *retired = retire_count;
        }
        completion.complete(std::move(status));
    }

    void submit_list_generations(uint64_t /*tree*/, uint64_t after, uint32_t limit, std::vector<uint64_t> *out,
                                 AsyncCompletion completion) const override
    {
        auto &self   = const_cast<ScriptedCatalog &>(*this);
        auto  status = self.answer("list after " + std::to_string(after));
        if (status.ok()) {
            out->clear();
            for (auto generation : kept) {
                if (generation > after && out->size() < limit) {
                    out->push_back(generation);
                }
            }
        }
        completion.complete(std::move(status));
    }

    void submit_pin_generation(uint64_t /*tree*/, uint64_t high, uint64_t low, uint64_t generation,
                               AsyncCompletion completion) override
    {
        completion.complete(
            answer("pin " + std::to_string(generation) + " as " + std::to_string(high) + "/" + std::to_string(low)));
    }

    void submit_unpin_generation(uint64_t /*tree*/, uint64_t high, uint64_t low, AsyncCompletion completion) override
    {
        completion.complete(answer("unpin " + std::to_string(high) + "/" + std::to_string(low)));
    }
};

struct TestReply
{
    size_t calls = 0;
    Status status;

    AsyncCompletion callback()
    {
        return {.context = this, .complete_fn = +[](void *raw, Status status) {
                    auto &self = *static_cast<TestReply *>(raw);
                    ++self.calls;
                    self.status = std::move(status);
                }};
    }
};

constexpr ChunkRoundPin round_pin{.high = 70, .low = 80};
using Calls = std::vector<std::string>;
} // namespace

TEST(ChunkRootRetention, ARoundReleasesItsOldPinRetiresListsInPagesAndPinsTheOldestItListed)
{
    auto catalog          = std::make_shared<ScriptedCatalog>();
    catalog->kept         = {3, 4, 9};
    catalog->retire_count = 2;
    ChunkRetainedRoots roots;
    TestReply          reply;
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback(), 2);
    EXPECT_EQ(reply.calls, 1U);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(roots.retired, 2U);
    EXPECT_EQ(roots.generations, (std::vector<uint64_t>{3, 4, 9}));
    EXPECT_TRUE(roots.pinned);
    // A full page asks again; the short one ends the list.
    EXPECT_EQ(catalog->calls,
              (Calls{"unpin 70/80", "retire 42 below 9", "list after 0", "list after 4", "pin 3 as 70/80"}));

    submit_release_chunk_roots(catalog, 42, round_pin, reply.callback());
    EXPECT_EQ(reply.calls, 2U);
    EXPECT_TRUE(reply.status.ok());
    EXPECT_EQ(catalog->calls.back(), "unpin 70/80");
}

TEST(ChunkRootRetention, AListThatEndsOnAFullPageAsksOnceMore)
{
    auto catalog  = std::make_shared<ScriptedCatalog>();
    catalog->kept = {3, 4};
    ChunkRetainedRoots roots;
    TestReply          reply;
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback(), 2);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(roots.generations, (std::vector<uint64_t>{3, 4}));
    EXPECT_EQ(catalog->calls,
              (Calls{"unpin 70/80", "retire 42 below 9", "list after 0", "list after 4", "pin 3 as 70/80"}));
}

TEST(ChunkRootRetention, AHostThatKeepsNothingIsNotPinned)
{
    auto               catalog = std::make_shared<ScriptedCatalog>();
    ChunkRetainedRoots roots{.retired = 5, .generations = {1}, .pinned = true};
    TestReply          reply;
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback());
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(roots.retired, 0U);
    EXPECT_TRUE(roots.generations.empty());
    EXPECT_FALSE(roots.pinned);
    EXPECT_EQ(catalog->calls, (Calls{"unpin 70/80", "retire 42 below 9", "list after 0"}));
}

TEST(ChunkRootRetention, AFailedStepEndsTheRoundWithoutTheStepsAfterIt)
{
    for (const auto &[failing, expected] : std::vector<std::pair<std::string, Calls>>{
             {"unpin",        {"unpin 70/80"}                                                                       },
             {"retire",       {"unpin 70/80", "retire 42 below 9"}                                                  },
             {"list after 4", {"unpin 70/80", "retire 42 below 9", "list after 0", "list after 4"}                  },
             {"pin",          {"unpin 70/80", "retire 42 below 9", "list after 0", "list after 4", "pin 3 as 70/80"}}
    }) {
        auto catalog     = std::make_shared<ScriptedCatalog>();
        catalog->kept    = {3, 4, 9};
        catalog->failing = failing;
        ChunkRetainedRoots roots;
        TestReply          reply;
        submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback(), 2);
        EXPECT_EQ(reply.calls, 1U) << failing;
        EXPECT_EQ(reply.status.code(), Code::kIoError) << failing;
        EXPECT_FALSE(roots.pinned) << failing;
        EXPECT_EQ(catalog->calls, expected) << failing;
    }
}

TEST(ChunkRootRetention, AHostThatCannotListCannotStartARound)
{
    // The base catalog retires through its synchronous entry and has no list.
    auto               catalog = std::make_shared<RootCatalog>();
    ChunkRetainedRoots roots;
    TestReply          reply;
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback());
    EXPECT_EQ(reply.calls, 1U);
    EXPECT_EQ(reply.status.code(), Code::kNotSupported);
    EXPECT_FALSE(roots.pinned);
}

TEST(ChunkRootRetention, ARequestOutsideItsBoundsIsRejected)
{
    auto               catalog = std::make_shared<ScriptedCatalog>();
    ChunkRetainedRoots roots;
    TestReply          reply;
    submit_retain_chunk_roots(catalog, 0, 9, round_pin, &roots, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, nullptr, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback(), 0);
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    submit_retain_chunk_roots(catalog, 42, 9, round_pin, &roots, reply.callback(), CT_ROOT_GENERATION_LIST_MAX + 1);
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    submit_retain_chunk_roots(nullptr, 42, 9, round_pin, &roots, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    EXPECT_EQ(reply.calls, 5U);
    EXPECT_TRUE(catalog->calls.empty());
}
} // namespace crowdb::tree::detail
