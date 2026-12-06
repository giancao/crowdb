// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_protection_callbacks.h"
#include "page_store/chunk/chunk_c_api_internal.h"

#include <gtest/gtest.h>

namespace crowdb::tree::detail
{
namespace
{
// A host whose retention entries record what they were asked and complete
// when the test says so.
struct TestRetention : test_protection::TestProtection
{
    ct_catalog_count_complete     count_complete  = nullptr;
    ct_catalog_blob_complete      list_complete   = nullptr;
    ct_catalog_status_complete    status_complete = nullptr;
    std::pair<uint64_t, uint64_t> pin{0, 0};
    std::pair<uint64_t, uint64_t> unpin{0, 0};
    void                         *completion_context = nullptr;
    uint64_t                      tree               = 0;
    uint64_t                      generation         = 0;
    uint64_t                      after              = 0;
    uint32_t                      limit              = 0;
    uint64_t                      synchronous        = 0;
    ct_status                     rejection          = 0;
    bool                          inline_count       = false;
    std::vector<uint8_t>          blob;

    static ct_root_catalog_retention_async_callbacks retention()
    {
        return {.version        = 1,
                .struct_bytes   = sizeof(ct_root_catalog_retention_async_callbacks),
                .reclaim_before = +[](void *raw, uint64_t tree, uint64_t generation, ct_catalog_count_complete done,
                                      void *context) -> ct_status {
                    auto &self = *static_cast<TestRetention *>(raw);
                    if (self.rejection != 0) {
                        return self.rejection;
                    }
                    self.tree       = tree;
                    self.generation = generation;
                    if (self.inline_count) {
                        done(context, 0, 3);
                        return 0;
                    }
                    self.count_complete     = done;
                    self.completion_context = context;
                    return 0;
                },
                .list_generations = +[](void *raw, uint64_t tree, uint64_t after, uint32_t limit,
                                        ct_catalog_blob_complete done, void *context) -> ct_status {
                    auto &self = *static_cast<TestRetention *>(raw);
                    if (self.rejection != 0) {
                        return self.rejection;
                    }
                    self.tree               = tree;
                    self.after              = after;
                    self.limit              = limit;
                    self.list_complete      = done;
                    self.completion_context = context;
                    return 0;
                },
                .pin_generation = +[](void *raw, uint64_t tree, uint64_t high, uint64_t low, uint64_t generation,
                                      ct_catalog_status_complete done, void *context) -> ct_status {
                    auto &self = *static_cast<TestRetention *>(raw);
                    if (self.rejection != 0) {
                        return self.rejection;
                    }
                    self.tree               = tree;
                    self.pin                = {high, low};
                    self.generation         = generation;
                    self.status_complete    = done;
                    self.completion_context = context;
                    return 0;
                },
                .unpin_generation = +[](void *raw, uint64_t tree, uint64_t high, uint64_t low,
                                        ct_catalog_status_complete done, void *context) -> ct_status {
                    auto &self              = *static_cast<TestRetention *>(raw);
                    self.tree               = tree;
                    self.unpin              = {high, low};
                    self.status_complete    = done;
                    self.completion_context = context;
                    return 0;
                },
                .retired_roots =
                    +[](void *raw, uint64_t tree, ct_catalog_blob_complete done, void *context) -> ct_status {
                    auto &self = *static_cast<TestRetention *>(raw);
                    if (self.rejection != 0) {
                        return self.rejection;
                    }
                    self.tree               = tree;
                    self.list_complete      = done;
                    self.completion_context = context;
                    return 0;
                },
                .load_retiring_root = +[](void *raw, uint64_t tree, uint64_t generation, ct_catalog_blob_complete done,
                                          void *context) -> ct_status {
                    auto &self = *static_cast<TestRetention *>(raw);
                    if (self.rejection != 0) {
                        return self.rejection;
                    }
                    self.tree               = tree;
                    self.generation         = generation;
                    self.list_complete      = done;
                    self.completion_context = context;
                    return 0;
                },
                .forget_roots = +[](void *raw, uint64_t tree, uint64_t before, ct_catalog_count_complete done,
                                    void *context) -> ct_status {
                    auto &self = *static_cast<TestRetention *>(raw);
                    if (self.rejection != 0) {
                        return self.rejection;
                    }
                    self.tree               = tree;
                    self.generation         = before;
                    self.count_complete     = done;
                    self.completion_context = context;
                    return 0;
                }};
    }

    ct_root_catalog_callbacks synchronous_base()
    {
        auto callbacks           = base();
        callbacks.reclaim_before = +[](void *raw, uint64_t, uint64_t generation) -> uint64_t {
            auto &self      = *static_cast<TestRetention *>(raw);
            self.generation = generation;
            return self.synchronous;
        };
        return callbacks;
    }

    std::shared_ptr<CallbackRootCatalog> open(bool bind = true)
    {
        auto catalog = std::make_shared<CallbackRootCatalog>(synchronous_base(), stages(), protection(), this);
        if (bind) {
            ct_root_catalog handle{.catalog = catalog, .transport = {}};
            const auto      callbacks = retention();
            EXPECT_EQ(ct_callback_root_catalog_set_retention_async_v1(&handle, &callbacks), 0);
        }
        return catalog;
    }

    // Completes the pending list with these generations in the wire form.
    void reply(const std::vector<uint64_t> &generations, size_t trim = 0)
    {
        blob.clear();
        for (auto generation : generations) {
            for (size_t byte = 0; byte < sizeof(generation); ++byte) {
                blob.push_back(static_cast<uint8_t>(generation >> (8 * byte)));
            }
        }
        blob.resize(blob.size() - trim);
        list_complete(completion_context, 0, blob.empty() ? nullptr : blob.data(), blob.size());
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
} // namespace

TEST(ChunkRetentionAsyncCallback, ListPassesTheCursorAndKeepsTheCatalogUntilTheDelayedReply)
{
    TestRetention                      context;
    auto                               catalog  = context.open();
    std::weak_ptr<CallbackRootCatalog> retained = catalog;
    std::vector<uint64_t>              result;
    TestReply                          reply;
    catalog->submit_list_generations(42, 3, 4, &result, reply.callback());
    EXPECT_EQ(reply.calls, 0U);
    EXPECT_EQ(context.tree, 42U);
    EXPECT_EQ(context.after, 3U);
    EXPECT_EQ(context.limit, 4U);
    catalog.reset();
    EXPECT_FALSE(retained.expired());
    context.reply({4, 5, 9});
    EXPECT_EQ(reply.calls, 1U);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(result, (std::vector<uint64_t>{4, 5, 9}));
    EXPECT_EQ(context.free_blobs, 1);
    EXPECT_TRUE(retained.expired());
    EXPECT_EQ(context.drops, 1);
}

TEST(ChunkRetentionAsyncCallback, AnEmptyListIsAnAnswerWithoutABlob)
{
    TestRetention         context;
    auto                  catalog = context.open();
    std::vector<uint64_t> result{7};
    TestReply             reply;
    catalog->submit_list_generations(42, 0, 8, &result, reply.callback());
    context.reply({});
    EXPECT_EQ(reply.calls, 1U);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_TRUE(result.empty());
    EXPECT_EQ(context.free_blobs, 0);
}

TEST(ChunkRetentionAsyncCallback, AListThatBreaksTheOrderTheCursorOrTheLimitIsCorruption)
{
    struct Case
    {
        std::vector<uint64_t> generations;
        size_t                trim;
    };

    // Above the limit of two, not ascending, repeated, at the cursor, below
    // the cursor, and a blob that is not whole values.
    const std::vector<Case> cases{
        {.generations = {4, 5, 6}, .trim = 0},
        {.generations = {5, 4},    .trim = 0},
        {.generations = {4, 4},    .trim = 0},
        {.generations = {3},       .trim = 0},
        {.generations = {2},       .trim = 0},
        {.generations = {4, 5},    .trim = 1}
    };
    for (const auto &item : cases) {
        TestRetention         context;
        auto                  catalog = context.open();
        std::vector<uint64_t> result{7};
        TestReply             reply;
        catalog->submit_list_generations(42, 3, 2, &result, reply.callback());
        context.reply(item.generations, item.trim);
        EXPECT_EQ(reply.calls, 1U);
        EXPECT_EQ(reply.status.code(), Code::kCorruption);
        EXPECT_EQ(result, (std::vector<uint64_t>{7}));
        EXPECT_EQ(context.free_blobs, 1);
    }
}

TEST(ChunkRetentionAsyncCallback, ListRejectsARequestOutsideItsBoundsWithoutCallingTheHost)
{
    TestRetention         context;
    auto                  catalog = context.open();
    std::vector<uint64_t> result;
    TestReply             reply;
    catalog->submit_list_generations(42, 0, 0, &result, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    catalog->submit_list_generations(42, 0, CT_ROOT_GENERATION_LIST_MAX + 1, &result, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    catalog->submit_list_generations(42, 0, 1, nullptr, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    EXPECT_EQ(reply.calls, 3U);
    EXPECT_EQ(context.list_complete, nullptr);
}

TEST(ChunkRetentionAsyncCallback, ReclaimReportsTheCountOfTheDelayedOrInlineReplyAndARejectionOnce)
{
    TestRetention context;
    auto          catalog = context.open();
    TestReply     reply;
    uint64_t      retired = 99;
    catalog->submit_reclaim_before(42, 9, &retired, reply.callback());
    EXPECT_EQ(reply.calls, 0U);
    EXPECT_EQ(context.tree, 42U);
    EXPECT_EQ(context.generation, 9U);
    context.count_complete(context.completion_context, 0, 7);
    EXPECT_EQ(reply.calls, 1U);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(retired, 7U);

    context.inline_count = true;
    catalog->submit_reclaim_before(42, 9, &retired, reply.callback());
    EXPECT_EQ(reply.calls, 2U);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(retired, 3U);

    context.inline_count = false;
    context.rejection    = -8;
    catalog->submit_reclaim_before(42, 9, &retired, reply.callback());
    EXPECT_EQ(reply.calls, 3U);
    EXPECT_EQ(reply.status.code(), Code::kUnavailable);
    EXPECT_EQ(retired, 3U);
}

TEST(ChunkRetentionAsyncCallback, AFailedReplyLeavesTheOutputsAlone)
{
    TestRetention         context;
    auto                  catalog = context.open();
    TestReply             reply;
    uint64_t              retired = 99;
    std::vector<uint64_t> result{7};
    catalog->submit_reclaim_before(42, 9, &retired, reply.callback());
    context.count_complete(context.completion_context, -4, 5);
    EXPECT_EQ(reply.status.code(), Code::kIoError);
    EXPECT_EQ(retired, 99U);
    catalog->submit_list_generations(42, 0, 4, &result, reply.callback());
    context.list_complete(context.completion_context, -4, nullptr, 0);
    EXPECT_EQ(reply.status.code(), Code::kIoError);
    EXPECT_EQ(result, (std::vector<uint64_t>{7}));
    EXPECT_EQ(reply.calls, 2U);
}

TEST(ChunkRetentionAsyncCallback, PinAndUnpinCarryTheIdentityAndTheHostsAnswer)
{
    TestRetention context;
    auto          catalog = context.open();
    TestReply     reply;
    catalog->submit_pin_generation(42, 7, 8, 9, reply.callback());
    EXPECT_EQ(reply.calls, 0U);
    EXPECT_EQ(context.tree, 42U);
    EXPECT_EQ(context.pin, (std::pair<uint64_t, uint64_t>{7, 8}));
    EXPECT_EQ(context.generation, 9U);
    context.status_complete(context.completion_context, 0);
    EXPECT_EQ(reply.calls, 1U);
    EXPECT_TRUE(reply.status.ok());

    catalog->submit_unpin_generation(42, 7, 8, reply.callback());
    EXPECT_EQ(context.unpin, (std::pair<uint64_t, uint64_t>{7, 8}));
    context.status_complete(context.completion_context, -1);
    EXPECT_EQ(reply.calls, 2U);
    EXPECT_EQ(reply.status.code(), Code::kNotFound);

    // A generation of zero names no root.
    catalog->submit_pin_generation(42, 7, 8, 0, reply.callback());
    EXPECT_EQ(reply.calls, 3U);
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
}

TEST(ChunkRetentionAsyncCallback, ACatalogWithoutTheTableUsesTheSynchronousReclaimAndCannotList)
{
    TestRetention context;
    context.synchronous           = 5;
    auto                  catalog = context.open(false);
    TestReply             reply;
    uint64_t              retired = 0;
    std::vector<uint64_t> result;
    catalog->submit_reclaim_before(42, 9, &retired, reply.callback());
    EXPECT_EQ(reply.calls, 1U);
    ASSERT_TRUE(reply.status.ok());
    EXPECT_EQ(retired, 5U);
    EXPECT_EQ(context.generation, 9U);
    catalog->submit_list_generations(42, 0, 4, &result, reply.callback());
    EXPECT_EQ(reply.calls, 2U);
    EXPECT_EQ(reply.status.code(), Code::kNotSupported);
    // Such a host forgets a root as it retires it and has nothing to report.
    uint64_t       first = 0;
    uint64_t       end   = 0;
    ChunkRootBytes root;
    catalog->submit_retired_roots(42, &first, &end, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kNotSupported);
    catalog->submit_load_retiring_root(42, 3, &root, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kNotSupported);
    catalog->submit_forget_roots(42, 3, &first, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kNotSupported);
    EXPECT_EQ(reply.calls, 5U);
}

TEST(ChunkRetentionAsyncCallback, RetiredRootsAreReportedLoadedAndForgotten)
{
    TestRetention context;
    auto          catalog = context.open();
    TestReply     reply;
    uint64_t      first = 0;
    uint64_t      end   = 0;
    // The range arrives as two values.
    catalog->submit_retired_roots(42, &first, &end, reply.callback());
    EXPECT_EQ(context.tree, 42U);
    EXPECT_EQ(reply.calls, 0U);
    context.reply({3, 7});
    ASSERT_EQ(reply.calls, 1U);
    ASSERT_TRUE(reply.status.ok()) << reply.status.to_string();
    EXPECT_EQ(first, 3U);
    EXPECT_EQ(end, 7U);
    // One value, three values, or an end before the start is not a range.
    for (const auto &bad : {
             std::vector<uint64_t>{3},
             std::vector<uint64_t>{3, 7, 9},
             std::vector<uint64_t>{7, 3}
    }) {
        catalog->submit_retired_roots(42, &first, &end, reply.callback());
        context.reply(bad);
        EXPECT_EQ(reply.status.code(), Code::kCorruption);
    }
    catalog->submit_retired_roots(42, &first, &end, reply.callback());
    context.list_complete(context.completion_context, 0, nullptr, 0);
    EXPECT_EQ(reply.status.code(), Code::kCorruption);
    EXPECT_EQ(first, 3U);
    EXPECT_EQ(end, 7U);
    EXPECT_EQ(reply.calls, 5U);

    // A manifest arrives as the host stored it; no blob means no such root.
    ChunkRootBytes root;
    catalog->submit_load_retiring_root(42, 5, &root, reply.callback());
    EXPECT_EQ(context.generation, 5U);
    context.blob = {1, 2, 3, 4, 5};
    context.list_complete(context.completion_context, 0, context.blob.data(), context.blob.size());
    ASSERT_TRUE(reply.status.ok()) << reply.status.to_string();
    EXPECT_EQ(root, (ChunkRootBytes{1, 2, 3, 4, 5}));
    catalog->submit_load_retiring_root(42, 6, &root, reply.callback());
    context.list_complete(context.completion_context, 0, nullptr, 0);
    EXPECT_EQ(reply.status.code(), Code::kNotFound);
    catalog->submit_load_retiring_root(42, 0, &root, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kInvalidArgument);
    EXPECT_EQ(context.generation, 6U);

    // Forgetting reports where the host got to, which may be short of the ask.
    uint64_t floor = 0;
    catalog->submit_forget_roots(42, 7, &floor, reply.callback());
    EXPECT_EQ(context.generation, 7U);
    context.count_complete(context.completion_context, 0, 5);
    ASSERT_TRUE(reply.status.ok()) << reply.status.to_string();
    EXPECT_EQ(floor, 5U);
    context.rejection = static_cast<ct_status>(Code::kUnavailable);
    catalog->submit_forget_roots(42, 7, &floor, reply.callback());
    EXPECT_EQ(reply.status.code(), Code::kUnavailable);
    EXPECT_EQ(floor, 5U);
}

TEST(ChunkRetentionAsyncCallback, TheTableBindsOnceAndOnlyWhenItIsComplete)
{
    TestRetention   context;
    auto            catalog = context.open(false);
    ct_root_catalog handle{.catalog = catalog, .transport = {}};
    auto            callbacks = TestRetention::retention();
    auto            partial   = callbacks;
    partial.list_generations  = nullptr;
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(&handle, &partial), 0);
    partial                  = callbacks;
    partial.unpin_generation = nullptr;
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(&handle, &partial), 0);
    partial              = callbacks;
    partial.forget_roots = nullptr;
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(&handle, &partial), 0);
    partial         = callbacks;
    partial.version = 2;
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(&handle, &partial), 0);
    EXPECT_EQ(ct_callback_root_catalog_set_retention_async_v1(&handle, &callbacks), 0);
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(&handle, &callbacks), 0);
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(nullptr, &callbacks), 0);
    EXPECT_NE(ct_callback_root_catalog_set_retention_async_v1(&handle, nullptr), 0);
}
} // namespace crowdb::tree::detail
