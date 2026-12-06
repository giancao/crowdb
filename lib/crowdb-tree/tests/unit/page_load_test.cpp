// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "crowdb-tree/maptable/compressor.h"
#include "load_budget_test_support.h"
#include "page_store/local/scheduled_page_store.h"
#include "published_read_test_support.h"

#include <cstring>
#include <thread>

namespace crowdb::tree
{
using namespace test_read;

namespace
{
class TestAsyncStore final : public AsyncPageStore
{
  public:
    bool                        deferred         = false;
    size_t                      reads            = 0;
    const uint8_t              *read_destination = nullptr;
    std::vector<uint8_t>        blob;
    std::deque<AsyncCompletion> pending;

    uint64_t submit_read(PageAddr /*addr*/, void *destination, size_t size, AsyncCompletion complete) override
    {
        ++reads;
        read_destination = static_cast<const uint8_t *>(destination);
        EXPECT_EQ(size, blob.size());
        EXPECT_EQ(reinterpret_cast<uintptr_t>(destination) % 4096, 0U);
        std::memcpy(destination, blob.data(), std::min(size, blob.size()));
        if (deferred) {
            pending.push_back(complete);
        }
        else {
            complete.complete(Status::Ok());
        }
        return reads;
    }

    uint64_t submit_write(PageAddr /*addr*/, const void * /*buf*/, size_t /*len*/, AsyncCompletion complete) override
    {
        complete.complete(Status::not_supported());
        return 0;
    }

    Status submit_fsync(AsyncCompletion complete) override
    {
        complete.complete(Status::not_supported());
        return Status::not_supported();
    }

    void cancel(uint64_t /*op_id*/) override
    {
    }

    void finish(Status status = Status::Ok())
    {
        ASSERT_FALSE(pending.empty());
        auto callback = pending.front();
        pending.pop_front();
        callback.complete(std::move(status));
    }
};

BaseRef test_page_block(const std::shared_ptr<TestAsyncStore> &store)
{
    const auto frame = base({
        {.key = "key", .slot = 5, .value = "disk"}
    });
    encode_durable_page(frame->frame(), frame->page_bytes(), compress_algo::kNone, &store->blob);
    auto page_block    = std::make_shared<PageBlockRef>();
    page_block->length = store->blob.size();
    page_block->owner  = store;
    return {.identity = 1, .max_slot = 5, .page_block = std::move(page_block)};
}
} // namespace

TEST(PageLoad, InlineTransportDecodesAndCompletesOnCpuPool)
{
    auto                 runtime    = std::make_shared<detail::FlushRuntime>(1, 8);
    auto                 lane       = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto                 store      = std::make_shared<TestAsyncStore>();
    auto                 page_block = test_page_block(store);
    AsyncStorePageLoader loader(store, runtime, lane);
    std::atomic<size_t>  calls{0};
    const auto           caller = std::this_thread::get_id();
    loader.load_leaf(page_block, [&](Status status, std::shared_ptr<const LeafBase> leaf) {
        EXPECT_TRUE(status.ok()) << status.to_string();
        EXPECT_NE(std::this_thread::get_id(), caller);
        ASSERT_NE(leaf, nullptr);
        EXPECT_EQ(leaf->frame(), store->read_destination + kDurablePageHeader);
        EXPECT_EQ(CellView(leaf->cell(0)).value().to_string(), "disk");
        ++calls;
    });
    runtime->drain();
    EXPECT_EQ(calls.load(), 1U);
    EXPECT_EQ(store->reads, 1U);
}

TEST(PageLoad, ColdLeafBasesJoinReverseCompletions)
{
    LoadCredits credits;
    auto        runtime  = std::make_shared<detail::FlushRuntime>(1, 8);
    auto        lane     = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto        store    = std::make_shared<TestAsyncStore>();
    store->deferred      = true;
    auto      page_block = test_page_block(store);
    PageState leaf;
    leaf.bases.push_back(page_block);
    page_block.identity = 2;
    leaf.bases.push_back(page_block);
    AsyncStorePageLoader loader(store, runtime, lane);
    size_t               calls = 0;
    LeafDecode           decode;
    read_leaf_bases(loader, leaf, credits.credits.bytes, [&](Status status, LeafDecode ready) noexcept {
        EXPECT_TRUE(status.ok()) << status.to_string();
        decode = std::move(ready);
        ++calls;
    });
    ASSERT_EQ(store->pending.size(), 2U);
    auto second = std::move(store->pending.back());
    store->pending.pop_back();
    second.complete(Status::Ok());
    runtime->drain();
    EXPECT_EQ(calls, 0U);
    EXPECT_EQ(runtime->snapshot().submitted, 0U);
    EXPECT_FALSE(leaf.bases[1].resident);
    EXPECT_FALSE(leaf.bases[0].resident);
    store->finish();
    EXPECT_EQ(calls, 1U);
    EXPECT_EQ(runtime->snapshot().submitted, 0U);
    EXPECT_FALSE(leaf.bases[0].resident);
    EXPECT_FALSE(leaf.bases[1].resident);
    ASSERT_TRUE(decode);
    ASSERT_TRUE(runtime
                    ->try_submit(
                        lane,
                        +[](void *context) noexcept {
                            try {
                                auto ready  = std::move(*static_cast<LeafDecode *>(context));
                                auto result = ready();
                                EXPECT_TRUE(result.ok()) << result.to_string();
                            }
                            catch (...) {
                                ADD_FAILURE() << "deferred leaf decode threw";
                            }
                        },
                        &decode)
                    .ok());
    runtime->drain();
    EXPECT_EQ(runtime->snapshot().submitted, 1U);
    EXPECT_TRUE(leaf.bases[0].resident);
    EXPECT_TRUE(leaf.bases[1].resident);
}

TEST(PageLoad, MemBlockLeafReadCompletesWithoutAnotherWorkerJob)
{
    auto encoded    = std::make_shared<TestAsyncStore>();
    auto page_block = test_page_block(encoded);
    auto memory     = std::make_shared<PageMemStore>();
    ASSERT_TRUE(memory->write_at(0, encoded->blob.data(), encoded->blob.size()).ok());
    auto ref              = std::make_shared<PageBlockRef>(*page_block.page_block);
    ref->owner            = memory;
    page_block.page_block = std::move(ref);

    std::shared_ptr<TreeRuntime>        runtime;
    std::shared_ptr<TreeRuntimeBinding> binding;
    std::shared_ptr<AsyncPageStore>     store;
    ASSERT_TRUE(TreeRuntime::create({.workers = 1, .backend_workers = 1}, &runtime).ok());
    ASSERT_TRUE(TreeRuntimeBinding::create(runtime, {}, &binding).ok());
    ASSERT_TRUE(ScheduledPageStore::create(memory.get(), nullptr, memory, binding, binding->lifecycle_budget(),
                                           binding->backend_lane(), &store)
                    .ok());
    LoadCredits          credits;
    AsyncStorePageLoader loader(store, binding->cpu(), binding->lane(), {}, {}, credits.credits);
    PageState            leaf;
    leaf.bases.push_back(std::move(page_block));
    auto result = read_leaf_bases(loader, leaf, credits.credits.bytes, [](Status, LeafDecode) noexcept {
        ADD_FAILURE() << "memory read unexpectedly scheduled a continuation";
    });
    if (!result) {
        FAIL() << "memory read must complete inline";
    }
    ASSERT_TRUE(result->ok()) << result->to_string();
    ASSERT_TRUE(leaf.bases.front().resident);
    EXPECT_EQ(CellView(leaf.bases.front().resident->cell(0)).value().to_string(), "disk");
    auto invalid = leaf.bases.front();
    invalid.resident.reset();
    auto missing       = std::make_shared<PageBlockRef>(*invalid.page_block);
    missing->address   = memory->size();
    invalid.page_block = std::move(missing);
    leaf.bases.front() = std::move(invalid);
    result             = read_leaf_bases(loader, leaf, credits.credits.bytes, [](Status, LeafDecode) noexcept {
        ADD_FAILURE() << "memory read failure unexpectedly scheduled a continuation";
    });
    if (!result) {
        FAIL() << "memory read failure must complete inline";
    }
    EXPECT_EQ(result->code(), Code::kIoError);
    EXPECT_FALSE(leaf.bases.front().resident);
    EXPECT_EQ(runtime->snapshot().cpu.submitted, 0U);
    EXPECT_EQ(runtime->snapshot().backend.submitted, 0U);
}

TEST(PageLoad, ColdLeafReadFailureDrainsBeforeReturning)
{
    LoadCredits credits;
    auto        runtime  = std::make_shared<detail::FlushRuntime>(1, 8);
    auto        lane     = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto        store    = std::make_shared<TestAsyncStore>();
    store->deferred      = true;
    auto      page_block = test_page_block(store);
    PageState leaf;
    leaf.bases.push_back(page_block);
    page_block.identity = 2;
    leaf.bases.push_back(page_block);
    AsyncStorePageLoader loader(store, runtime, lane);
    size_t               calls = 0;
    read_leaf_bases(loader, leaf, credits.credits.bytes, [&](Status status, LeafDecode decode) noexcept {
        EXPECT_EQ(status.code(), Code::kIoError);
        EXPECT_FALSE(decode);
        ++calls;
    });
    ASSERT_EQ(store->pending.size(), 2U);
    store->finish(Status::io_error());
    EXPECT_EQ(calls, 0U);
    store->finish();
    EXPECT_EQ(calls, 1U);
    EXPECT_EQ(runtime->snapshot().submitted, 0U);
    EXPECT_FALSE(leaf.bases[0].resident);
    EXPECT_FALSE(leaf.bases[1].resident);
}

TEST(PageLoad, DecodedLeafRetainsItsActualFrameChargeAfterLoaderAndReserveAreReleased)
{
    LoadCredits credits;
    auto        runtime    = std::make_shared<detail::FlushRuntime>(1, 8);
    auto        lane       = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto        store      = std::make_shared<TestAsyncStore>();
    auto        page_block = test_page_block(store);
    auto        loader     = std::make_shared<AsyncStorePageLoader>(store, runtime, lane, PageLoadLimits{},
                                                                    OverflowPageBlockResolver{}, credits.credits);
    std::shared_ptr<const LeafBase> result;
    loader->load_leaf(page_block, [&](Status status, auto leaf) {
        EXPECT_TRUE(status.ok()) << status.to_string();
        result = std::move(leaf);
    });
    runtime->drain();
    ASSERT_NE(result, nullptr);
    loader.reset();
    credits.seal();
    EXPECT_EQ(credits.budget.snapshot().reserved[LoadCredits::kBytes], 0U);
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    EXPECT_GE(credits.budget.snapshot().allocated[LoadCredits::kBytes], result->page_bytes() + sizeof(LeafBase));
    EXPECT_EQ(CellView(result->cell(0)).value().to_string(), "disk");
    result.reset();
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kBytes], 0U);
}

TEST(PageLoad, IndependentReadsIgnoreLegacyIoCreditsAndRetainBuffersUntilCompletion)
{
    LoadCredits credits;
    auto        runtime = std::make_shared<detail::FlushRuntime>(1, 8);
    auto        lane    = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto        store   = std::make_shared<TestAsyncStore>();
    store->deferred     = true;
    auto   page_block   = test_page_block(store);
    auto   loader       = std::make_shared<AsyncStorePageLoader>(store, runtime, lane, PageLoadLimits{},
                                                                 OverflowPageBlockResolver{}, credits.credits);
    size_t failures     = 0;
    loader->load_leaf(page_block, [&](Status status, auto leaf) {
        EXPECT_EQ(status.code(), Code::kIoError);
        EXPECT_FALSE(leaf);
        ++failures;
    });
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    auto second            = page_block;
    auto second_page_block = std::make_shared<PageBlockRef>(*page_block.page_block);
    ++second_page_block->address;
    second.page_block = std::move(second_page_block);
    loader->load_leaf(second, [&](Status status, auto leaf) {
        EXPECT_EQ(status.code(), Code::kIoError);
        EXPECT_FALSE(leaf);
        ++failures;
    });
    EXPECT_EQ(store->reads, 2U);
    EXPECT_EQ(failures, 0U);
    store->finish(Status::io_error("controlled transport failure"));
    store->finish(Status::io_error("second transport failure"));
    EXPECT_EQ(failures, 2U);
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    size_t successes = 0;
    loader->load_leaf(page_block, [&](Status status, auto leaf) {
        EXPECT_TRUE(status.ok());
        EXPECT_NE(leaf, nullptr);
        ++successes;
    });
    store->finish();
    runtime->drain();
    EXPECT_EQ(successes, 1U);
    EXPECT_EQ(store->reads, 3U);
    loader.reset();
    credits.seal();
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kBytes], 0U);
}

TEST(PageLoad, SealedDecodeCreditRetainsInflightBlobUntilTransportTerminal)
{
    LoadCredits credits;
    auto        runtime = std::make_shared<detail::FlushRuntime>(1, 8);
    auto        lane    = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto        store   = std::make_shared<TestAsyncStore>();
    store->deferred     = true;
    auto   page_block   = test_page_block(store);
    auto   loader       = std::make_shared<AsyncStorePageLoader>(store, runtime, lane, PageLoadLimits{},
                                                                 OverflowPageBlockResolver{}, credits.credits);
    size_t calls        = 0;
    loader->load_leaf(page_block, [&](Status status, auto leaf) {
        EXPECT_EQ(status.code(), Code::kResourceExhausted);
        EXPECT_FALSE(leaf);
        ++calls;
    });
    loader.reset();
    credits.seal();
    EXPECT_GT(credits.budget.snapshot().allocated[LoadCredits::kBytes], page_block.page_block->length + 4095);
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    store->finish();
    runtime->drain();
    EXPECT_EQ(calls, 1U);
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    EXPECT_EQ(credits.budget.snapshot().allocated[LoadCredits::kBytes], 0U);
}

TEST(PageLoad, RejectsMixedAccountsAndByteIoUnitsBeforeAllocatingLoaderState)
{
    LoadCredits first;
    LoadCredits second;
    auto        runtime = std::make_shared<detail::FlushRuntime>(1, 8);
    auto        lane    = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto        store   = std::make_shared<TestAsyncStore>();
    for (const auto &invalid : {
             PageLoadBudget{.bytes = first.credits.reservation(), .io = second.credits.io},
             PageLoadBudget{.bytes = first.credits.io,            .io = first.credits.io }
    }) {
        EXPECT_THROW((void)AsyncStorePageLoader(store, runtime, lane, {}, {}, invalid), std::invalid_argument);
    }
    EXPECT_EQ(first.budget.snapshot().allocated[LoadCredits::kBytes], 0U);
    EXPECT_EQ(first.budget.snapshot().allocated[LoadCredits::kIo], 0U);
    EXPECT_EQ(second.budget.snapshot().allocated[LoadCredits::kIo], 0U);
}

TEST(PageLoad, SlowReadLeavesSingleCpuWorkerAvailable)
{
    auto runtime                   = std::make_shared<detail::FlushRuntime>(1, 8);
    auto lane                      = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto store                     = std::make_shared<TestAsyncStore>();
    store->deferred                = true;
    auto                page_block = test_page_block(store);
    auto                loader     = std::make_shared<AsyncStorePageLoader>(store, runtime, lane);
    std::atomic<size_t> completed{0};
    loader->load_leaf(page_block, [&](Status status, std::shared_ptr<const LeafBase> leaf) {
        EXPECT_TRUE(status.ok());
        EXPECT_NE(leaf, nullptr);
        ++completed;
    });
    std::atomic<bool> unrelated{false};
    ASSERT_TRUE(runtime
                    ->try_submit(
                        lane, [](void *context) noexcept { static_cast<std::atomic<bool> *>(context)->store(true); },
                        &unrelated)
                    .ok());
    runtime->drain();
    EXPECT_TRUE(unrelated.load());
    EXPECT_EQ(completed.load(), 0U);
    loader.reset();
    store->finish();
    runtime->drain();
    EXPECT_EQ(completed.load(), 1U);
}

TEST(PageLoad, IndependentReadsStartBeforeLateIoFailures)
{
    auto runtime                    = std::make_shared<detail::FlushRuntime>(1, 8);
    auto lane                       = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto store                      = std::make_shared<TestAsyncStore>();
    store->deferred                 = true;
    auto                 page_block = test_page_block(store);
    AsyncStorePageLoader loader(store, runtime, lane, {});
    std::vector<Code>    codes;
    auto complete = [&](Status status, std::shared_ptr<const LeafBase>) { codes.push_back(status.code()); };
    loader.load_leaf(page_block, complete);
    loader.load_leaf(page_block, complete);
    EXPECT_TRUE(codes.empty());
    EXPECT_EQ(store->reads, 2U);
    store->finish(Status::io_error("late failure"));
    store->finish(Status::io_error("second failure"));
    loader.load_leaf(page_block, complete);
    store->finish(Status::io_error("third failure"));
    EXPECT_EQ(codes, (std::vector<Code>{Code::kIoError, Code::kIoError, Code::kIoError}));
    EXPECT_EQ(store->reads, 3U);
}

TEST(PageLoad, CorruptionAndProvenSlotBoundsRejectLoadedFrames)
{
    auto runtime = std::make_shared<detail::FlushRuntime>(1, 8);
    auto lane    = std::make_shared<detail::FlushRuntime::Lane>(8);
    for (bool corrupt_bytes : {false, true}) {
        auto store      = std::make_shared<TestAsyncStore>();
        auto page_block = test_page_block(store);
        if (corrupt_bytes) {
            // The last byte of the owner id; the writer's time follows it.
            store->blob[store->blob.size() - 7] ^= 1;
        }
        else {
            page_block.max_slot = 4;
        }
        AsyncStorePageLoader loader(store, runtime, lane);
        std::atomic<size_t>  errors{0};
        loader.load_leaf(page_block, [&](Status status, std::shared_ptr<const LeafBase> leaf) {
            EXPECT_EQ(status.code(), Code::kCorruption);
            EXPECT_EQ(leaf, nullptr);
            ++errors;
        });
        runtime->drain();
        EXPECT_EQ(errors.load(), 1U);
    }
}

TEST(PageLoad, RejectedCpuQueueFailsWithoutDecodingOnIoThread)
{
    auto runtime    = std::make_shared<detail::FlushRuntime>(1, 8);
    auto lane       = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto store      = std::make_shared<TestAsyncStore>();
    auto page_block = test_page_block(store);
    runtime->close();
    AsyncStorePageLoader loader(store, runtime, lane);
    size_t               calls = 0;
    loader.load_leaf(page_block, [&](Status status, std::shared_ptr<const LeafBase> leaf) {
        EXPECT_EQ(status.code(), Code::kUnavailable);
        EXPECT_EQ(leaf, nullptr);
        ++calls;
    });
    EXPECT_EQ(calls, 1U);
}

TEST(PageLoad, BoundsAndMissingRuntimeRejectBeforeIo)
{
    auto                 runtime    = std::make_shared<detail::FlushRuntime>(1, 8);
    auto                 lane       = std::make_shared<detail::FlushRuntime::Lane>(8);
    auto                 store      = std::make_shared<TestAsyncStore>();
    auto                 page_block = test_page_block(store);
    AsyncStorePageLoader bounded(store, runtime, lane, {.max_blob_bytes = 1});
    bounded.load_leaf(page_block, [](Status status, std::shared_ptr<const LeafBase>) {
        EXPECT_EQ(status.code(), Code::kResourceExhausted);
    });
    AsyncStorePageLoader missing(store, {}, lane);
    missing.load_leaf(page_block, [](Status status, std::shared_ptr<const LeafBase>) {
        EXPECT_EQ(status.code(), Code::kInvalidArgument);
    });
    missing.load_overflow(
        1, 4, [](Status status, std::shared_ptr<const buffer>) { EXPECT_EQ(status.code(), Code::kNotSupported); });
    EXPECT_EQ(store->reads, 0U);
}
} // namespace crowdb::tree
