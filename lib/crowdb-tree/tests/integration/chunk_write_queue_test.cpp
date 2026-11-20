// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_chunk_root.h"
#include "common/test_page_member.h"
#include "page_store/chunk/chunk_write_queue.h"
#include "page_store/local/scheduled_page_store.h"
#include "page_store/page_block_io.h"

#include <future>

namespace crowdb::tree
{
namespace
{
struct TestChunkWrites
{
    std::shared_ptr<TreeRuntime>        runtime;
    std::shared_ptr<TreeRuntimeBinding> binding;
    std::shared_ptr<AsyncPageStore>     store;
    PageMemStore                        device{4096};

    explicit TestChunkWrites(size_t workers)
    {
        TreeRuntimeOptions options;
        options.workers         = 1;
        options.backend_workers = workers;
        EXPECT_TRUE(TreeRuntime::create(options, &runtime).ok());
        EXPECT_TRUE(TreeRuntimeBinding::create(runtime, {}, &binding).ok());
        EXPECT_TRUE(ScheduledPageStore::create(&device, nullptr, {}, binding, binding->lifecycle_budget(),
                                               binding->backend_lane(), &store, {}, &ChunkWriteQueue::create)
                        .ok());
    }

    ~TestChunkWrites()
    {
        binding->drain();
    }

    void resume(detail::ChunkTransportCompletion completion)
    {
        auto  held      = std::make_shared<detail::ChunkTransportCompletion>(std::move(completion));
        auto *scheduled = static_cast<ScheduledPageStore *>(store.get());
        ASSERT_TRUE(scheduled
                        ->submit_step(
                            [held] {
                                held->complete(Status::Ok());
                                return Status::Ok();
                            },
                            {.complete_fn = +[](void *, Status status) { EXPECT_TRUE(status.ok()); }})
                        .ok());
    }

    std::future<Status> submit(test_chunk::TestRootPageStore &backend, std::span<const uint8_t> input,
                               std::shared_ptr<ChunkPageBlock> *pack)
    {
        detail::ChunkStageId stage;
        detail::ChunkId      chunk;
        EXPECT_TRUE(backend.ids->next(PagePurpose::kBtreePage, &stage, &chunk).ok());
        EXPECT_TRUE(prepare_chunk_page_block(backend.domain, stage, chunk, static_cast<uint32_t>(input.size()),
                                             PagePurpose::kBtreePage, backend.credits.credits.reservation(), pack)
                        .ok());
        auto promise = std::make_shared<std::promise<Status>>();
        auto result  = promise->get_future();
        submit_chunk_write(*store, *pack, input, backend.credits.credits.reservation(),
                           {.context = promise.get(),
                            .complete_fn =
                                [](void *raw, Status status) {
                                    static_cast<std::promise<Status> *>(raw)->set_value(std::move(status));
                                },
                            .owner = promise});
        return result;
    }
};
} // namespace

TEST(ChunkWriteQueue, SlowPipeDoesNotBlockTheOtherPipe)
{
    test_chunk::TestRootPageStore                  a;
    test_chunk::TestRootPageStore                  b;
    TestChunkWrites                                writes(1);
    std::promise<detail::ChunkTransportCompletion> pending;
    auto                                           receipt = pending.get_future();
    a.transport->after_allocate_async                      = [&](auto completion) {
        pending.set_value(std::move(completion));
        return true;
    };
    const auto                      input = test_page::member<64>();
    std::shared_ptr<ChunkPageBlock> first;
    std::shared_ptr<ChunkPageBlock> second;
    auto                            blocked = writes.submit(a, input, &first);
    const bool                      started = receipt.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    auto                            other   = writes.submit(b, input, &second);
    const bool                      ready   = other.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    const bool                      waiting = blocked.wait_for(std::chrono::seconds(0)) == std::future_status::timeout;
    if (started) {
        writes.resume(receipt.get());
    }
    EXPECT_TRUE(started);
    EXPECT_TRUE(ready);
    EXPECT_TRUE(waiting);
    EXPECT_TRUE(other.get().ok());
    EXPECT_TRUE(blocked.get().ok());
    writes.binding->drain();
    std::array<uint8_t, 64> output{};
    ASSERT_TRUE(read_chunk_page_block(*second, output, b.credits.credits.reservation()).ok());
    EXPECT_EQ(output, test_page::on_chunk(input, second->pack.chunk));
}

TEST(ChunkWriteQueue, QueuedPagesShareOneAllocationAndKeepExactIndependentLocations)
{
    test_chunk::TestRootPageStore                                 backend;
    TestChunkWrites                                               writes(1);
    std::array<std::promise<detail::ChunkTransportCompletion>, 2> pending;
    std::array<std::future<detail::ChunkTransportCompletion>, 2>  receipts{pending[0].get_future(),
                                                                           pending[1].get_future()};
    std::atomic<size_t>                                           accepted{0};
    backend.transport->after_allocate_async = [&](auto completion) {
        const auto index = accepted.fetch_add(1);
        if (index < pending.size()) {
            pending[index].set_value(std::move(completion));
            return true;
        }
        return false;
    };
    std::array<std::array<uint8_t, 128>, 5>        inputs{};
    std::array<std::shared_ptr<ChunkPageBlock>, 5> packs;
    std::array<std::future<Status>, 5>             results;
    for (size_t i = 0; i < inputs.size(); ++i) {
        inputs[i] = test_page::member<128>(static_cast<uint8_t>(i + 1));
    }
    results[0]         = writes.submit(backend, inputs[0], packs.data());
    const bool started = receipts[0].wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    for (size_t i = 1; i < inputs.size(); ++i) {
        results[i] = writes.submit(backend, inputs[i], &packs[i]);
    }
    const bool second_started = receipts[1].wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    EXPECT_TRUE(second_started);
    if (started) {
        writes.resume(receipts[0].get());
    }
    if (second_started) {
        writes.resume(receipts[1].get());
    }
    EXPECT_TRUE(started);
    for (auto &result : results) {
        EXPECT_TRUE(result.get().ok());
    }
    writes.binding->drain();
    EXPECT_EQ(backend.catalog->records.size(), 3U);
    EXPECT_EQ(packs[2]->pack.stage, packs[3]->pack.stage);
    EXPECT_EQ(packs[2]->pack.stage, packs[4]->pack.stage);
    EXPECT_EQ(packs[2]->pin, packs[4]->pin);
    EXPECT_LT(packs[2]->pack.offset, packs[3]->pack.offset);
    EXPECT_LT(packs[3]->pack.offset, packs[4]->pack.offset);
    for (size_t i = 0; i < packs.size(); ++i) {
        std::array<uint8_t, 128> output{};
        ASSERT_TRUE(read_chunk_page_block(*packs[i], output, backend.credits.credits.reservation()).ok());
        EXPECT_EQ(output, test_page::on_chunk(inputs[i], packs[i]->pack.chunk));
    }
    auto kept = packs[4];
    packs     = {};
    (void)backend.catalog->queue->pump(16);
    EXPECT_EQ(backend.catalog->queue->snapshot().registered, 1U);
    std::array<uint8_t, 128> output{};
    ASSERT_TRUE(read_chunk_page_block(*kept, output, backend.credits.credits.reservation()).ok());
    EXPECT_EQ(output, test_page::on_chunk(inputs[4], kept->pack.chunk));
}
} // namespace crowdb::tree
