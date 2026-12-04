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

namespace
{
// Writes one member and waits for it, so that every batch runs on the first
// pipe and holds that member alone.
std::shared_ptr<ChunkPageBlock> write_one(TestChunkWrites &writes, test_chunk::TestRootPageStore &backend,
                                          const std::array<uint8_t, 128> &input)
{
    std::shared_ptr<ChunkPageBlock> pack;
    auto                            result = writes.submit(backend, input, &pack);
    EXPECT_TRUE(result.get().ok());
    return pack;
}

detail::ChunkLayout layout_of(test_chunk::TestRootPageStore &backend, detail::ChunkId chunk)
{
    detail::ChunkLayout layout;
    EXPECT_TRUE(backend.transport->query_chunk(chunk, &layout).ok());
    return layout;
}

Status confirm(test_chunk::TestRootPageStore &backend)
{
    auto promise = std::make_shared<std::promise<Status>>();
    auto result  = promise->get_future();
    submit_confirm_chunk_writes(
        backend.domain, backend.credits.credits.reservation(),
        {.context     = promise.get(),
         .complete_fn = [](void  *raw,
                           Status status) { static_cast<std::promise<Status> *>(raw)->set_value(std::move(status)); },
         .owner       = promise});
    return result.get();
}

void close_writes(test_chunk::TestRootPageStore &backend)
{
    auto promise = std::make_shared<std::promise<Status>>();
    auto result  = promise->get_future();
    submit_close_chunk_writes(
        backend.domain,
        {.context     = promise.get(),
         .complete_fn = [](void  *raw,
                           Status status) { static_cast<std::promise<Status> *>(raw)->set_value(std::move(status)); },
         .owner       = promise});
    EXPECT_TRUE(result.get().ok());
}
} // namespace

// The writer keeps where it wrote in memory. Nothing about a chunk that stays
// open is persisted on ChunkDB when a root is published; the writer seals it
// where it wrote once it gets no more writes.
TEST(ChunkWriteQueue, BatchesAppendToOneOpenChunkAndARootTellsChunkDbNothingAboutIt)
{
    test_chunk::TestRootPageStore                  backend;
    TestChunkWrites                                writes(1);
    std::array<std::array<uint8_t, 128>, 3>        inputs{};
    std::array<std::shared_ptr<ChunkPageBlock>, 3> packs;
    for (size_t i = 0; i < inputs.size(); ++i) {
        inputs[i] = test_page::member<128>(static_cast<uint8_t>(i + 1));
        packs[i]  = write_one(writes, backend, inputs[i]);
    }
    // One chunk for three batches, each a stage of its own with its own range.
    EXPECT_EQ(backend.transport->allocations, 1U);
    EXPECT_EQ(backend.catalog->records.size(), 3U);
    for (size_t i = 0; i < packs.size(); ++i) {
        EXPECT_EQ(packs[i]->pack.chunk, packs[0]->pack.chunk);
        EXPECT_EQ(packs[i]->pack.offset, i * 4096);
        const auto &record = backend.catalog->records.at(packs[i]->pack.stage);
        EXPECT_EQ(record.offset, i * 4096);
        EXPECT_EQ(record.capacity, 4096U);
        EXPECT_EQ(record.state, detail::ChunkStageState::Reloadable);
    }
    // No batch moved ChunkDB's cursor or sealed the chunk; the writer still
    // reads what it wrote.
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_EQ(backend.transport->seals, 0U);
    EXPECT_EQ(layout_of(backend, packs[0]->pack.chunk).acknowledged_bytes, 0U);
    for (size_t i = 0; i < packs.size(); ++i) {
        std::array<uint8_t, 128> output{};
        ASSERT_TRUE(read_chunk_page_block(*packs[i], output, backend.credits.credits.reservation()).ok());
        EXPECT_EQ(output, test_page::on_chunk(inputs[i], packs[i]->pack.chunk));
    }
    // A root finds nothing to do for the open chunk, by either entry.
    ASSERT_TRUE(confirm(backend).ok());
    ASSERT_TRUE(confirm_chunk_writes(*backend.domain).ok());
    auto layout = layout_of(backend, packs[0]->pack.chunk);
    EXPECT_EQ(layout.acknowledged_bytes, 0U);
    EXPECT_FALSE(layout.sealed);
    const auto later = write_one(writes, backend, inputs[0]);
    EXPECT_EQ(later->pack.offset, 3U * 4096U);
    ASSERT_TRUE(confirm_chunk_writes(*backend.domain).ok());
    EXPECT_EQ(layout_of(backend, later->pack.chunk).acknowledged_bytes, 0U);
    // Closing seals the chunk where its writing stopped, in one request.
    close_writes(backend);
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_EQ(backend.transport->seals, 1U);
    layout = layout_of(backend, later->pack.chunk);
    EXPECT_TRUE(layout.sealed);
    EXPECT_EQ(layout.acknowledged_bytes, 4U * 4096U);
    writes.binding->drain();
}

TEST(ChunkWriteQueue, ANewChunkTakesTheBatchThatDoesNotFitAndTheFullOneIsSealedWithTheNextRoot)
{
    test_chunk::TestRootPageStore backend;
    backend.domain->max_chunk_bytes = 2 * 4096;
    TestChunkWrites                                writes(1);
    const auto                                     input = test_page::member<128>();
    std::array<std::shared_ptr<ChunkPageBlock>, 3> packs;
    for (auto &pack : packs) {
        pack = write_one(writes, backend, input);
    }
    EXPECT_EQ(packs[1]->pack.chunk, packs[0]->pack.chunk);
    EXPECT_NE(packs[2]->pack.chunk, packs[0]->pack.chunk);
    EXPECT_EQ(packs[2]->pack.offset, 0U);
    EXPECT_EQ(backend.transport->allocations, 2U);
    // The batch itself asked ChunkDB for nothing about the full chunk.
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_EQ(backend.transport->seals, 0U);
    // The next root seals the full one where its writing stopped and
    // leaves the open one alone.
    ASSERT_TRUE(confirm(backend).ok());
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_EQ(backend.transport->seals, 1U);
    const auto full = layout_of(backend, packs[0]->pack.chunk);
    EXPECT_TRUE(full.sealed);
    EXPECT_EQ(full.acknowledged_bytes, 2U * 4096U);
    const auto open = layout_of(backend, packs[2]->pack.chunk);
    EXPECT_FALSE(open.sealed);
    EXPECT_EQ(open.acknowledged_bytes, 0U);
    // It is sealed once: later roots leave it alone.
    ASSERT_TRUE(confirm(backend).ok());
    EXPECT_EQ(backend.transport->seals, 1U);
    std::array<uint8_t, 128> output{};
    ASSERT_TRUE(read_chunk_page_block(*packs[0], output, backend.credits.credits.reservation()).ok());
    EXPECT_EQ(output, test_page::on_chunk(input, packs[0]->pack.chunk));
    writes.binding->drain();
}

TEST(ChunkWriteQueue, AFailedBatchEndsItsChunkWhichItsWriterSealsWhereTheLastGoodBatchStopped)
{
    test_chunk::TestRootPageStore backend;
    TestChunkWrites               writes(1);
    const auto                    input = test_page::member<128>();
    const auto                    first = write_one(writes, backend, input);
    // The second batch reaches the mirrors and fails there.
    backend.transport->fail_writes = 1;
    std::shared_ptr<ChunkPageBlock> failed;
    EXPECT_FALSE(writes.submit(backend, input, &failed).get().ok());
    const auto third = write_one(writes, backend, input);
    // The next batch went into a new chunk. The writer knows where its last
    // good batch stopped and seals the old chunk there with the next root,
    // below the failed batch's range.
    EXPECT_NE(third->pack.chunk, first->pack.chunk);
    EXPECT_EQ(third->pack.offset, 0U);
    ASSERT_TRUE(confirm(backend).ok());
    const auto ended = layout_of(backend, first->pack.chunk);
    EXPECT_TRUE(ended.sealed);
    EXPECT_EQ(ended.acknowledged_bytes, 4096U);
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_FALSE(layout_of(backend, third->pack.chunk).sealed);
    std::array<uint8_t, 128> output{};
    ASSERT_TRUE(read_chunk_page_block(*first, output, backend.credits.credits.reservation()).ok());
    EXPECT_EQ(output, test_page::on_chunk(input, first->pack.chunk));
    writes.binding->drain();
}

TEST(ChunkWriteQueue, AReplacedChunkThatCannotBeSealedDoesNotHoldTheRootBackAndIsSealedLater)
{
    test_chunk::TestRootPageStore backend;
    backend.domain->max_chunk_bytes = 4096;
    TestChunkWrites writes(1);
    const auto      first  = write_one(writes, backend, test_page::member<128>());
    const auto      second = write_one(writes, backend, test_page::member<128>());
    ASSERT_NE(second->pack.chunk, first->pack.chunk);
    // The seal of the full chunk does not get through.
    backend.transport->fail_seals = 1;
    ASSERT_TRUE(confirm(backend).ok());
    auto full = layout_of(backend, first->pack.chunk);
    EXPECT_FALSE(full.sealed);
    EXPECT_EQ(full.acknowledged_bytes, 0U);
    // The next root tries the seal again.
    ASSERT_TRUE(confirm(backend).ok());
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_EQ(backend.transport->seals, 2U);
    full = layout_of(backend, first->pack.chunk);
    EXPECT_TRUE(full.sealed);
    EXPECT_EQ(full.acknowledged_bytes, 4096U);
    // Closing seals the open chunk and has nothing left of the full one.
    close_writes(backend);
    EXPECT_EQ(backend.transport->seals, 3U);
    EXPECT_TRUE(layout_of(backend, second->pack.chunk).sealed);
    writes.binding->drain();
}

// A writer whose lease on a chunk ran out is no longer its owner. A root
// still lists what it wrote there, but it puts nothing more into the chunk,
// records nothing about it and does not seal it: ChunkDB's own task finds
// where it ends.
TEST(ChunkWriteQueue, AChunkItsWriterGaveUpIsLeftAloneAndTheNextBatchStartsANewOne)
{
    test_chunk::TestRootPageStore backend;
    TestChunkWrites               writes(1);
    const auto                    input = test_page::member<128>(1);
    const auto                    first = write_one(writes, backend, input);
    backend.transport->lease_lost       = true;
    ASSERT_TRUE(confirm(backend).ok());
    EXPECT_EQ(backend.transport->advances, 0U);
    EXPECT_EQ(layout_of(backend, first->pack.chunk).acknowledged_bytes, 0U);
    // The next batch does not try the chunk again.
    const auto writes_before = backend.transport->writes;
    const auto second        = write_one(writes, backend, input);
    EXPECT_NE(second->pack.chunk, first->pack.chunk);
    EXPECT_EQ(second->pack.offset, 0U);
    EXPECT_EQ(backend.transport->allocations, 2U);
    EXPECT_EQ(backend.transport->writes - writes_before, 2U);
    // Neither the root that follows nor the close seals a chunk the writer
    // no longer owns, and they do not keep asking.
    ASSERT_TRUE(confirm(backend).ok());
    close_writes(backend);
    EXPECT_EQ(backend.transport->seals, 0U);
    EXPECT_FALSE(layout_of(backend, first->pack.chunk).sealed);
    EXPECT_FALSE(layout_of(backend, second->pack.chunk).sealed);
    std::array<detail::ChunkAppendTargets::Open, 4> listed;
    EXPECT_EQ(backend.domain->append->pending(detail::ChunkAppendTargets::Pending::kAll, listed), 0U);
    writes.binding->drain();
}
} // namespace crowdb::tree
