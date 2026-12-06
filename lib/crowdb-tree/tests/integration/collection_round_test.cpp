// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// A round of the independent collection on a Tree over a Chunk page store:
// which roots it holds while it marks, and that it lets them go when it ends.
#include "btree/collection_round.h"
#include "common/test_tree_core_chunk.h"
#include "page_store/chunk/chunk_collection_operation.h"
#include "snapshot/operation_wait.h"
#include "snapshot_publication_test_support.h"

#include <algorithm>
#include <future>

namespace crowdb::tree
{
namespace
{
using Calls = std::vector<std::string>;
using Pins  = std::map<std::pair<uint64_t, uint64_t>, uint64_t>;

// What a mark saw of the round it ran in.
struct Seen
{
    test_chunk::TestCoreChunk *test      = nullptr;
    bool                       ran       = false;
    bool                       current   = false;
    size_t                     published = 0;
    std::vector<uint64_t>      generations;
    bool                       pinned = false;
    Pins                       pins;
    Status                     answer;
    // A mapping the test follows without holding it.
    MappingTable::Observer watched;
    bool                   held_watched = false;

    void look(const CollectionRoundRoots &roots)
    {
        ran                 = true;
        published           = roots.published.size();
        const auto &mapping = TreeCoreAccess::get(*test->tree)->publisher().capture()->mapping;
        current     = std::ranges::any_of(roots.published,
                                          [&](const RetainedRoot &held) { return held.mapping.same_root(mapping); });
        generations = roots.persistent.generations;
        pinned      = roots.persistent.pinned;
        pins        = test->backend.catalog->pins;
        if (const auto followed = watched.lock(); !followed.empty()) {
            held_watched = std::ranges::any_of(
                roots.published, [&](const RetainedRoot &held) { return held.mapping.same_root(followed); });
        }
    }
};

struct Rounds
{
    test_chunk::TestCoreChunk test;
    Seen                      seen;
    uint64_t                  slot = 1;

    Rounds()
    {
        seen.test         = &test;
        const auto status = test.open();
        EXPECT_TRUE(status.ok()) << status.to_string();
    }

    [[nodiscard]] TreeCore &core() const
    {
        return *TreeCoreAccess::get(*test.tree);
    }

    // Writes one more value and persists a root that holds it.
    void persist(size_t roots)
    {
        for (size_t i = 0; i < roots; ++i) {
            ASSERT_TRUE(test.put(slot, "value " + std::to_string(slot)).ok());
            ++slot;
            const auto status = test.tree->flush_with_persistent();
            ASSERT_TRUE(status.ok()) << status.to_string();
        }
    }

    Status prepare(std::shared_ptr<CollectionRound> *out)
    {
        return core().prepare_collection_round(
            [seen = &seen](const CollectionRoundRoots &roots, AsyncCompletion done) {
                seen->look(roots);
                done.complete(seen->answer);
            },
            out);
    }

    Status run(CollectionRoundResult *result = nullptr)
    {
        std::shared_ptr<CollectionRound> round;
        auto                             status = prepare(&round);
        if (!status.ok()) {
            return status;
        }
        status = detail::wait_snapshot_operation(round);
        if (result != nullptr) {
            *result = round->result();
        }
        return status;
    }
};

TEST(CollectionRound, TheMarkRunsWithTheCurrentMappingAndEveryPersistentRootHeld)
{
    Rounds rounds;
    rounds.persist(4);
    rounds.test.backend.catalog->retain_newest = 8;

    CollectionRoundResult result;
    const auto            status = rounds.run(&result);
    ASSERT_TRUE(status.ok()) << status.to_string();
    ASSERT_TRUE(rounds.seen.ran);
    EXPECT_TRUE(rounds.seen.current);
    EXPECT_EQ(rounds.seen.generations, (std::vector<uint64_t>{1, 2, 3, 4}));
    EXPECT_TRUE(rounds.seen.pinned);
    // The oldest root the round reads is the one it pinned.
    ASSERT_EQ(rounds.seen.pins.size(), 1U);
    EXPECT_EQ(rounds.seen.pins.begin()->second, 1U);

    EXPECT_TRUE(rounds.test.backend.catalog->pins.empty());
    EXPECT_EQ(rounds.test.backend.catalog->retention_calls,
              (Calls{"unpin", "retire below 4", "list after 0", "pin 1", "unpin"}));
    EXPECT_EQ(result.published_mappings, rounds.seen.published);
    EXPECT_GE(result.published_mappings, 1U);
    EXPECT_EQ(result.persistent_roots, 4U);
    EXPECT_EQ(result.roots_retired, 0U);
}

TEST(CollectionRound, TheStoreRetiresWhatItsPolicyLetsGoBeforeTheRoundListsWhatIsLeft)
{
    Rounds rounds;
    rounds.persist(4);
    rounds.test.backend.catalog->retain_newest = 2;

    CollectionRoundResult result;
    ASSERT_TRUE(rounds.run(&result).ok());
    EXPECT_EQ(rounds.seen.generations, (std::vector<uint64_t>{3, 4}));
    ASSERT_EQ(rounds.seen.pins.size(), 1U);
    EXPECT_EQ(rounds.seen.pins.begin()->second, 3U);
    EXPECT_EQ(result.roots_retired, 2U);
    EXPECT_EQ(result.persistent_roots, 2U);
    EXPECT_TRUE(rounds.test.backend.catalog->pins.empty());
}

TEST(CollectionRound, AFailedMarkIsReportedAfterThePinIsReleased)
{
    Rounds rounds;
    rounds.persist(2);
    rounds.seen.answer = Status::corruption();
    EXPECT_EQ(rounds.run().code(), Code::kCorruption);
    EXPECT_TRUE(rounds.seen.pinned);
    EXPECT_TRUE(rounds.test.backend.catalog->pins.empty());
    EXPECT_EQ(rounds.test.backend.catalog->retention_calls.back(), "unpin");

    // The failed round gave the gate back.
    rounds.seen.answer = Status::Ok();
    EXPECT_TRUE(rounds.run().ok());
}

TEST(CollectionRound, ATreeThatNeverPersistedARootAsksTheCatalogNothing)
{
    Rounds rounds;
    ASSERT_TRUE(rounds.test.put(1, "only in memory").ok());

    CollectionRoundResult result;
    ASSERT_TRUE(rounds.run(&result).ok());
    EXPECT_TRUE(rounds.seen.ran);
    EXPECT_FALSE(rounds.seen.pinned);
    EXPECT_TRUE(rounds.seen.generations.empty());
    EXPECT_TRUE(rounds.test.backend.catalog->retention_calls.empty());
    EXPECT_EQ(result.persistent_roots, 0U);
}

TEST(CollectionRound, ARoundWithoutAMarkRetiresListsAndReleases)
{
    Rounds rounds;
    rounds.persist(3);
    rounds.test.backend.catalog->retain_newest = 1;

    std::shared_ptr<CollectionRound> round;
    ASSERT_TRUE(rounds.core().prepare_collection_round({}, &round).ok());
    ASSERT_TRUE(detail::wait_snapshot_operation(round).ok());
    EXPECT_EQ(round->result().roots_retired, 2U);
    EXPECT_EQ(round->result().persistent_roots, 1U);
    EXPECT_TRUE(rounds.test.backend.catalog->pins.empty());
    EXPECT_EQ(rounds.test.backend.catalog->generations(), (std::vector<uint64_t>{3}));
}

TEST(CollectionRound, TheNextRoundReleasesWhatAnEarlierOneLeftPinned)
{
    Rounds rounds;
    rounds.persist(4);
    // A round that never ended, in a process that died for example: its pin
    // is still on the oldest root it had listed.
    rounds.test.backend.catalog->retain_newest = 8;
    std::promise<AsyncCompletion> held;
    rounds.test.backend.catalog->hold_unpin = [&held, calls = size_t{0}](AsyncCompletion completion) mutable {
        // The second unpin is the one that ends the round.
        if (++calls != 2) {
            return false;
        }
        held.set_value(std::move(completion));
        return true;
    };
    std::shared_ptr<CollectionRound> round;
    ASSERT_TRUE(rounds.prepare(&round).ok());
    auto finished = std::async(std::launch::async, [&] { return detail::wait_snapshot_operation(round); });
    auto release  = held.get_future().get();
    // Put the pin back as if the release had never reached the host.
    rounds.test.backend.catalog->pins[{0x6763'2d72'6f75'6e64, 1}] = 1;
    rounds.test.backend.catalog->hold_unpin                       = {};
    release.complete(Status::unavailable());
    EXPECT_EQ(finished.get().code(), Code::kUnavailable);
    round.reset();
    ASSERT_EQ(rounds.test.backend.catalog->pins.size(), 1U);

    rounds.test.backend.catalog->retain_newest = 2;
    CollectionRoundResult result;
    ASSERT_TRUE(rounds.run(&result).ok());
    // The old pin on generation 1 would have stopped the retirement there.
    EXPECT_EQ(result.roots_retired, 2U);
    EXPECT_EQ(rounds.seen.generations, (std::vector<uint64_t>{3, 4}));
    EXPECT_TRUE(rounds.test.backend.catalog->pins.empty());
}

// Holds the first unpin a round sends, the first thing it asks the catalog.
std::future<AsyncCompletion> hold_first_catalog_call(Rounds &rounds, std::promise<AsyncCompletion> &held)
{
    rounds.test.backend.catalog->hold_unpin = [&held, calls = size_t{0}](AsyncCompletion completion) mutable {
        if (++calls != 1) {
            return false;
        }
        held.set_value(std::move(completion));
        return true;
    };
    return held.get_future();
}

TEST(CollectionRound, ThePublishedMappingsAreTakenBeforeTheCatalogIsAsked)
{
    Rounds rounds;
    rounds.persist(1);
    auto &core          = rounds.core();
    rounds.seen.watched = core.capture()->mapping.observe();
    std::promise<AsyncCompletion>    held;
    auto                             waiting = hold_first_catalog_call(rounds, held);
    std::shared_ptr<CollectionRound> round;
    ASSERT_TRUE(rounds.prepare(&round).ok());
    auto finished = std::async(std::launch::async, [&] { return detail::wait_snapshot_operation(round); });
    auto resume   = waiting.get();

    // A publication while the round waits for the catalog: the root page's
    // entry is replaced by a newer revision of itself, so the Tree moves to a
    // new mapping and nothing but the round holds the one it started with.
    {
        const auto current = core.capture();
        const auto page    = current->mapping.get(current->root_page_id);
        auto       next    = std::make_shared<PageEntry>(*page);
        ++next->revision;
        EXPECT_TRUE(test_snapshot_publication::publish(
                        core.publisher(),
                        {.pages = {{.page_id = current->root_page_id, .expected = page, .replacement = next}}})
                        .status.ok());
    }
    EXPECT_FALSE(core.capture()->mapping.same_root(rounds.seen.watched.lock()));
    (void)core.publisher().reclaim();
    EXPECT_FALSE(rounds.seen.watched.expired());

    resume.complete(Status::Ok());
    ASSERT_TRUE(finished.get().ok());
    ASSERT_TRUE(rounds.seen.ran);
    // A root persisted from now on is cut from the new mapping or a later
    // one; a root persisted before is in the list. The mapping the round
    // started with is the one neither covers.
    EXPECT_TRUE(rounds.seen.held_watched);
    EXPECT_FALSE(rounds.seen.current);
    EXPECT_EQ(rounds.seen.published, 1U);
    // The round held it for its own length only.
    (void)core.publisher().reclaim();
    EXPECT_TRUE(rounds.seen.watched.expired());
}

TEST(CollectionRound, ARoundStoppedBeforeItsMarkReleasesItsPinAndReportsUnavailable)
{
    Rounds rounds;
    rounds.persist(2);
    std::promise<AsyncCompletion>    held;
    auto                             waiting = hold_first_catalog_call(rounds, held);
    std::shared_ptr<CollectionRound> round;
    ASSERT_TRUE(rounds.prepare(&round).ok());
    auto finished = std::async(std::launch::async, [&] { return detail::wait_snapshot_operation(round); });
    auto resume   = waiting.get();
    round->request_stop();
    resume.complete(Status::Ok());

    EXPECT_EQ(finished.get().code(), Code::kUnavailable);
    EXPECT_FALSE(rounds.seen.ran);
    EXPECT_TRUE(rounds.test.backend.catalog->pins.empty());
    EXPECT_EQ(rounds.test.backend.catalog->retention_calls,
              (Calls{"unpin", "retire below 2", "list after 0", "pin 1", "unpin"}));
    round.reset();
    EXPECT_TRUE(rounds.run().ok());
}

TEST(CollectionRound, OneRoundAtATimeAndNoStageCollectionBesideIt)
{
    Rounds rounds;
    rounds.persist(2);
    std::promise<AsyncCompletion>    held;
    auto                             waiting = hold_first_catalog_call(rounds, held);
    std::shared_ptr<CollectionRound> round;
    ASSERT_TRUE(rounds.prepare(&round).ok());
    auto finished = std::async(std::launch::async, [&] { return detail::wait_snapshot_operation(round); });
    auto resume   = waiting.get();

    std::shared_ptr<CollectionRound> second;
    EXPECT_EQ(rounds.prepare(&second).code(), Code::kUnavailable);
    std::shared_ptr<ChunkCollectionOperation> stages;
    EXPECT_EQ(rounds.core().prepare_chunk_collection(&stages).code(), Code::kUnavailable);

    resume.complete(Status::Ok());
    ASSERT_TRUE(finished.get().ok());
    round.reset();
    EXPECT_TRUE(rounds.run().ok());
}
} // namespace
} // namespace crowdb::tree
