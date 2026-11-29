// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "common/test_metadata_frame.h"
#include "local_recovery_test_support.h"
#include "test_tmp.h"

namespace crowdb::tree
{
using namespace test_read;
using namespace test_write;

namespace
{
struct TimedRoot
{
    snapshot::RootRecord root;
};

size_t retired(RootRetentionPolicy policy, std::initializer_list<uint64_t> commit_times, uint64_t now)
{
    std::vector<std::shared_ptr<TimedRoot>> roots;
    for (const auto time : commit_times) {
        roots.push_back(std::make_shared<TimedRoot>(TimedRoot{.root = {.commit_time_ms = time}}));
    }
    return policy.retired(roots, now);
}

std::vector<uint64_t> sequences(const std::vector<snapshot::RootRecord> &roots)
{
    std::vector<uint64_t> result;
    result.reserve(roots.size());
    for (const auto &root : roots) {
        result.push_back(root.snapshot_seq);
    }
    return result;
}

void commit(TestCheckpoint &test, const std::string &value, uint64_t coverage, uint64_t time)
{
    ASSERT_TRUE(test.prepare(test.materialize(value, coverage), {.commit_time_ms = time}).ok());
    Completion done;
    test.run(&done);
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
}

Status recover(TestRecovery &test)
{
    auto status = test.prepare();
    if (!status.ok()) {
        return status;
    }
    Completion done;
    test.run(&done);
    EXPECT_EQ(done.values.load() + done.errors.load(), 1U);
    return test.operation->result().status;
}

void flip(PageStore &device, uint64_t address)
{
    std::array<uint8_t, 4096> bytes{};
    ASSERT_TRUE(device.read_at(address, bytes.data(), bytes.size()).ok());
    bytes[0] ^= 1;
    ASSERT_TRUE(device.write_at(address, bytes.data(), bytes.size()).ok());
}
} // namespace

// A persistent round that finds nothing changed writes nothing, unless a
// retained root has expired since: then it commits a catalog without it, so a
// tree nobody writes to still lets its old roots and their WAL prefix go.
TEST(LocalRootRetention, AnUnchangedPersistentRoundRetiresARootThatExpiredSinceTheLastCommit)
{
    TestCheckpoint test({.min_retained_roots = 2, .root_retention_duration_ms = 100});
    commit(test, "one", 10, 1000);
    commit(test, "two", 11, 1010);
    const auto pages = test.materialize("three", 12);
    ASSERT_TRUE(test.prepare(pages, {.commit_time_ms = 1020}).ok());
    Completion third;
    test.run(&third);
    ASSERT_EQ(third.values.load(), 1U) << third.status.to_string();
    EXPECT_EQ(test.registry->retained_roots(), 3U);
    const auto sequence        = test.registry->snapshot_sequence();
    const auto unchanged_round = [&](uint64_t time) {
        ASSERT_TRUE(test.prepare(pages, {.commit_time_ms = time}).ok());
        Completion done;
        test.run(&done);
        ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    };

    // The oldest root is 50 ms old: nothing to retire, nothing written.
    auto events = test.store->events.size();
    unchanged_round(1050);
    EXPECT_EQ(test.store->events.size(), events);
    EXPECT_EQ(test.registry->retained_roots(), 3U);

    // It is 105 ms old now. A new catalog, its barrier, the commit record and
    // its barrier; the unchanged root gets no record and keeps its sequence.
    unchanged_round(1105);
    EXPECT_EQ(test.store->events.size(), events + 4);
    EXPECT_EQ(test.registry->retained_roots(), 2U);
    EXPECT_EQ(test.registry->oldest_retained_coverage(), 11U);
    EXPECT_EQ(test.registry->durable_coverage(), 12U);
    EXPECT_EQ(test.registry->snapshot_sequence(), sequence);
    std::vector<snapshot::RootRecord> roots;
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots).ok());
    EXPECT_EQ(sequences(roots), (std::vector<uint64_t>{2, 3}));
    test.expect_read("three");

    // The count keeps the remaining two however old they get.
    events = test.store->events.size();
    unchanged_round(9000);
    EXPECT_EQ(test.store->events.size(), events);
    EXPECT_EQ(test.registry->retained_roots(), 2U);
}

TEST(LocalRootRetention, RetiresOnlyRootsBeyondTheCountThatAreAlsoOlderThanTheDuration)
{
    const RootRetentionPolicy policy{.min_retained_roots = 2, .root_retention_duration_ms = 100};
    // Expired but within the count; beyond the count but not expired.
    EXPECT_EQ(retired(policy, {0, 10}, 1000), 0U);
    EXPECT_EQ(retired(policy, {900, 950, 990}, 1000), 0U);
    // Both conditions hold for the oldest root only.
    EXPECT_EQ(retired(policy, {0, 950, 990}, 1000), 1U);
    // A batch never goes below the count, even when a kept root has expired.
    EXPECT_EQ(retired(policy, {0, 1, 2, 3, 990}, 1000), 3U);
    // Retirement is a prefix: it stops at the first root that stays.
    EXPECT_EQ(retired(policy, {0, 950, 5, 990, 995}, 1000), 1U);
    // An age equal to the duration has not exceeded it.
    EXPECT_EQ(retired(policy, {900, 950, 990}, 1000), 0U);
    EXPECT_EQ(retired(policy, {899, 950, 990}, 1000), 1U);
    // A commit time in the future is age zero.
    EXPECT_EQ(retired(policy, {2000, 950, 990}, 1000), 0U);
    // A zero duration leaves the count as the only condition.
    EXPECT_EQ(retired({.min_retained_roots = 2, .root_retention_duration_ms = 0}, {2000, 950, 990}, 1000), 1U);
    // At least the newest root always stays.
    EXPECT_EQ(retired({.min_retained_roots = 0, .root_retention_duration_ms = 0}, {1, 2}, 1000), 1U);
    EXPECT_EQ(retired({.min_retained_roots = 0, .root_retention_duration_ms = 0}, {}, 1000), 0U);
}

TEST(LocalRootRetention, CommitsKeepEveryUnexpiredRootAndReleaseARetiredRootOneCommitLater)
{
    TestCheckpoint test({.min_retained_roots = 2, .root_retention_duration_ms = 100});
    commit(test, "one", 10, 1000);
    std::weak_ptr<const void> first = test.operation->result().checkpoint->metadata->segments.front().second.owner;
    commit(test, "two", 11, 1010);
    commit(test, "three", 12, 1020);
    // Three roots exceed the count of two, but none is older than the duration.
    EXPECT_EQ(test.registry->retained_roots(), 3U);
    EXPECT_EQ(test.registry->oldest_retained_coverage(), 10U);
    EXPECT_EQ(test.registry->durable_coverage(), 12U);
    EXPECT_FALSE(test.registry->needs_root_retirement());
    std::vector<snapshot::RootRecord> roots;
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots).ok());
    EXPECT_EQ(sequences(roots), (std::vector<uint64_t>{1, 2, 3}));
    EXPECT_EQ(roots[0].commit_time_ms, 1000U);
    EXPECT_EQ(roots[2].commit_time_ms, 1020U);

    // The first root is now 105 ms old; the second, at 95 ms, stays.
    commit(test, "four", 13, 1105);
    EXPECT_EQ(test.registry->retained_roots(), 3U);
    EXPECT_EQ(test.registry->oldest_retained_coverage(), 11U);
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots).ok());
    EXPECT_EQ(sequences(roots), (std::vector<uint64_t>{2, 3, 4}));
    // The other commit record still names the retired root.
    EXPECT_TRUE(test.registry->needs_root_retirement());
    EXPECT_FALSE(first.expired());

    // Every older root has expired; the newest two remain.
    commit(test, "five", 14, 2000);
    EXPECT_EQ(test.registry->retained_roots(), 2U);
    EXPECT_EQ(test.registry->oldest_retained_coverage(), 13U);
    EXPECT_EQ(test.registry->durable_coverage(), 14U);
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots).ok());
    EXPECT_EQ(sequences(roots), (std::vector<uint64_t>{4, 5}));
    EXPECT_TRUE(first.expired());
    test.expect_read("five");
}

TEST(LocalRootRetention, RecoveryProtectsEveryRetainedRootAndOpensOnlyTheNewest)
{
    TestRecovery test;
    for (const auto *value : {"a", "b", "c", "d"}) {
        test.checkpoint(value);
    }
    ASSERT_TRUE(recover(test).ok());
    const auto &result = test.operation->result();
    ASSERT_EQ(result.roots->roots.size(), 4U);
    EXPECT_EQ(result.registry->retained_roots(), 4U);
    EXPECT_EQ(result.registry->snapshot_sequence(), 4U);
    for (size_t i = 0; i < 3; ++i) {
        EXPECT_FALSE(result.roots->roots[i]->pages);
        ASSERT_TRUE(result.roots->roots[i]->retained);
        EXPECT_EQ(result.roots->roots[i]->retained->segments.size(), 1U);
    }
    EXPECT_EQ(result.latest, result.roots->roots[3]->pages);
    // Four leaves, mapping segments and directories, and the two catalogs
    // the commit records name.
    EXPECT_EQ(result.ledger->stats().protected_ranges, 14U);

    auto pages = detail::reserved_shared<CapturedDurablePages>(test.credits.credits.reservation(), *result.latest);
    ++pages->coverage;
    ++pages->generation;
    std::shared_ptr<LocalCheckpointOperation> checkpoint;
    ASSERT_TRUE(LocalCheckpointOperation::create(pages, result.registry, test.store, test.original.source.runtime,
                                                 test.original.source.lane, {}, test.credits.credits, &checkpoint)
                    .ok());
    Completion done;
    auto       connected = stdexec::connect(checkpoint->sender(), Receiver{.done = &done});
    stdexec::start(connected);
    test.original.source.runtime->drain();
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    std::vector<snapshot::RootRecord> roots;
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots).ok());
    EXPECT_EQ(sequences(roots), (std::vector<uint64_t>{1, 2, 3, 4, 5}));
    test.original.expect_read("d");
}

TEST(LocalRootRetention, RootWithTheSameDirectorySharesTheNewerRootsProtection)
{
    TestRecovery test;
    auto         pages = test.original.materialize("v", 10);
    ASSERT_TRUE(test.original.prepare(pages).ok());
    Completion first;
    test.original.run(&first);
    ASSERT_EQ(first.values.load(), 1U);
    auto advanced = std::make_shared<CapturedDurablePages>(*pages);
    ++advanced->coverage;
    ASSERT_TRUE(test.original.prepare(advanced).ok());
    Completion second;
    test.original.run(&second);
    ASSERT_EQ(second.values.load(), 1U);
    pages.reset();
    advanced.reset();
    ASSERT_TRUE(recover(test).ok());
    const auto &result = test.operation->result();
    ASSERT_EQ(result.roots->roots.size(), 2U);
    const auto &older = *result.roots->roots[0];
    ASSERT_TRUE(older.retained);
    EXPECT_TRUE(older.retained->segments.empty());
    EXPECT_EQ(older.retained->directory, result.roots->roots[1]);
    EXPECT_EQ(result.registry->oldest_retained_coverage(), 10U);
    EXPECT_EQ(result.registry->durable_coverage(), 11U);
    // One leaf, mapping segment and directory, and two catalogs.
    EXPECT_EQ(result.ledger->stats().protected_ranges, 5U);
}

TEST(LocalRootRetention, TornCommitRecordOrDamagedCatalogFallsBackToTheOtherCommitRecord)
{
    for (const bool catalog : {false, true}) {
        TestRecovery test;
        test.checkpoint("first");
        test.checkpoint("second");
        snapshot::CommitRecord            record;
        std::vector<snapshot::RootRecord> roots;
        ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots, &record).ok());
        ASSERT_EQ(record.commit_seq, 2U);
        ASSERT_NO_FATAL_FAILURE(
            flip(*test.store->device, catalog ? record.catalog_addr : snapshot::commit_record_slot(2) * 4096));
        const auto status = recover(test);
        ASSERT_TRUE(status.ok()) << status.to_string();
        const auto &result = test.operation->result();
        EXPECT_EQ(result.roots->commit_seq, 1U);
        ASSERT_EQ(result.roots->roots.size(), 1U);
        EXPECT_EQ(result.registry->snapshot_sequence(), 1U);
        test.original.expect_read("first");
    }
}

TEST(LocalRootRetention, CommitRecordsWithoutAValidCatalogAreCorruptionNotAnEmptyStore)
{
    TestRecovery test;
    test.checkpoint("first");
    snapshot::CommitRecord            record;
    std::vector<snapshot::RootRecord> roots;
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots, &record).ok());
    ASSERT_NO_FATAL_FAILURE(flip(*test.store->device, record.catalog_addr));
    EXPECT_EQ(recover(test).code(), Code::kCorruption);
    EXPECT_FALSE(test.operation->result().registry);
}

TEST(LocalRootRetention, FallsBackPastEveryDamagedRootAndTheNextCommitTakesANewSequence)
{
    TestRecovery test;
    test.checkpoint("first");
    test.checkpoint("second");
    const auto second = test.root;
    test.checkpoint("third");
    // The newest root has a damaged page, the one before it a damaged directory.
    ASSERT_NO_FATAL_FAILURE(flip(*test.store->device, test.locations.at(0).first));
    ASSERT_NO_FATAL_FAILURE(flip(*test.store->device, second.segdir_addr));
    const auto status = recover(test);
    ASSERT_TRUE(status.ok()) << status.to_string();
    const auto &result = test.operation->result();
    ASSERT_EQ(result.roots->roots.size(), 1U);
    EXPECT_EQ(result.roots->roots[0]->root.snapshot_seq, 1U);
    EXPECT_EQ(result.registry->snapshot_sequence(), 1U);
    EXPECT_EQ(result.roots->commit_seq, 3U);

    auto pages = detail::reserved_shared<CapturedDurablePages>(test.credits.credits.reservation(), *result.latest);
    ++pages->coverage;
    ++pages->generation;
    std::shared_ptr<LocalCheckpointOperation> checkpoint;
    ASSERT_TRUE(LocalCheckpointOperation::create(pages, result.registry, test.store, test.original.source.runtime,
                                                 test.original.source.lane, {}, test.credits.credits, &checkpoint)
                    .ok());
    Completion done;
    auto       connected = stdexec::connect(checkpoint->sender(), Receiver{.done = &done});
    stdexec::start(connected);
    test.original.source.runtime->drain();
    ASSERT_EQ(done.values.load(), 1U) << done.status.to_string();
    std::vector<snapshot::RootRecord> roots;
    snapshot::CommitRecord            record;
    ASSERT_TRUE(snapshot::read_root_catalog(*test.store->device, 4096, &roots, &record).ok());
    EXPECT_EQ(record.commit_seq, 4U);
    EXPECT_EQ(sequences(roots), (std::vector<uint64_t>{1, 4}));
    test.original.expect_read("first");
}

class LocalRootRetentionStore : public ::testing::TestWithParam<bool>
{
};

// Count-only retention through the public Tree on a page mem store and a
// page disk store: the catalog keeps the newest roots across reopen and the
// host-facing coverage follows the oldest of them.
TEST_P(LocalRootRetentionStore, TreeKeepsTheConfiguredRootsAcrossReopen)
{
    tree_test::TempDir             directory("root_retention_");
    PageMemStore                   memory(4096);
    std::unique_ptr<PageDiskStore> disk;
    PageStore                     *store = &memory;
    if (GetParam()) {
        ASSERT_TRUE(PageDiskStore::open_blocks(directory.path, 0, 0, 64 * 1024, 4096, &disk).ok());
        store = disk.get();
    }
    Config config;
    config.page_store                 = store;
    config.frame_bytes                = 4096;
    config.min_retained_roots         = 2;
    config.root_retention_duration_ms = 0;
    std::vector<uint64_t> coverage;
    {
        Crowdbtree tree(config);
        EXPECT_FALSE(tree.oldest_retained_coverage());
        for (uint64_t slot = 1; slot <= 4; ++slot) {
            ASSERT_TRUE(
                tree.apply(slot, Batch{.ops = {{.key = "a", .kind = OpKind::kPut, .value = std::to_string(slot)}}})
                    .ok());
            ASSERT_TRUE(tree.flush_with_persistent().ok());
            coverage.push_back(tree.durable_coverage());
            EXPECT_EQ(tree.oldest_retained_coverage(), coverage[coverage.size() >= 2 ? coverage.size() - 2 : 0]);
        }
    }
    std::vector<snapshot::RootRecord> roots;
    snapshot::CommitRecord            record;
    ASSERT_TRUE(snapshot::read_root_catalog(*store, store->iu_size(), &roots, &record).ok());
    // Four flushes are four commits. The cleanup after a flush that retired a
    // root starts none of its own, which would refuse the host's next flush;
    // the retired root is released when the next flush commits.
    EXPECT_EQ(record.commit_seq, 4U);
    ASSERT_EQ(roots.size(), 2U);
    EXPECT_EQ(roots[0].last_applied_slot, coverage[2]);
    EXPECT_EQ(roots[1].last_applied_slot, coverage[3]);
    EXPECT_GT(roots[1].commit_time_ms, 0U);
    {
        std::unique_ptr<Crowdbtree> tree;
        const auto                  status = Crowdbtree::open(config, &tree);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(tree->durable_coverage(), coverage[3]);
        EXPECT_EQ(tree->oldest_retained_coverage(), coverage[2]);
        std::string value;
        uint64_t    slot = 0;
        ASSERT_TRUE(tree->get(Slice("a"), &slot, &value));
        EXPECT_EQ(value, "4");
    }
    // The newest root's directory is damaged: reopen uses the other retained
    // root and reports its coverage as the durable one.
    ASSERT_NO_FATAL_FAILURE(flip(*store, roots[1].segdir_addr));
    {
        std::unique_ptr<Crowdbtree> tree;
        const auto                  status = Crowdbtree::open(config, &tree);
        ASSERT_TRUE(status.ok()) << status.to_string();
        EXPECT_EQ(tree->durable_coverage(), coverage[2]);
        EXPECT_EQ(tree->oldest_retained_coverage(), coverage[2]);
        std::string value;
        uint64_t    slot = 0;
        ASSERT_TRUE(tree->get(Slice("a"), &slot, &value));
        EXPECT_EQ(value, "3");
    }
}

INSTANTIATE_TEST_SUITE_P(MemAndDisk, LocalRootRetentionStore, ::testing::Bool());
} // namespace crowdb::tree
