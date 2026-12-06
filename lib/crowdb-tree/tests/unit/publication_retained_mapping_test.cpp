// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// Which published mappings in-memory roots still hold: the answer a
// collection takes from the serial owner of publication before it decides
// that a page nobody maps can go.
#include "btree/source_admission.h"
#include "snapshot_publication_test_support.h"

#include <algorithm>
#include <array>

namespace crowdb::tree
{
namespace
{
using namespace test_snapshot_publication;

PublicationResult ask(PublicationCoordinator &publisher, const std::shared_ptr<PublicationRequest> &request)
{
    std::promise<PublicationResult> completed;
    auto                            result = completed.get_future();
    request->on_done                       = [&](PublicationResult value) { completed.set_value(std::move(value)); };
    if (!publisher.try_submit(request)) {
        ADD_FAILURE() << "retained mapping request rejected";
        return {.status = Status::unavailable()};
    }
    return result.get();
}

std::vector<RetainedRoot> retained(PublicationCoordinator &publisher)
{
    auto request      = std::make_shared<PublicationRequest>();
    request->retained = std::make_shared<RetainedMappings>();
    EXPECT_TRUE(ask(publisher, request).status.ok());
    return std::move(request->retained->roots);
}

bool holds(const std::vector<RetainedRoot> &roots, const MappingTable &mapping)
{
    return std::ranges::any_of(roots, [&](const RetainedRoot &kept) { return kept.mapping.same_root(mapping); });
}

// Publishes `content` as page 5 over whatever page 5 holds now.
std::shared_ptr<const TreeRoot> remap(PublicationCoordinator &publisher, uint64_t content)
{
    const auto before = publisher.capture();
    EXPECT_TRUE(
        publish(publisher, {.pages = {{.page_id = 5, .expected = before->mapping.get(5), .replacement = leaf(content)}},
                            .root_page_id = 5})
            .status.ok());
    return publisher.capture();
}

TEST(PublicationRetainedMapping, TheCurrentMappingIsHeldAndASupersededOneLeavesWithItsLastRoot)
{
    PublicationCoordinator publisher;
    // An empty mapping maps nothing and is not an answer.
    EXPECT_TRUE(retained(publisher).empty());

    // The test names a mapping through an observer: holding the mapping
    // itself would be one more owner.
    const auto first = remap(publisher, 1)->mapping.observe();
    ASSERT_EQ(retained(publisher).size(), 1U);
    EXPECT_TRUE(holds(retained(publisher), first.lock()));

    (void)remap(publisher, 2);
    // The superseded root waits in the epoch list until it is reclaimed.
    (void)publisher.reclaim();
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(publisher.capture()->mapping));
    EXPECT_TRUE(first.expired());
}

TEST(PublicationRetainedMapping, AReaderKeepsTheMappingItCapturedInPublicationOrder)
{
    PublicationCoordinator publisher;
    auto                   reader = remap(publisher, 1);
    const auto             second = remap(publisher, 2)->mapping;
    (void)publisher.reclaim();

    auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 2U);
    EXPECT_TRUE(kept[0].mapping.same_root(reader->mapping));
    EXPECT_TRUE(kept[1].mapping.same_root(second));
    // The answer itself holds the pages until the caller lets go of it.
    kept.clear();

    reader.reset();
    kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(second));
}

TEST(PublicationRetainedMapping, ACopyKeepsThePublicationItCameFromAfterItsSourceIsGone)
{
    PublicationCoordinator publisher;
    const auto             origin = remap(publisher, 1)->mapping.observe();
    // What a read-only view, a maintenance pass or a checkpoint plan does: a
    // root of its own made from the captured one.
    auto copy = std::make_shared<TreeRoot>(*publisher.capture());
    EXPECT_TRUE(copy->published.same_root(origin.lock()));
    // The copy then takes in a page of its own, so its mapping is no longer
    // the published one, while every other page still is.
    const std::array<PageReplacement, 1> own{{{.page_id = 9, .expected = {}, .replacement = leaf(7)}}};
    MappingTable::CopyStats              copied;
    copy->mapping = copy->mapping.replace(own, copied);
    ASSERT_FALSE(copy->mapping.same_root(origin.lock()));

    (void)remap(publisher, 2);
    (void)publisher.reclaim();
    auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 2U);
    EXPECT_TRUE(kept[0].mapping.same_root(copy->published));
    EXPECT_TRUE(kept[1].mapping.same_root(publisher.capture()->mapping));
    kept.clear();

    // A copy of the copy carries the same publication.
    auto again = std::make_shared<TreeRoot>(*copy);
    copy.reset();
    EXPECT_TRUE(holds(retained(publisher), again->published));
    EXPECT_FALSE(origin.expired());
    again.reset();
    kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(publisher.capture()->mapping));
    EXPECT_TRUE(origin.expired());
}

TEST(PublicationRetainedMapping, APublicationThatLeavesTheMappingAloneIsNotAnotherAnswer)
{
    PublicationCoordinator publisher;
    const auto             origin = remap(publisher, 1)->mapping;
    for (uint64_t next = 10; next < 20; ++next) {
        ASSERT_TRUE(
            publish(publisher, {.expected_next_page_id = publisher.capture()->next_page_id, .next_page_id = next})
                .status.ok());
    }
    const auto current = publisher.capture();
    EXPECT_TRUE(current->mapping.same_root(origin));
    EXPECT_TRUE(current->published.same_root(origin));
    (void)publisher.reclaim();
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(origin));
}

TEST(PublicationRetainedMapping, AnAnswerNamesTheRootPageItsPublicationStartsFrom)
{
    PublicationCoordinator publisher;
    (void)remap(publisher, 1);
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_EQ(kept.front().root_page_id, 5U);
    EXPECT_EQ(kept.front().root_page_id, publisher.capture()->root_page_id);
}

TEST(PublicationRetainedMapping, APublicationThatOnlyMovesTheRootPageIsAnAnswerOfItsOwn)
{
    PublicationCoordinator publisher;
    (void)remap(publisher, 1);
    // A second page under the same root page.
    ASSERT_TRUE(publish(publisher, {.pages = {{.page_id = 6, .expected = {}, .replacement = leaf(2)}}}).status.ok());
    const auto shared = publisher.capture()->mapping;
    // The tree now starts from page 6; no page changed.
    ASSERT_TRUE(publish(publisher, {.root_page_id = 6}).status.ok());
    const auto current = publisher.capture();
    ASSERT_TRUE(current->mapping.same_root(shared));
    EXPECT_TRUE(current->published.same_root(shared));
    (void)publisher.reclaim();

    // Both starts are named while the mapping they share is held: what the
    // earlier one reaches is kept, which costs space and loses nothing.
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 2U);
    EXPECT_TRUE(kept[0].mapping.same_root(shared));
    EXPECT_EQ(kept[0].root_page_id, 5U);
    EXPECT_TRUE(kept[1].mapping.same_root(shared));
    EXPECT_EQ(kept[1].root_page_id, 6U);
    // The last answer is the current root.
    EXPECT_EQ(kept.back().root_page_id, current->root_page_id);
}

TEST(PublicationRetainedMapping, TheCheckpointViewComesFromThePublicationItWasCutFrom)
{
    PublicationCoordinator publisher;
    const auto             origin = remap(publisher, 1)->mapping.observe();
    auto                   cut    = checkpoint(publisher, CheckpointAction::Capture, 1);
    ASSERT_TRUE(cut.status.ok());
    ASSERT_TRUE(cut.checkpoint_view);
    EXPECT_TRUE(cut.checkpoint_view->published.same_root(origin.lock()));
    ASSERT_TRUE(checkpoint(publisher, CheckpointAction::Commit, 1).status.ok());

    (void)remap(publisher, 2);
    (void)publisher.reclaim();
    EXPECT_TRUE(holds(retained(publisher), cut.checkpoint_view->published));
    cut = {};
    (void)publisher.reclaim();
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(publisher.capture()->mapping));
    EXPECT_TRUE(origin.expired());
}

TEST(PublicationRetainedMapping, AReplacementGenerationIsAPublicationOfItsOwn)
{
    PublicationCoordinator publisher;
    auto                   reader = remap(publisher, 1);

    // The candidate is a copy of a published root, as a split installs it.
    auto candidate        = std::make_shared<TreeRoot>(*reader);
    candidate->generation = reader->generation + 1;
    const std::array<PageReplacement, 1> edits{{{.page_id = 6, .expected = {}, .replacement = leaf(3)}}};
    MappingTable::CopyStats              copied;
    candidate->mapping = candidate->mapping.replace(edits, copied);
    // A replacement brings its own source catalog; the candidate carries none.
    auto empty         = std::make_shared<PublishedSources>(std::shared_ptr<AllocationBudget>{});
    empty->floor       = candidate->coverage;
    candidate->sources = std::move(empty);
    SourceAdmission                                      sources(0, candidate->generation);
    std::shared_ptr<PublicationCoordinator::Replacement> prepared;
    ASSERT_TRUE(
        publisher
            .prepare_replacement({.metadata = {}, .initial = candidate, .source_catalog = sources.catalog()}, &prepared)
            .ok());
    publisher.install_replacement(std::move(prepared));
    candidate.reset();

    const auto current = publisher.capture();
    EXPECT_TRUE(current->published.same_root(current->mapping));
    (void)publisher.reclaim();
    auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 2U);
    EXPECT_TRUE(kept[0].mapping.same_root(reader->mapping));
    EXPECT_TRUE(kept[1].mapping.same_root(current->mapping));
    kept.clear();

    reader.reset();
    kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(current->mapping));
}

TEST(PublicationRetainedMapping, ARootTheCoordinatorStartsWithIsAPublication)
{
    auto initial          = std::make_shared<TreeRoot>();
    initial->root_page_id = 5;
    initial->next_page_id = 6;
    const std::array<PageReplacement, 1> pages{{{.page_id = 5, .expected = {}, .replacement = leaf(1)}}};
    MappingTable::CopyStats              copied;
    initial->mapping = initial->mapping.replace(pages, copied);
    SourceAdmission        sources(0, 1);
    PublicationCoordinator publisher(
        64, 1, {}, std::pmr::get_default_resource(), {},
        PublicationBootstrap{.metadata = {}, .initial = initial, .source_catalog = sources.catalog()});
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 1U);
    EXPECT_TRUE(kept.front().mapping.same_root(publisher.capture()->mapping));
    EXPECT_TRUE(publisher.capture()->published.same_root(initial->mapping));
}

TEST(PublicationRetainedMapping, ManyPublicationsLeaveOnlyTheOnesStillHeld)
{
    PublicationCoordinator publisher;
    auto                   reader = remap(publisher, 1);
    for (uint64_t content = 2; content < 500; ++content) {
        (void)remap(publisher, content);
        (void)publisher.reclaim();
    }
    const auto kept = retained(publisher);
    ASSERT_EQ(kept.size(), 2U);
    EXPECT_TRUE(kept[0].mapping.same_root(reader->mapping));
    EXPECT_TRUE(kept[1].mapping.same_root(publisher.capture()->mapping));
}

TEST(PublicationRetainedMapping, TheRequestStandsAloneAndPublishesNothing)
{
    PublicationCoordinator publisher;
    (void)remap(publisher, 1);
    const auto before = publisher.capture();

    auto request      = std::make_shared<PublicationRequest>();
    request->retained = std::make_shared<RetainedMappings>();
    const auto answer = ask(publisher, request);
    ASSERT_TRUE(answer.status.ok());
    EXPECT_EQ(answer.commit_seq, before->commit_seq);
    EXPECT_EQ(publisher.capture(), before);

    auto mixed                      = std::make_shared<PublicationRequest>();
    mixed->retained                 = std::make_shared<RetainedMappings>();
    mixed->transaction.next_page_id = 99;
    EXPECT_EQ(ask(publisher, mixed).status.code(), Code::kInvalidArgument);
    EXPECT_TRUE(mixed->retained->roots.empty());
    EXPECT_EQ(publisher.capture(), before);
}
} // namespace
} // namespace crowdb::tree
