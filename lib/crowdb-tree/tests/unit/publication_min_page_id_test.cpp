// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// The lower bound a root keeps of the PIDs reachable from it: carried and
// lowered by publications, never raised while a page stays mapped.
#include "crowdb-tree/maptable/page_types.h"
#include "snapshot_publication_test_support.h"

namespace crowdb::tree
{
namespace
{
using namespace test_snapshot_publication;

TEST(PublicationMinPageId, IsCarriedAcrossPublicationsAndResetOnlyByAnEmptyMapping)
{
    PublicationCoordinator publisher;
    EXPECT_EQ(publisher.capture()->min_page_id, kInvalidPageId);

    // Raising the PID authority maps nothing.
    ASSERT_TRUE(publish(publisher, {.expected_next_page_id = 0, .next_page_id = 5}).status.ok());
    EXPECT_EQ(publisher.capture()->min_page_id, kInvalidPageId);

    // The first pages take their PIDs at or above the authority of the root
    // they are published on; that authority bounds them and their frames.
    auto five  = leaf(1);
    auto seven = leaf(2);
    ASSERT_TRUE(publish(publisher,
                        {
                            .pages        = {{.page_id = 5, .replacement = five}, {.page_id = 7, .replacement = seven}},
                            .root_page_id = 5
    })
                    .status.ok());
    const auto first = publisher.capture();
    EXPECT_EQ(first->min_page_id, 5U);

    // Removing the lowest mapped page does not raise the bound: a page that
    // stays mapped may still depend on a frame written under the removed PID.
    ASSERT_TRUE(publish(publisher, {.pages = {{.page_id = 5, .expected = five, .replacement = {}}}, .root_page_id = 7})
                    .status.ok());
    EXPECT_EQ(publisher.capture()->min_page_id, 5U);

    // Replacing a page and adding a higher one carries it.
    auto replaced = leaf(3);
    auto eight    = leaf(4);
    ASSERT_TRUE(publish(publisher,
                        {
                            .pages = {{.page_id = 7, .expected = seven, .replacement = replaced},
                                      {.page_id = 8, .replacement = eight}}
    })
                    .status.ok());
    EXPECT_EQ(publisher.capture()->min_page_id, 5U);
    // A root captured earlier keeps the value it was published with.
    EXPECT_EQ(first->min_page_id, 5U);

    // A root that maps no page reaches nothing.
    ASSERT_TRUE(publish(publisher,
                        {
                            .pages        = {{.page_id = 7, .expected = replaced, .replacement = {}},
                                             {.page_id = 8, .expected = eight, .replacement = {}}},
                            .root_page_id = UINT64_MAX
    })
                    .status.ok());
    EXPECT_EQ(publisher.capture()->min_page_id, kInvalidPageId);

    // Pages published on the empty root are bounded by its PID authority, not
    // by the lowest page installed: an overflow frame of the same publication
    // may sit between the two.
    auto twelve = leaf(5);
    ASSERT_TRUE(
        publish(publisher, {.pages = {{.page_id = 12, .replacement = twelve}}, .root_page_id = 12}).status.ok());
    EXPECT_EQ(publisher.capture()->min_page_id, 9U);
}

TEST(PublicationMinPageId, ACheckpointCaptureCarriesTheValueOfItsRoot)
{
    PublicationCoordinator publisher;
    ASSERT_TRUE(publish(publisher, {.expected_next_page_id = 0, .next_page_id = 3}).status.ok());
    auto page = leaf(1);
    ASSERT_TRUE(publish(publisher, {.pages = {{.page_id = 3, .replacement = page}}, .root_page_id = 3}).status.ok());
    auto captured = checkpoint(publisher, CheckpointAction::Capture, 1);
    ASSERT_TRUE(captured.status.ok());
    EXPECT_EQ(captured.checkpoint_view->min_page_id, 3U);
    EXPECT_EQ(publisher.capture()->min_page_id, 3U);
}
} // namespace
} // namespace crowdb::tree
