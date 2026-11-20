// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once

#include "chunk_purpose.h"
#include "crowdb-protocol/frame.h"

namespace crowdb::tree::detail
{

inline constexpr uint32_t kMaxChunkPackBytes = 256U * 1024U * 1024U;

[[nodiscard]] inline crowdb::protocol::FrameType chunk_page_frame_type(PagePurpose purpose)
{
    return purpose == PagePurpose::kPageIndex ? crowdb::protocol::FrameType::PageIndex
                                              : crowdb::protocol::FrameType::BtreePage;
}

// Bytes a pack member occupies on its chunk. A BtreePage member is the page's
// own write frames; other members are wrapped in write frames here.
[[nodiscard]] inline size_t chunk_framed_length(size_t logical, PagePurpose purpose)
{
    return purpose == PagePurpose::kBtreePage ? logical : crowdb::protocol::framed_physical_length(logical);
}

// Upper bound for either purpose.
[[nodiscard]] inline size_t chunk_framed_bound(size_t logical)
{
    return crowdb::protocol::framed_physical_length(logical);
}

} // namespace crowdb::tree::detail
