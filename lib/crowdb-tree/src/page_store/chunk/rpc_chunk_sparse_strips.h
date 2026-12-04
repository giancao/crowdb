// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "chunkdb_generated.h"
#include "sparse_page_strips.h"

namespace crowdb::tree::detail
{
void observe_sparse_page_strips(SparsePageStrips &candidates, ChunkId id, const crowdb::chunkdb::proto::FBChunk *chunk,
                                std::span<const crowdb::chunkdb::proto::FBChunkRange> cleared,
                                uint64_t                                              now_ms) noexcept;
}
