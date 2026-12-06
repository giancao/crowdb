// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// The persistent roots a collection starts a round with.

#pragma once

#include "chunk_root_catalog.h"

#include <cstdint>
#include <memory>
#include <vector>

namespace crowdb::tree::detail
{
// One identity under which a round pins the oldest root it will read.
struct ChunkRoundPin
{
    uint64_t high = 0;
    uint64_t low  = 0;
};

struct ChunkRetainedRoots
{
    // Roots the host let go when the round asked.
    uint64_t retired = 0;
    // The generations it still keeps, ascending.
    std::vector<uint64_t> generations;
    // The oldest listed generation is pinned under the round's identity, so
    // nothing listed is retired while the round reads it. Release it with
    // submit_release_chunk_roots when the round ends.
    bool pinned = false;
};

// Starts a round on a Chunk page store: releases what an earlier round may
// have left pinned under the same identity, asks the host to retire the roots
// below `current` that its policy lets go, lists the ones it still keeps and
// pins the oldest of them. `page` is how many generations one list call asks
// for. A generation retired between the list and the pin is found missing
// when the round reads its manifest and counts as retired.
void submit_retain_chunk_roots(std::shared_ptr<RootCatalog> catalog, uint64_t tree, uint64_t current, ChunkRoundPin pin,
                               ChunkRetainedRoots *out, AsyncCompletion completion,
                               uint32_t page = CT_ROOT_GENERATION_LIST_MAX);

// Ends the round: releases the pin taken above.
void submit_release_chunk_roots(const std::shared_ptr<RootCatalog> &catalog, uint64_t tree, ChunkRoundPin pin,
                                AsyncCompletion completion);
} // namespace crowdb::tree::detail
