// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "crowdb-tree/chunk_stage_async_c_api.h"

#ifdef __cplusplus
extern "C" {
#endif

// The most generations one list_generations call may ask for.
enum { CT_ROOT_GENERATION_LIST_MAX = 256 };

typedef void (*ct_catalog_count_complete)(void *, ct_status, uint64_t);

// Root retention of one Tree on the host's catalog. The host decides which
// committed roots it keeps; these entries let a collection ask it to retire
// the ones its policy lets go and then learn which ones remain.
struct ct_root_catalog_retention_async_callbacks
{
    uint32_t version;
    uint32_t struct_bytes;
    // Retires roots below the generation as far as the host's retention
    // policy, pins and authority allow, and completes with how many went. A
    // retired root can no longer be opened, pinned or listed; the host keeps
    // its manifest and what it references until forget_roots.
    ct_status (*reclaim_before)(void *, uint64_t, uint64_t, ct_catalog_count_complete, void *);
    // Lists the generations whose root the host still retains, pinned ones
    // included, in ascending order: those above the third argument (zero
    // starts from the oldest), at most as many as the fourth. Fewer than
    // asked for means the list ended. The blob is the generations as
    // consecutive little-endian 64-bit values; an empty list has no blob.
    // Blob ownership follows ct_root_catalog_callbacks::free_blob.
    ct_status (*list_generations)(void *, uint64_t, uint64_t, uint32_t, ct_catalog_blob_complete, void *);
    // Pins the generation in the fifth argument under the identity in the
    // third and fourth: the host keeps that generation and every later one
    // until the same identity is unpinned. One identity pins one generation.
    ct_status (*pin_generation)(void *, uint64_t, uint64_t, uint64_t, uint64_t, ct_catalog_status_complete, void *);
    ct_status (*unpin_generation)(void *, uint64_t, uint64_t, uint64_t, ct_catalog_status_complete, void *);
    // Reports the roots that are retired and not forgotten: the generations
    // from the first value up to, not including, the second. The blob is the
    // two values, little-endian 64-bit each; equal values mean there is none.
    ct_status (*retired_roots)(void *, uint64_t, ct_catalog_blob_complete, void *);
    // Loads the manifest of the generation in the third argument for the
    // one who clears what a retired root leaves behind: any root that is
    // not forgotten, retired or kept. No blob means there is no such root.
    ct_status (*load_retiring_root)(void *, uint64_t, uint64_t, ct_catalog_blob_complete, void *);
    // Forgets the retired roots below the generation: deletes their
    // manifests and releases what they referenced. Completes with the
    // generation below which no retired root is left; it is lower than
    // asked when one call cannot carry everything, and the caller repeats.
    ct_status (*forget_roots)(void *, uint64_t, uint64_t, ct_catalog_count_complete, void *);
};

// Initialization only, before exposing this catalog to a Tree. OK transfers
// completion context to each submitted callback; rejection never calls it.
ct_status ct_callback_root_catalog_set_retention_async_v1(ct_root_catalog *,
                                                          const ct_root_catalog_retention_async_callbacks *);

// The generations are valid only for the duration of the call.
typedef void (*ct_catalog_generations_complete)(void *, ct_status, const uint64_t *, size_t);

// Run the retention entries of a catalog from the host side. OK transfers the
// completion context to the callback, which runs exactly once; a rejected
// submission never calls it.
ct_status ct_root_catalog_reclaim_before_async_v1(ct_root_catalog *, uint64_t, uint64_t, ct_catalog_count_complete,
                                                  void *);
ct_status ct_root_catalog_list_generations_async_v1(ct_root_catalog *, uint64_t, uint64_t, uint32_t,
                                                    ct_catalog_generations_complete, void *);

// The start of a collection round as the Tree runs it: retire below the
// third argument, list what the host keeps and pin the oldest of it under
// the identity in the fourth and fifth. The completion receives how many
// roots were retired, the generations kept (valid only during the call) and
// whether the pin was taken. The second entry releases that pin.
typedef void (*ct_catalog_round_complete)(void *, ct_status, uint64_t, const uint64_t *, size_t, uint8_t);
ct_status ct_root_catalog_retain_roots_async_v1(ct_root_catalog *, uint64_t, uint64_t, uint64_t, uint64_t,
                                                ct_catalog_round_complete, void *);
ct_status ct_root_catalog_release_roots_async_v1(ct_root_catalog *, uint64_t, uint64_t, uint64_t,
                                                 ct_catalog_status_complete, void *);

#ifdef __cplusplus
}
#endif
