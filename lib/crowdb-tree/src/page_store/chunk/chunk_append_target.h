// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "chunk_transport.h"
#include "crowdb-common/atomic_shared_ptr.h"

#include <array>
#include <span>

namespace crowdb::tree::detail
{
// Strips are asked for in steps of the default strip size.
inline constexpr uint64_t kChunkAppendStepBytes = 1024U * 1024U;

// Where one batch of a write pipe goes: behind the previous batch in the
// pipe's open chunk, or at the start of a new chunk.
struct ChunkAppendPlace
{
    ChunkId  chunk;
    uint64_t base = 0;
    // Nonzero for a new chunk: the capacity it is allocated with.
    uint64_t allocate = 0;
    // Nonzero when the open chunk needs more strips first; `fence_from` is
    // where the strips it already had end.
    uint64_t grow       = 0;
    uint64_t fence_from = 0;
};

// The chunks one writer incarnation keeps open: one per write pipe and
// purpose. Pages are appended to an open chunk batch after batch; it gets
// more strips when a batch does not fit, and a new chunk replaces it when it
// reaches the chunk capacity or a batch into it fails. A new incarnation
// starts with none, so it never continues a chunk of its predecessor.
//
// A pipe runs one batch at a time and is the only one to move its targets on.
// A root commit and a close read them from other threads to bring ChunkDB's
// record of each chunk up to what was written; snapshots are replaced by
// compare-and-swap.
//
// A replaced chunk gets no more writes. It stays listed until it is sealed:
// a root may list pages in it, and no root is published above a cursor
// ChunkDB did not persist.
class ChunkAppendTargets
{
  public:
    static constexpr size_t kPipes = 2;

    struct Open
    {
        ChunkId  chunk;
        uint64_t capacity  = 0; // bytes of strips asked for so far
        uint64_t written   = 0; // every mirror holds the bytes below it
        uint64_t confirmed = 0; // ChunkDB's cursor as this writer last saw it
        // A batch into the chunk failed: nothing more goes behind it.
        bool broken = false;
        // A newer chunk took its place; it waits to be sealed.
        bool replaced = false;
    };

    // Which chunks a listing gives.
    enum class Pending : uint8_t {
        kUnconfirmed, // those whose cursor is behind what was written
        kReplaced,    // those a newer chunk replaced
        kAll,         // every chunk listed here, for a close
    };

    // Chooses where the batch of `bytes` goes. `fresh` names the chunk to
    // create if the open one cannot take it.
    [[nodiscard]] ChunkAppendPlace place(size_t pipe, PagePurpose purpose, uint64_t bytes, ChunkId fresh,
                                         uint64_t max_chunk_bytes) const;
    // The batch is on every mirror.
    void written(size_t pipe, PagePurpose purpose, const ChunkAppendPlace &place, uint64_t bytes);
    // The batch failed or its outcome is unknown.
    void failed(size_t pipe, PagePurpose purpose, const ChunkAppendPlace &place);
    // ChunkDB's cursor of `chunk` now stands at `cursor`.
    void confirmed(ChunkId chunk, uint64_t cursor);
    // `chunk` was sealed or deleted: it is listed no more.
    void closed(ChunkId chunk);
    // Fills `out` with the chunks `which` asks for and returns how many it
    // wrote; there may be more.
    size_t pending(Pending which, std::span<Open> out) const;

  private:
    using Slot                     = common::AtomicSharedPtr<const Open>;
    static constexpr size_t kSlots = kPipes * 2;

    // Replaced chunks, newest first.
    struct Replaced
    {
        Open                            chunk;
        std::shared_ptr<const Replaced> next;
    };

    [[nodiscard]] static size_t slot(size_t pipe, PagePurpose purpose) noexcept
    {
        return (pipe * 2) + (purpose == PagePurpose::kPageIndex ? 1U : 0U);
    }

    // Moves a slot on to `next`; the chunk it held joins the replaced ones.
    void install(Slot &target, const ChunkAppendPlace &place, Open next);
    // Rebuilds the replaced list: `edit` changes an entry and tells whether
    // it stays.
    template <class Edit> void edit_replaced(ChunkId chunk, Edit edit);

    std::array<Slot, kSlots>                open_;
    common::AtomicSharedPtr<const Replaced> replaced_;
};
} // namespace crowdb::tree::detail
