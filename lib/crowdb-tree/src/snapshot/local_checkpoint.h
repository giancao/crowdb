// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "crowdb-tree/maptable/mapping_persist.h"
#include "page_store/local/extent_ledger.h"
#include "snapshot/captured_write.h"
#include "snapshot/root_catalog.h"

#include <algorithm>

namespace crowdb::tree
{
struct CheckpointMetadata
{
    using Segment = std::pair<DirEntry, ProtectedExtent>;

    explicit CheckpointMetadata(const std::shared_ptr<AllocationBudget> &budget)
        : extents(detail::ReservationAllocator<ProtectedExtent>(budget)),
          segments(detail::ReservationAllocator<Segment>(budget))
    {
    }

    bool retire_step() noexcept
    {
        for (size_t i = 0; i < 64; ++i) {
            if (!segments.empty()) {
                segments.pop_back();
            }
            else if (!extents.empty()) {
                extents.pop_back();
            }
            else {
                return true;
            }
        }
        return segments.empty() && extents.empty();
    }

    detail::ReservedVector<ProtectedExtent> extents;
    detail::ReservedVector<Segment>         segments;
};

// Extent owners of a retained root that recovery protected without opening.
// A mapping segment whose directory entry equals a newer recovered root's
// shares that root's protection instead of reading the image again.
struct RetainedRootExtents
{
    using Segment = std::pair<DirEntry, std::shared_ptr<const void>>;

    struct SegmentPages
    {
        explicit SegmentPages(const std::shared_ptr<AllocationBudget> &budget)
            : pages(detail::ReservationAllocator<std::shared_ptr<const void>>(budget))
        {
        }

        bool retire_step() noexcept
        {
            for (size_t i = 0; i < 64 && !pages.empty(); ++i) {
                pages.pop_back();
            }
            return pages.empty();
        }

        std::shared_ptr<const void>                         image;
        detail::ReservedVector<std::shared_ptr<const void>> pages;
    };

    explicit RetainedRootExtents(const std::shared_ptr<AllocationBudget> &budget)
        : segments(detail::ReservationAllocator<Segment>(budget))
    {
    }

    bool retire_step() noexcept
    {
        for (size_t i = 0; i < 64 && !segments.empty(); ++i) {
            segments.pop_back();
        }
        return segments.empty();
    }

    std::shared_ptr<const void>     directory;
    detail::ReservedVector<Segment> segments;
};

// One retained persistent root and the protection of everything it refers
// to. `pages` and `metadata` describe a root this process opened or wrote;
// `retained` protects a root that recovery kept without validating its pages.
struct ProtectedCheckpoint
{
    explicit ProtectedCheckpoint(const std::shared_ptr<AllocationBudget> &budget)
        : metadata(detail::reserved_shared<CheckpointMetadata>(budget, budget))
    {
    }

    bool retire_step() noexcept
    {
        return true;
    }

    [[nodiscard]] static size_t allocation_bound() noexcept;

    snapshot::RootRecord                        root;
    std::shared_ptr<const CapturedDurablePages> pages;
    std::shared_ptr<CheckpointMetadata>         metadata;
    std::shared_ptr<const RetainedRootExtents>  retained;
    ProtectedExtent                             summaries;
};

// The roots listed by one root catalog, oldest first, with the catalog's own
// extent. Immutable once its commit record is written.
struct LocalRootSet
{
    using Roots = detail::ReservedVector<std::shared_ptr<const ProtectedCheckpoint>>;

    explicit LocalRootSet(const std::shared_ptr<AllocationBudget> &budget)
        : roots(detail::ReservationAllocator<std::shared_ptr<const ProtectedCheckpoint>>(budget))
    {
    }

    bool retire_step() noexcept
    {
        for (size_t i = 0; i < 64 && !roots.empty(); ++i) {
            roots.pop_back();
        }
        return roots.empty();
    }

    uint64_t        commit_seq = 0;
    ProtectedExtent catalog;
    uint32_t        catalog_len = 0;
    uint32_t        catalog_crc = 0;
    Roots           roots;
};

// A root older than the newest `min_retained_roots` is retired by a commit
// once its age exceeds `root_retention_duration_ms`. A duration of zero
// leaves the count as the only condition.
struct RootRetentionPolicy
{
    uint32_t min_retained_roots         = 3;
    uint64_t root_retention_duration_ms = 3'600'000;

    // Number of oldest roots of `roots` (ascending sequence) a commit at
    // `now_ms` retires. A commit time in the future counts as age zero.
    template <class Roots> [[nodiscard]] size_t retired(const Roots &roots, uint64_t now_ms) const noexcept
    {
        const size_t keep  = std::max<size_t>(min_retained_roots, 1);
        size_t       count = 0;
        while (roots.size() - count > keep) {
            const auto committed = roots[count]->root.commit_time_ms;
            const auto age       = now_ms > committed ? now_ms - committed : 0;
            if (root_retention_duration_ms != 0 && age <= root_retention_duration_ms) {
                break;
            }
            ++count;
        }
        return count;
    }
};

class LocalCheckpointOperation;

// One registry per local allocation domain, retained for the domain lifetime.
// It pins the roots of the current root catalog and, until the next commit
// overwrites the other commit record, the catalog and roots that record still
// names. An uncertain commit record write additionally pins its candidate and
// prevents another commit until recovery reconstructs a new registry from
// durable storage.
class LocalCheckpointRegistry
{
  public:
    static Status create(std::shared_ptr<ExtentLedger> ledger, std::shared_ptr<AllocationBudget> metadata,
                         RootRetentionPolicy policy, std::shared_ptr<const LocalRootSet> current,
                         std::shared_ptr<const LocalRootSet> previous, std::shared_ptr<LocalCheckpointRegistry> *out);

    [[nodiscard]] uint64_t durable_coverage() const noexcept
    {
        return coverage_.load(std::memory_order_acquire);
    }

    // Lowest coverage a manual recovery may select from the current catalog.
    // The host retains replay input from this slot onward.
    [[nodiscard]] uint64_t oldest_retained_coverage() const noexcept
    {
        return oldest_coverage_.load(std::memory_order_acquire);
    }

    // Sequence of the newest persistent root.
    [[nodiscard]] uint64_t snapshot_sequence() const noexcept
    {
        return sequence_.load(std::memory_order_acquire);
    }

    [[nodiscard]] uint64_t retained_roots() const noexcept
    {
        return root_count_.load(std::memory_order_acquire);
    }

    // An online inspection pins one published catalog and its extents while
    // checkpoints continue publishing and retiring other roots.
    [[nodiscard]] std::shared_ptr<const LocalRootSet> pin_roots() const noexcept
    {
        return current_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool needs_recovery() const noexcept
    {
        return uncertain_.load(std::memory_order_acquire);
    }

    // The previous commit record still pins extents of a root that the
    // current catalog retired; one more commit releases them.
    [[nodiscard]] bool needs_root_retirement() const noexcept
    {
        return retired_pinned_.load(std::memory_order_acquire);
    }

    [[nodiscard]] const RootRetentionPolicy &policy() const noexcept
    {
        return policy_;
    }

  private:
    friend class LocalCheckpointOperation;
    LocalCheckpointRegistry() = default;
    Status begin(uint64_t coverage, uint64_t generation, uint64_t *sequence) noexcept;
    void   touched(std::shared_ptr<const LocalRootSet> candidate) noexcept;
    void   finish(std::shared_ptr<const LocalRootSet> candidate, bool committed) noexcept;
    void   publish() noexcept;

    [[nodiscard]] std::shared_ptr<const ProtectedCheckpoint> latest() const noexcept
    {
        const auto current = pin_roots();
        return current && !current->roots.empty() ? current->roots.back() : nullptr;
    }

    std::shared_ptr<ExtentLedger>                    ledger_;
    RootRetentionPolicy                              policy_;
    std::atomic<std::shared_ptr<const LocalRootSet>> current_;
    std::shared_ptr<const LocalRootSet>              previous_;
    std::shared_ptr<const LocalRootSet>              candidate_;
    std::atomic<bool>                                busy_{false};
    std::atomic<bool>                                uncertain_{false};
    std::atomic<bool>                                retired_pinned_{false};
    std::atomic<uint64_t>                            coverage_{0};
    std::atomic<uint64_t>                            oldest_coverage_{0};
    std::atomic<uint64_t>                            sequence_{0};
    std::atomic<uint64_t>                            root_count_{0};
    uint64_t                                         commit_sequence_ = 0;
    uint64_t                                         generation_      = 0;
};

struct LocalCheckpointLimits
{
    size_t             max_segments = 1U << 16;
    PageBlockExclusion exclusion{};
    // Commit even when the root is unchanged, so that roots the previous
    // commit retired stop being pinned by the other commit record.
    bool retire_previous_roots = false;
    // Explicit offline selection has already validated the root and protected
    // both commit slots. Publish the selected prefix without retiring more roots.
    bool publish_selected_root = false;
    // Wall clock of this commit in milliseconds; zero reads the system clock.
    uint64_t commit_time_ms = 0;
};

struct LocalCheckpointResult
{
    Status                                     status;
    std::shared_ptr<const ProtectedCheckpoint> checkpoint;
};

// Writes changed mapping segments, the directory and a new root catalog
// through one aligned metadata window. Their barrier precedes the commit
// record, and durable coverage advances only after the commit record's
// barrier. Cancellation after touching the commit record completes that
// barrier and reports the actual commit outcome.
class LocalCheckpointOperation
{
    struct State;

  public:
    static Status create(std::shared_ptr<const CapturedDurablePages> pages,
                         std::shared_ptr<LocalCheckpointRegistry> registry, std::shared_ptr<AsyncPageStore> store,
                         std::shared_ptr<detail::FlushRuntime>       runtime,
                         std::shared_ptr<detail::FlushRuntime::Lane> lane, LocalCheckpointLimits limits,
                         PageLoadBudget budget, std::shared_ptr<LocalCheckpointOperation> *out);
    [[nodiscard]] static std::optional<size_t> allocation_bound(size_t segments, uint32_t iu) noexcept;
    [[nodiscard]] detail::CallbackSender       sender() noexcept;
    [[nodiscard]] const LocalCheckpointResult &result() const noexcept;
    void                                       request_stop() noexcept;

  private:
    explicit LocalCheckpointOperation(std::shared_ptr<State> state) : state_(std::move(state))
    {
    }

    static void            submit(void *source, detail::CallbackComplete complete, void *context);
    std::shared_ptr<State> state_;
};
} // namespace crowdb::tree
