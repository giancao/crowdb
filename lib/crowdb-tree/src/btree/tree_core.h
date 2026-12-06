// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "btree/flush_operation.h"
#include "btree/page_cache.h"
#include "btree/published_read.h"
#include "crowdb-tree/btree/tree.h"
#include "crowdb-tree/page_store/page_store.h"
#include "runtime/tree_operation_lifetime.h"
#include "runtime/tree_runtime_binding.h"

namespace crowdb::tree
{
struct PageBlockStatsSampler;

namespace checkpoint_detail
{
struct Preparation;
}

namespace detail
{
class PageChunkStore;
} // namespace detail
struct LocalPageStoreState;
class CheckpointPageStore;
class CheckpointOperation;
class ChunkCollectionOperation;
class CollectionRound;
struct CollectionRoundRoots;
class LocalCompactionOperation;
struct LocalCompactionOptions;
class TreeApplyOperation;
struct CoreWriteInput;
struct ExternalValue;
struct ApplyInputOwner;
struct ReadablePageCatalog;
struct CheckpointOptions;
struct SplitGeneration;
struct SplitSourceSession;

struct TreeCoreBootstrap
{
    std::shared_ptr<const TreeRoot>      initial;
    std::shared_ptr<LocalPageStoreState> local;
    std::shared_ptr<CheckpointPageStore> chunk = nullptr;
};

// Borrowed inputs are copied into the operation before async submission.
struct CoreScanOptions
{
    Slice    prefix;
    Slice    start;
    Slice    end;
    Slice    begin;
    size_t   limit              = 0;
    size_t   byte_budget        = 0;
    uint64_t deadline_ms        = 0;
    bool     reverse            = false;
    bool     keys_only          = false;
    bool     include_tombstones = false;
    bool     has_start_bound    = false;
    bool     start_inclusive    = false;
    bool     strict_byte_budget = false;
};

using ScanComplete = std::function<void(Status, ScanPackedBuf, size_t, bool)>;

// Stable owner across immutable publication/source generations. The public
// facade retains it until accepted operations and all page store aliases drain.
class PublishedReadViewContext;

class TreeCore : public std::enable_shared_from_this<TreeCore>
{
    struct State;

  public:
    static Status create(Config config, std::shared_ptr<TreeRuntimeBinding> binding, TreeCoreBootstrap bootstrap,
                         std::shared_ptr<TreeCore> *out, bool async_bootstrap = false);
    static Status open(const Config &config, std::shared_ptr<TreeCore> *out);
    static Status open_local_async(const Config &config, PageStore::RuntimeOpenComplete complete);
    ~TreeCore();
    TreeCore(const TreeCore &)            = delete;
    TreeCore &operator=(const TreeCore &) = delete;

    // Prepare owns only input bytes and credit; arm fences its generation before
    // proposal.
    Status prepare_chunk_collection(std::shared_ptr<ChunkCollectionOperation> *out);
    // One round of the independent collection on a Chunk page store. `mark`
    // runs with the round's roots held; an empty one makes the round only
    // retire, list and release.
    Status prepare_collection_round(detail::InlineFunction<void(const CollectionRoundRoots &, AsyncCompletion)> mark,
                                    std::shared_ptr<CollectionRound>                                           *out);
    Status prepare_apply(size_t count, const detail::InlineFunction<CoreWriteInput(size_t)> &read,
                         detail::BudgetClass category, size_t retained_metadata_bytes,
                         std::shared_ptr<TreeApplyOperation> *out, const ExternalValue *external = nullptr,
                         ApplyInputOwner *owner = nullptr);
    // The caller owns immutable input storage until terminal. Its owner is
    // retained while the bounded replay window awaits its complete grant.
    using ReplayOwnerFactory = detail::InlineFunction<std::shared_ptr<const void>(
        const std::shared_ptr<detail::AllocationReservation> &, ApplyInputOwner **)>;
    Status prepare_replay_adopt(uint64_t slot, size_t count, detail::InlineFunction<CoreWriteInput(size_t)> read,
                                ReplayOwnerFactory retain, size_t retained_metadata_bytes,
                                std::shared_ptr<TreeApplyOperation> *out, const ExternalValue *external = nullptr);
    Status prepare_replay(uint64_t slot, size_t count, detail::InlineFunction<CoreWriteInput(size_t)> read,
                          std::shared_ptr<const void> caller_owner, size_t retained_metadata_bytes,
                          std::shared_ptr<TreeApplyOperation> *out);
    Status apply(uint64_t slot, const Batch &batch);
    Status apply_auto(const Batch &batch);
    Status apply_encoded(uint64_t slot, std::vector<Crowdbtree::encoded_op> operations);
    Status apply_external(uint64_t slot, std::vector<Crowdbtree::external_op> operations);
    Status apply_external_inputs(uint64_t slot, size_t count,
                                 const detail::InlineFunction<CoreWriteInput(size_t)> &read);
    Status complete_noop(uint64_t slot);
    void   force_advance_slot(uint64_t slot) noexcept;
    void   request_gc_floor(uint64_t floor) noexcept;
    [[nodiscard]] uint64_t requested_gc_floor() const noexcept;
    Status                 clear();
    Status                 install_split_overlay(TreeCore &source, uint64_t journal_frontier);
    Status                 clear_split_overlay(TreeCore &source);
    Status                 begin_split_view(uint64_t *generation, uint64_t *journal_frontier);
    Status                 release_split_view(uint64_t generation);
    Status                 publish_split_view(uint64_t generation, uint64_t journal_frontier, TreeCore &destination,
                                              const KeyRange &range);
    Status publish_installed_split_view_async(uint64_t generation, uint64_t journal_frontier, TreeCore &destination,
                                              const KeyRange &range, std::function<void(Status)> complete);
    Status install_portable(std::vector<leaf_entry> entries, uint64_t coverage);
    Status prepare_import_credit(std::shared_ptr<detail::AllocationReservation> *out);
    Status prepare_import_credit(size_t requested, std::shared_ptr<detail::AllocationReservation> *out);
    Status install_readable(std::shared_ptr<const ReadablePageCatalog>            catalog,
                            const std::shared_ptr<detail::AllocationReservation> &credit);
    Status install_readable_async(std::shared_ptr<const ReadablePageCatalog>            catalog,
                                  const std::shared_ptr<detail::AllocationReservation> &credit,
                                  AsyncCompletion                                       complete);
    Status install_native(std::vector<NativeFrame> frames, NativeStreamInfo info);
#ifdef CROWDB_TREE_TEST_UTIL
    void set_before_generation_install_for_tests(std::function<void()> callback);
    void set_flush_handoff_wait_for_tests(std::function<bool(uint64_t, std::function<void()>)> callback);
#endif

    void get_async(Slice key, std::function<void(Status, GetView)> complete);
    void scan_async(CoreScanOptions options, ScanComplete complete);
    using InspectComplete = std::function<void(Status, NativeFrame, uint64_t, uint64_t, uint32_t)>;
    Status inspect_page_async(std::span<const uint32_t> path, uint64_t expected_version, InspectComplete complete);
    Status get(Slice key, GetView *out);
    Status scan(CoreScanOptions options, std::vector<scan_entry> *out, bool *truncated, ScanPackedBuf *packed = nullptr,
                size_t *count = nullptr);

    Status prepare_flush(std::shared_ptr<FlushOperation> *out);
    Status prepare_flush(std::shared_ptr<FlushOperation> *out, std::shared_ptr<TreeOperationLifetime::Ticket> accepted);
    void   flush_async(std::function<void(Status)> complete);
    void   resume_capacity() noexcept;
    Status flush();
    Status prepare_checkpoint(const CheckpointOptions &options, std::shared_ptr<CheckpointOperation> *out);
    Status prepare_checkpoint(const CheckpointOptions &options, std::shared_ptr<CheckpointOperation> *out,
                              std::shared_ptr<TreeOperationLifetime::Ticket> accepted);
    // Runs on the shared runtime; staged completion never advances WAL coverage.
    Status prepare_writeback(std::shared_ptr<CheckpointOperation> *out);
    Status capture_read_only_view(std::shared_ptr<PublishedReadViewContext> *out);
    Status prune_suffix(Slice upper, uint64_t cutover, bool *complete);
    Status acquire_snapshot_window(const std::shared_ptr<AllocationBudget>        &metadata,
                                   std::shared_ptr<TreeOperationLifetime::Ticket> *ticket, AsyncPageStore **page_store);
    Status reserve_snapshot_ids(const TreeRoot &expected, uint64_t count,
                                const std::shared_ptr<detail::AllocationReservation> &metadata);
    Status prepare_compaction(const LocalCompactionOptions &options, std::shared_ptr<LocalCompactionOperation> *out);
    Status compact_sparse_blocks(MergeGcStats *out);
    size_t evict_clean_pages(PageCacheKind kind, size_t max_resident);
    Status evict_clean_pages_async(PageCacheKind kind, size_t max_resident, std::function<void(size_t)> complete);
    [[nodiscard]] uint64_t last_snapshot_pages_written() const noexcept;
    [[nodiscard]] uint64_t snapshot_pages_total() const noexcept;
    Status                 checkpoint(uint64_t *coverage = nullptr, uint64_t *sequence = nullptr);
    void                   checkpoint_async(std::function<void(Status, uint64_t)> complete);

    // This boundary is host-only, never called from an accepted callback.
    // The facade gives up further access after an accepted consuming close.
    // The caller retains the shared runtime and page store release driver.
    [[nodiscard]] bool                                        close_async(AsyncCompletion complete) noexcept;
    void                                                      close_and_drain() noexcept;
    void                                                      close_facade() noexcept;
    [[nodiscard]] bool                                        closed() const noexcept;
    [[nodiscard]] const Config                               &config() const noexcept;
    [[nodiscard]] const std::shared_ptr<TreeRuntimeBinding>  &binding() const noexcept;
    [[nodiscard]] const std::shared_ptr<ApplyDispatcher>     &cpu_progress() const noexcept;
    [[nodiscard]] const std::shared_ptr<SharedPageCache>     &cache() const noexcept;
    [[nodiscard]] const std::shared_ptr<LocalPageStoreState> &local_page_store() const noexcept;
    [[nodiscard]] const std::shared_ptr<CheckpointPageStore> &page_chunk_store() const noexcept;
    [[nodiscard]] uint64_t                                    durable_coverage() const noexcept;
    [[nodiscard]] std::optional<uint64_t>                     oldest_retained_coverage() const noexcept;
    [[nodiscard]] uint64_t                                    snapshot_sequence() const noexcept;
    [[nodiscard]] AsyncPageStore                             *async_page_store() const noexcept;
    [[nodiscard]] PageLoadLimits                              load_limits() const noexcept;
    [[nodiscard]] const PublishedReadLimits                  &read_limits() const noexcept;
    [[nodiscard]] const std::shared_ptr<AllocationBudget>    &accepted_allocations() const noexcept;
    [[nodiscard]] std::shared_ptr<const TreeRoot>             capture() const;
    [[nodiscard]] PublicationCoordinator                     &publisher() const noexcept;
    [[nodiscard]] TreeOperationLifetime                      &operation_lifetime() const noexcept;
    [[nodiscard]] TreeStatsSnapshot                           state_stats() const;
    [[nodiscard]] PageBlockStatsSnapshot                      page_block_stats() const noexcept;
    [[nodiscard]] PageBlockStatsSampler                       page_block_sampler() const noexcept;
    [[nodiscard]] uint64_t                                    contiguous_slot() const noexcept;
    [[nodiscard]] uint64_t                                    max_seen_slot() const noexcept;
    [[nodiscard]] size_t                                      memtable_count() const;
    [[nodiscard]] SourceMemoryStats                           source_stats() const;
    [[nodiscard]] std::array<ResourceUsage, 7>                admission_resource_usage() const noexcept;
    [[nodiscard]] size_t                                      frozen_table_count() const;
    Status                                                    enable_work_histogram(uint32_t stage);

  private:
    Status prepare_checkpoint_state(const CheckpointOptions                         &options,
                                    std::shared_ptr<TreeOperationLifetime::Ticket>   accepted,
                                    std::shared_ptr<checkpoint_detail::Preparation> *out);
    Status prepare_capacity_flush(FlushPreparationOptions                       *out,
                                  std::shared_ptr<TreeOperationLifetime::Ticket> accepted);
    void   get_impl(Slice key, std::function<void(Status, GetView)> complete, bool dispatch);
    void   scan_impl(CoreScanOptions options, ScanComplete complete, bool dispatch);
    friend class detail::PageChunkStore;
    static Status open_chunk(const Config &config, std::shared_ptr<TreeCore> *out);
    static Status open_chunk_async(const Config &config, PageStore::RuntimeOpenComplete complete);
    friend class TreeApplyOperation;
    friend class TreeGenerationLease;
    friend class PreparedSplitOverlay;
    // Candidate already owns a fully validated immutable graph. Null creates
    // a new empty generation. All failures precede old-source closure.
    Status install_generation(std::shared_ptr<const TreeRoot> candidate, const SplitGeneration *split = nullptr);
    Status prepare_readable(std::shared_ptr<const ReadablePageCatalog>            catalog,
                            const std::shared_ptr<detail::AllocationReservation> &credit,
                            std::shared_ptr<const TreeRoot>                      *out);
    Status capture_read_only_view(std::shared_ptr<const TreeRoot> view, std::shared_ptr<PublishedReadViewContext> *out);
    Status install_split_baseline(const SplitSourceSession &session, uint64_t identity, uint64_t end);
    // Caller holds both split gates and the source ingress.
    Status install_split_overlay_guarded(TreeCore &source, uint64_t journal_frontier);
    explicit TreeCore(detail::ReservedUnique<State> state);
    detail::ReservedUnique<State> state_;
};
} // namespace crowdb::tree
