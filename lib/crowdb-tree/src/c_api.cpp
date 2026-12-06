// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// C ABI implementation.
//
// Wraps the C++ engine behind opaque handles and an exception-free surface.
// A ct_tree owns its PageStore + Crowdbtree so ct_close frees the whole bundle
// (the epoch manager now lives inside Crowdbtree). Owned buffers are allocated
// with malloc so the Rust side can
// hand them back to ct_free_buf regardless of allocator details.
#include "crowdb-tree/c_api.h"

#include "btree/tree_core_access.h"
#include "btree/tree_options.h"
#include "c_api_future_internal.h"
#include "c_api_internal.h"
#include "crowdb-common/log.h"
#include "crowdb-tree/btree/cell.h"
#include "crowdb-tree/btree/range_rebuild.h"
#include "crowdb-tree/crowdb-tree.h"
#include "crowdb-tree/page_store/async_page_store.h"
#include "crowdb-tree/page_store/page_disk_store.h"
#include "crowdb-tree/page_store/page_store.h"
#include "crowdb-tree/page_store/page_store_release_service.h"
#include "crowdb-tree/page_store_release_c_api.h"
#include "crowdb-tree/snapshot/snapshot_io.h"
#include "runtime/tree_runtime_c_api.h"
#include "runtime/tree_tuning_c_api.h"
#include "snapshot/local_root_request.h"
#include "snapshot/published_snapshot_view.h"
#ifdef CROWDB_HAVE_LIBURING
#    include "crowdb-common/diskio_uring.h"
#    include "host_completion.h"
#endif

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#ifdef __linux__
#    include <sys/eventfd.h>
#    include <unistd.h>
#endif

using namespace crowdb::tree;

namespace
{

ct_status to_status(const Status &s)
{
    return static_cast<ct_status>(s.code());
}

ct_buf make_buf(const void *data, size_t len)
{
    ct_buf b;
    b.len  = len;
    b.data = nullptr;
    if (len > 0) {
        b.data = static_cast<uint8_t *>(std::malloc(len));
        if (b.data != nullptr) {
            std::memcpy(b.data, data, len);
        }
    }
    return b;
}

// Unlike make_buf(), does not malloc/copy -- `data` is returned as-is (design
// §5's zero-copy fast path). Only for a ct_buf whose
// page block memory the caller separately keeps alive for at least as long as the
// buffer is in use (ct_future_poll's kGet case: the ct_future_impl's own
// GetView allocation owner). The caller must NOT pass this to ct_free_buf.
ct_buf make_borrowed_buf(const void *data, size_t len)
{
    ct_buf b;
    b.len  = len;
    b.data = len > 0 ? const_cast<uint8_t *>(static_cast<const uint8_t *>(data)) : nullptr;
    return b;
}

// Count entries in a packed scan buffer (wire format:
// [u32 klen][key][u64 slot][u8 tombstone][u32 vlen][value] per entry).
size_t count_packed_entries(const uint8_t *data, size_t len)
{
    size_t pos   = 0;
    size_t count = 0;
    while (pos + 4 <= len) {
        uint32_t klen = 0;
        for (int i = 0; i < 4; ++i) {
            klen |= static_cast<uint32_t>(data[pos + i]) << (8 * i);
        }
        pos += 4 + klen + 8 + 1;
        if (pos + 4 > len) {
            break;
        }
        uint32_t vlen = 0;
        for (int i = 0; i < 4; ++i) {
            vlen |= static_cast<uint32_t>(data[pos + i]) << (8 * i);
        }
        pos += 4 + vlen;
        ++count;
    }
    return count;
}

// Bounds-checked unpack helpers for ct_apply_batch's input buffer. Return
// false (leaving *v unset) if the read would run past `len`.
bool read_u32(const uint8_t *buf, size_t len, size_t *pos, uint32_t *v)
{
    if (*pos + 4 > len) {
        return false;
    }
    *v = 0;
    for (int i = 0; i < 4; ++i) {
        *v |= static_cast<uint32_t>(buf[*pos + static_cast<size_t>(i)]) << (8 * i);
    }
    *pos += 4;
    return true;
}

} // namespace

// ── Handle structs ────────────────────────────────────────────────

struct CompletionSignal
{
    CompletionSignal()
    {
#ifdef __linux__
        fd = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
#endif
    }

    ~CompletionSignal()
    {
#ifdef __linux__
        if (fd >= 0) {
            ::close(fd);
        }
#endif
    }

    void notify() const
    {
#ifdef __linux__
        if (fd >= 0) {
            uint64_t one = 1;
            ssize_t  n;
            do {
                n = ::write(fd, &one, sizeof(one));
            } while (n < 0 && errno == EINTR);
        }
#endif
    }

    int fd = -1;
};

struct ct_tree
{
    // Read-only views can share the page store bundle independently of Tree.
    std::shared_ptr<PageStoreBundle>  store_bundle;
    std::shared_ptr<CompletionSignal> completion = std::make_shared<CompletionSignal>();
    std::unique_ptr<Crowdbtree>       tree;
    void (*close_complete)(void *, ct_status) = nullptr;
    void *close_context                       = nullptr;
};

namespace
{
using OpenCallback = void (*)(void *, ct_status, ct_tree *);

struct AsyncOpen : std::enable_shared_from_this<AsyncOpen>
{
    Status start(Config &options)
    {
        auto status = configure_tree_options(&options);
        if (!status.ok()) {
            return status;
        }
        auto factory = options.page_store->runtime_async_factory();
        if (factory == nullptr) {
            factory = &TreeCore::open_local_async;
        }
        return factory(options, [open = shared_from_this()](Status terminal, std::shared_ptr<TreeCore> core) noexcept {
            open->opened(std::move(terminal), core);
        });
    }

    void opened(Status status, const std::shared_ptr<TreeCore> &core) noexcept
    {
        try {
            if (status.ok()) {
                TreeCoreAccess::finish_open(core, &handle->tree);
            }
        }
        catch (const std::bad_alloc &) {
            status = Status::resource_exhausted();
        }
        catch (...) {
            status = Status::internal_error();
        }
        if (status.ok()) {
            complete(context, 0, handle.release());
            return;
        }
        failure = to_status(status);
        if (!core) {
            handle.reset();
            complete(context, failure, nullptr);
            return;
        }
        // Facade/metrics allocation failed after the core was constructed.
        // The core has no other closer until a successful delivery.
        closing = core;
        const auto accepted =
            core->close_async({.context = this, .complete_fn = &AsyncOpen::closed, .owner = weak_from_this().lock()});
        if (!accepted) {
            std::terminate();
        }
    }

    static void closed(void *argument, Status /*closed*/) noexcept
    {
        auto &open = *static_cast<AsyncOpen *>(argument);
        open.handle.reset();
        open.closing.reset();
        open.complete(open.context, open.failure, nullptr);
    }

    std::unique_ptr<ct_tree>  handle;
    std::shared_ptr<TreeCore> closing;
    OpenCallback              complete = nullptr;
    void                     *context  = nullptr;
    ct_status                 failure  = 0;
};

struct BlockOpenInput
{
    const char *const *names;
    size_t             count;
    void (*wake)(void *);
    void (*drop)(void *);
    void                           *context;
    ct_page_store_release_service **release;
};

#ifdef CROWDB_HAVE_LIBURING
struct AsyncBlockOpen : AsyncOpen
{
    static void files_opened(void *context, Status status) noexcept
    {
        auto &open = *static_cast<AsyncBlockOpen *>(context);
        if (status.ok()) {
            try {
                auto &store_bundle = *open.handle->store_bundle;
                auto *store        = static_cast<PageDiskStore *>(store_bundle.store.get());
                for (int fd : store->all_extent_fds()) {
                    store_bundle.uring->register_fd(fd);
                }
                status = open.start(open.options);
            }
            catch (const std::bad_alloc &) {
                status = Status::resource_exhausted();
            }
            catch (...) {
                status = Status::internal_error();
            }
        }
        if (!status.ok()) {
            open.opened(std::move(status), nullptr);
        }
    }

    Config options;
};
#endif
} // namespace

static std::shared_ptr<ct_future_impl> make_tree_future(ct_tree *tree)
{
    auto *core = TreeCoreAccess::get(*tree->tree);
    return make_ct_future(core != nullptr ? core->binding()->lifecycle_budget() : nullptr);
}

struct ct_uring
{
#ifdef CROWDB_HAVE_LIBURING
    std::unique_ptr<crowdb::common::DiskIOUring> engine;
#endif
};

// ── ct_future: opaque completion handle for the ct_*_async calls ──
//
// The public ct_future* handle is really a heap-allocated
// std::shared_ptr<ct_future_impl>* (see ct_get_async etc.): the completion
// callback registered with Crowdbtree::get_async/flush_async/snapshot_async
// captures its own shared_ptr copy of the same ct_future_impl, so the impl
// stays alive until *both* the Rust-side handle (freed via ct_future_poll
// once done, or ct_future_free if abandoned early) and the callback (which
// always eventually fires -- see Reactor::submit_locked/cancel) have let
// go of their reference. This is what makes ct_future_free's best-effort
// cancel-and-free: it never has to actually reach into
// the reactor to stop anything, and never risks a dangling ct_future_impl*
// if the I/O completes after the caller has already abandoned the future.

struct ct_view
{
    std::shared_ptr<Snapshot> snap;
};

struct ct_iter
{
    std::shared_ptr<Snapshot> snap; // keep the view alive
    size_t                    pos = 0;
};

struct ct_import
{
    ct_tree                        *owner = nullptr;
    std::unique_ptr<SnapshotImport> imp;
};

// R3: zero-copy write handle. The caller writes key bytes into key.data()
// and value bytes into cell.data() + kCellHeaderSize. ct_apply_put_owned
// writes the cell header (slot + flags) and moves both into apply_encoded.
struct ct_write_handle
{
    std::string key;  // pre-allocated with key_len, caller fills bytes
    buffer      cell; // buffer::alloc(val_len, kCellHeaderSize)
};

// ── ct_free_buf ───────────────────────────────────────────────────

void ct_free_buf(ct_buf *buf)
{
    if (buf == nullptr) {
        return;
    }
    std::free(buf->data);
    buf->data = nullptr;
    buf->len  = 0;
}

// ── Lifecycle ─────────────────────────────────────────────────────

ct_status ct_page_store_open_mem(uint32_t iu_size, ct_page_store **out)
{
    if (out == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto handle                      = std::make_unique<ct_page_store>();
    handle->bundle                   = std::make_shared<PageStoreBundle>();
    handle->bundle->store            = std::make_unique<PageMemStore>(iu_size == 0 ? 1 : iu_size);
    handle->bundle->page_store_label = "mem";
    *out                             = handle.release();
    return static_cast<ct_status>(Code::kOk);
}

ct_status ct_retain_mem_page_store(ct_tree *tree, ct_page_store **out)
try {
    if (out == nullptr || tree == nullptr || !tree->store_bundle ||
        dynamic_cast<PageMemStore *>(tree->store_bundle->store.get()) == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto handle    = std::make_unique<ct_page_store>();
    handle->bundle = tree->store_bundle;
    *out           = handle.release();
    return 0;
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}

void ct_page_store_free(ct_page_store *store)
{
    delete store;
}

static ct_status submit_open(Config &options, std::unique_ptr<ct_tree> handle, OpenCallback complete, void *context)
{
    auto open      = std::make_shared<AsyncOpen>();
    open->handle   = std::move(handle);
    open->complete = complete;
    open->context  = context;
    return to_status(open->start(options));
}

#ifdef CROWDB_HAVE_LIBURING
std::shared_ptr<crowdb::common::DiskIOUring> c_api_create_block_reactor()
{
    crowdb::common::Topology       topology;
    crowdb::common::PipelineConfig pipeline;
    pipeline.entries = 256;
    pipeline.mode    = crowdb::common::PollingMode::Hybrid;
    topology.pipelines.push_back(pipeline);
    auto reactor = std::make_shared<crowdb::common::DiskIOUring>(std::move(topology));
    if (!reactor->valid()) {
        CRB_LOG_ERROR("Linux block page store requires a usable io_uring reactor");
        return nullptr;
    }
    return reactor;
}

static ct_status submit_block_open(Config options, const ct_options &opt, SyncMode sync,
                                   std::unique_ptr<ct_tree> handle, const BlockOpenInput &input, OpenCallback complete,
                                   void *context)
{
    std::vector<std::string> names;
    names.reserve(input.count);
    for (size_t i = 0; i < input.count; ++i) {
        if (input.names[i] == nullptr) {
            return to_status(Status::invalid_argument());
        }
        names.emplace_back(input.names[i]);
    }
    const auto                     block_size = opt.block_size == 0 ? (uint64_t{64} * 1024 * 1024) : opt.block_size;
    const auto                     iu         = opt.iu_size == 0 ? 4096 : opt.iu_size;
    std::unique_ptr<PageDiskStore> store;
    auto status = PageDiskStore::prepare_blocks(opt.path, opt.store_id, opt.group_id, block_size, iu, &store);
    if (!status.ok()) {
        return to_status(status);
    }
    auto open          = std::make_shared<AsyncBlockOpen>();
    open->handle       = std::move(handle);
    open->options      = std::move(options);
    open->complete     = complete;
    open->context      = context;
    auto &store_bundle = *open->handle->store_bundle;
    auto *block        = store.get();
    block->set_sync_mode(sync);
    store_bundle.store = std::move(store);
    const auto bound =
        c_api_bind_page_store_release(&store_bundle, true, input.wake, input.drop, input.context, input.release);
    if (bound != 0) {
        return bound;
    }

    // From here the host owns the release driver. Report even immediate
    // failures by completion so the driver can drain the reactor and files.
    try {
        store_bundle.async_store       = std::make_unique<AsyncPageDiskStore>(block, store_bundle.uring.get());
        open->options.page_store       = block;
        open->options.async_page_store = store_bundle.async_store.get();
        open->options.async_uring      = store_bundle.uring.get();
        status                         = block->submit_open_blocks(
            names, *store_bundle.uring,
            {.context = open.get(), .complete_fn = &AsyncBlockOpen::files_opened, .owner = open});
    }
    catch (const std::bad_alloc &) {
        status = Status::resource_exhausted();
    }
    catch (...) {
        status = Status::internal_error();
    }
    if (!status.ok()) {
        open->opened(std::move(status), nullptr);
    }
    return 0;
}
#endif

static ct_status open_configured(const ct_options *opt, ct_runtime *runtime, const ct_tree_runtime_options *binding,
                                 ct_tree **out, OpenCallback complete = nullptr, void *context = nullptr,
                                 [[maybe_unused]] const BlockOpenInput *block_open = nullptr,
                                 bool *initializing = nullptr, LocalRootRequest *roots = nullptr)
try {
    if (opt == nullptr || (out == nullptr && complete == nullptr && roots == nullptr)) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    Config o;
    if (runtime != nullptr || binding != nullptr || initializing != nullptr) {
        auto status = configure_tree_runtime(runtime, binding, &o, initializing);
        if (!status.ok()) {
            return to_status(status);
        }
    }
    auto h             = std::make_unique<ct_tree>();
    auto tuning_status = configure_tree_tuning(opt->tuning, &o);
    if (!tuning_status.ok()) {
        return to_status(tuning_status);
    }
    if (opt->frame_bytes != 0) {
        o.frame_bytes = opt->frame_bytes;
    }
    if (opt->buffer_pool_bytes != 0) {
        o.buffer_pool_bytes = opt->buffer_pool_bytes;
    }
    if (opt->max_inline_value != 0) {
        o.max_inline_value = opt->max_inline_value;
    }
    o.compression = opt->compression == 1 ? compress_algo::kLz4 : compress_algo::kNone;
    o.store_id    = opt->store_id;
    o.group_id    = opt->group_id;
    o.name        = "s" + std::to_string(opt->store_id) + ".g" + std::to_string(opt->group_id);
    if (opt->range_bounded != 0) {
        std::optional<std::string> start;
        std::optional<std::string> end;
        if (opt->range_start != nullptr) {
            start.emplace(reinterpret_cast<const char *>(opt->range_start), opt->range_start_len);
        }
        if (opt->range_end != nullptr) {
            end.emplace(reinterpret_cast<const char *>(opt->range_end), opt->range_end_len);
        }
        o.key_range = KeyRange::bounded(std::move(start), std::move(end));
    }

    // Set page store label for metric names
    {
        const bool durable = opt->path != nullptr && opt->path[0] != '\0';
        if (!durable || opt->page_store_kind == CT_PAGE_STORE_MEM) {
            o.page_store_label = "mem";
        }
        else {
            o.page_store_label = "block";
        }
    }

    // Map ct_sync_mode → SyncMode
    SyncMode sm = SyncMode::kFull;
    switch (opt->sync_mode) {
    case CT_SYNC_SKIP:
        sm = SyncMode::kSkip;
        break;
    case CT_SYNC_BATCH:
        sm = SyncMode::kBatch;
        break;
    default:
        sm = SyncMode::kFull;
        break;
    }

    const bool durable = opt->path != nullptr && opt->path[0] != '\0';
    if (roots != nullptr && opt->page_store == nullptr && (!durable || opt->page_store_kind != CT_PAGE_STORE_DISK)) {
        return static_cast<ct_status>(Code::kNotSupported);
    }
    if (opt->page_store == nullptr && (durable || runtime == nullptr || complete != nullptr)) {
        h->store_bundle                   = std::make_shared<PageStoreBundle>();
        h->store_bundle->page_store_label = o.page_store_label;
        o.page_store_owner                = h->store_bundle;
    }
    if (opt->page_store != nullptr) {
        if (opt->page_store->bundle == nullptr || opt->page_store->bundle->store == nullptr) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        h->store_bundle    = opt->page_store->bundle;
        o.page_store_owner = h->store_bundle;
        o.page_store       = h->store_bundle->store.get();
        o.async_page_store = h->store_bundle->async_store_view != nullptr ? h->store_bundle->async_store_view
                                                                          : h->store_bundle->async_store.get();
        o.page_store_label = h->store_bundle->page_store_label;
#ifdef CROWDB_HAVE_LIBURING
        o.async_uring = h->store_bundle->uring.get();
#endif
        if (complete != nullptr) {
            return submit_open(o, std::move(h), complete, context);
        }
        if (roots != nullptr) {
            return to_status(run_local_root_request(o, *roots));
        }
        std::unique_ptr<Crowdbtree> t;
        Status                      os = Crowdbtree::open(o, &t);
        if (!os.ok()) {
            return to_status(os);
        }
        h->tree = std::move(t);
    }
    else if (!durable && runtime != nullptr && complete == nullptr) {
        // A volatile runtime Tree has no reloadable page store or checkpoint.
        // Keep it on the same immutable core as direct C++ construction.
        auto status = TreeCoreAccess::create_volatile(o, &h->tree);
        if (!status.ok()) {
            return to_status(status);
        }
    }
    else if (!durable && complete == nullptr) {
        // In-memory: PageDiskStore::open_mem with IU=1
        std::unique_ptr<PageDiskStore> bs;
        Status                         s = PageDiskStore::open_mem(opt->iu_size == 0 ? 1 : opt->iu_size, &bs);
        if (!s.ok()) {
            return to_status(s);
        }
        bs->set_sync_mode(sm);
        h->store_bundle->store = std::move(bs);
        o.page_store           = h->store_bundle->store.get();
        std::unique_ptr<Crowdbtree> t;
        Status                      os = Crowdbtree::open(o, &t);
        if (!os.ok()) {
            return to_status(os);
        }
        h->tree = std::move(t);
    }
    else if (opt->page_store_kind == CT_PAGE_STORE_MEM) {
        // Mem block device: in-memory, no alignment (iu=1)
        uint32_t iu = opt->iu_size == 0 ? 1 : opt->iu_size;
        auto     ms = std::make_unique<PageMemStore>(iu);
        ms->set_sync_mode(sm);
        h->store_bundle->store = std::move(ms);
        o.page_store           = h->store_bundle->store.get();
        if (complete != nullptr) {
            return submit_open(o, std::move(h), complete, context);
        }
        std::unique_ptr<Crowdbtree> t;
        Status                      os = Crowdbtree::open(o, &t);
        if (!os.ok()) {
            return to_status(os);
        }
        h->tree = std::move(t);
    }
    else {
        // CT_PAGE_STORE_DISK: block device, 4K aligned, O_DIRECT
#if defined(__linux__) && !defined(CROWDB_HAVE_LIBURING)
        CRB_LOG_ERROR("Linux block page store requires liburing");
        return static_cast<ct_status>(Code::kNotSupported);
#endif
#ifdef CROWDB_HAVE_LIBURING
        if (block_open != nullptr) {
            return submit_block_open(std::move(o), *opt, sm, std::move(h), *block_open, complete, context);
        }
        h->store_bundle->uring = c_api_create_block_reactor();
        if (!h->store_bundle->uring) {
            return static_cast<ct_status>(Code::kNotSupported);
        }
#endif
        uint64_t block_size = opt->block_size == 0 ? (uint64_t{64} * 1024 * 1024) : opt->block_size;
        uint32_t iu         = opt->iu_size == 0 ? 4096 : opt->iu_size;
        std::unique_ptr<PageDiskStore> bs;
#ifdef CROWDB_HAVE_LIBURING
        Status s = PageDiskStore::open_blocks(opt->path, opt->store_id, opt->group_id, block_size, iu,
                                              *h->store_bundle->uring, &bs);
#else
        Status s = PageDiskStore::open_blocks(opt->path, opt->store_id, opt->group_id, block_size, iu, &bs);
#endif
        if (!s.ok()) {
            return to_status(s);
        }
        bs->set_sync_mode(roots != nullptr ? SyncMode::kFull : sm);
#ifdef CROWDB_HAVE_LIBURING
        for (int fd : bs->all_extent_fds()) {
            h->store_bundle->uring->register_fd(fd);
        }
        h->store_bundle->async_store = std::make_unique<AsyncPageDiskStore>(bs.get(), h->store_bundle->uring.get());
        o.async_uring                = h->store_bundle->uring.get();
        o.async_page_store           = h->store_bundle->async_store.get();
#endif
        h->store_bundle->store = std::move(bs);
        o.page_store           = h->store_bundle->store.get();
        if (roots != nullptr) {
            const auto result = run_local_root_request(o, *roots);
#ifdef CROWDB_HAVE_LIBURING
            // This request owns a private reactor. A completed I/O can still
            // retain the store until its CQ callback returns. Keep the host
            // owner alive through that callback before reaping the poller.
            detail::HostCompletion stopped;
            h->store_bundle->uring->stop_after_drain({.context = &stopped, .callback = [](void *p, int) noexcept {
                                                          static_cast<detail::HostCompletion *>(p)->signal();
                                                      }});
            stopped.wait();
#endif
            return to_status(result);
        }
        std::unique_ptr<Crowdbtree> t;
        Status                      os = Crowdbtree::open(o, &t);
        if (!os.ok()) {
            return to_status(os);
        }
        h->tree = std::move(t);
    }
    *out = h.release();
    return static_cast<ct_status>(Code::kOk);
}

catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

static ct_status maintain_local_roots(const ct_options *opt, ct_runtime *runtime,
                                      const ct_tree_runtime_options *binding, LocalRootRequest &request)
{
    return open_configured(opt, runtime, binding, nullptr, nullptr, nullptr, nullptr, nullptr, &request);
}

static ct_status inspect_open_roots(ct_tree *tree, LocalRootRequest &request)
{
    if (tree == nullptr || !tree->tree) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(inspect_local_roots(*TreeCoreAccess::get(*tree->tree), request));
}

static ct_status list_roots(ct_tree *tree, const ct_options *opt, ct_runtime *runtime,
                            const ct_tree_runtime_options *binding, ct_local_root_visitor visit, void *context)
{
    if (visit == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::vector<LocalRootInfo> rows;
    LocalRootRequest           request{.listing = &rows};
    auto                       status =
        tree != nullptr ? inspect_open_roots(tree, request) : maintain_local_roots(opt, runtime, binding, request);
    if (status == 0) {
        for (const auto &root : rows) {
            visit(context, root.snapshot_seq, root.last_applied_slot, root.commit_time_ms);
        }
    }
    return status;
}

ct_status ct_list_local_roots(const ct_options *opt, ct_runtime *runtime, const ct_tree_runtime_options *binding,
                              ct_local_root_visitor visit, void *context)
{
    return list_roots(nullptr, opt, runtime, binding, visit, context);
}

ct_status ct_list_open_roots(ct_tree *tree, ct_local_root_visitor visit, void *context)
{
    return list_roots(tree, nullptr, nullptr, nullptr, visit, context);
}

ct_status ct_check_open_root(ct_tree *tree, uint64_t snapshot_seq)
{
    LocalRootRequest request{.sequence = snapshot_seq};
    return inspect_open_roots(tree, request);
}

ct_status ct_check_local_root(const ct_options *opt, ct_runtime *runtime, const ct_tree_runtime_options *binding,
                              uint64_t snapshot_seq)
{
    LocalRootRequest request{.sequence = snapshot_seq};
    return maintain_local_roots(opt, runtime, binding, request);
}

ct_status ct_set_latest_local_root(const ct_options *opt, ct_runtime *runtime, const ct_tree_runtime_options *binding,
                                   uint64_t snapshot_seq)
{
    LocalRootRequest request{.sequence = snapshot_seq, .set_latest = true};
    return maintain_local_roots(opt, runtime, binding, request);
}

ct_status ct_open_configured(const ct_options *opt, ct_runtime *runtime, const ct_tree_runtime_options *binding,
                             ct_tree **out)
{
    return open_configured(opt, runtime, binding, out);
}

ct_status ct_open_with_runtime_async(const ct_options *opt, ct_runtime *runtime, const ct_tree_runtime_options *binding,
                                     OpenCallback complete, void *context)
{
    if (opt == nullptr || complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    if (opt->page_store == nullptr && opt->page_store_kind != CT_PAGE_STORE_MEM) {
        return static_cast<ct_status>(Code::kNotSupported);
    }
    bool       initializing = false;
    const auto status       = open_configured(opt, runtime, binding, nullptr, complete, context, nullptr,
                                              runtime == nullptr ? &initializing : nullptr);
    return initializing ? CT_OPEN_RETRY : status;
}

ct_status ct_open_block_with_runtime_async(const ct_options *opt, ct_runtime *runtime,
                                           const ct_tree_runtime_options *binding, const char *const *names,
                                           size_t count, OpenCallback complete, void        *open_context,
                                           void (*wake)(void *), void (*drop)(void *), void *release_context,
                                           ct_page_store_release_service **release)
{
    if (opt == nullptr || opt->page_store != nullptr || opt->page_store_kind != CT_PAGE_STORE_DISK ||
        opt->path == nullptr || opt->path[0] == '\0' || runtime == nullptr || complete == nullptr ||
        (count != 0 && names == nullptr) || wake == nullptr || drop == nullptr || release == nullptr ||
        *release != nullptr) {
        return to_status(Status::invalid_argument());
    }
#ifdef CROWDB_HAVE_LIBURING
    const BlockOpenInput input{
        .names = names, .count = count, .wake = wake, .drop = drop, .context = release_context, .release = release};
    return open_configured(opt, runtime, binding, nullptr, complete, open_context, &input);
#else
    (void)binding;
    (void)open_context;
    (void)release_context;
    return to_status(Status::not_supported());
#endif
}

ct_status ct_open(const ct_options *opt, ct_tree **out)
{
    return ct_open_configured(opt, nullptr, nullptr, out);
}

crowdb::tree::Crowdbtree *c_api_tree(ct_tree *tree) noexcept
{
    return tree == nullptr ? nullptr : tree->tree.get();
}

crowdb::tree::PageStore *c_api_page_store(ct_tree *tree) noexcept
{
    auto *store_bundle = c_api_page_store_bundle(tree);
    return store_bundle != nullptr ? store_bundle->store.get() : nullptr;
}

PageStoreBundle *c_api_page_store_bundle(ct_tree *tree) noexcept
{
    return tree != nullptr ? tree->store_bundle.get() : nullptr;
}

std::shared_ptr<CompletionSignal> c_api_completion_signal(ct_tree *tree) noexcept
{
    return tree->completion;
}

void c_api_notify_completion(const std::shared_ptr<CompletionSignal> &signal) noexcept
{
    signal->notify();
}

void ct_close(ct_tree *t)
{
    delete t;
}

ct_status ct_close_async(ct_tree *tree, void (*complete)(void *, ct_status), void *context)
{
    if (tree == nullptr || complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto *store = c_api_page_store(tree);
    auto *block = dynamic_cast<PageDiskStore *>(store);
    if (block != nullptr && block->release_service() && !block->release_service()->externally_driven()) {
        return static_cast<ct_status>(Code::kNotSupported);
    }
    tree->close_complete = complete;
    tree->close_context  = context;
    const bool started   = TreeCoreAccess::close_async(
        *tree->tree, {.context = tree, .complete_fn = [](void *argument, Status status) noexcept {
                          auto *owner        = static_cast<ct_tree *>(argument);
                          auto *notify       = owner->close_complete;
                          auto *user_context = owner->close_context;
                          delete owner;
                          notify(user_context, to_status(status));
                      }});
    return started ? 0 : static_cast<ct_status>(Code::kUnavailable);
}

ct_status ct_rebuild_range(ct_tree *source, const ct_options *destination_options, ct_tree **out,
                           ct_range_rebuild_stats *stats)
{
    return ct_rebuild_configured(source, destination_options, Config{}, out, stats);
}

ct_status ct_rebuild_configured(ct_tree *source, const ct_options *destination_options, Config options, ct_tree **out,
                                ct_range_rebuild_stats *stats)
try {
    if (source == nullptr || destination_options == nullptr || out == nullptr ||
        destination_options->page_store == nullptr || destination_options->page_store->bundle == nullptr ||
        destination_options->page_store->bundle->store == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }

    auto handle        = std::make_unique<ct_tree>();
    auto tuning_status = configure_tree_tuning(destination_options->tuning, &options);
    if (!tuning_status.ok()) {
        return to_status(tuning_status);
    }
    if (destination_options->frame_bytes != 0) {
        options.frame_bytes = destination_options->frame_bytes;
    }
    if (destination_options->buffer_pool_bytes != 0) {
        options.buffer_pool_bytes = destination_options->buffer_pool_bytes;
    }
    if (destination_options->max_inline_value != 0) {
        options.max_inline_value = destination_options->max_inline_value;
    }
    options.compression = destination_options->compression == 1 ? compress_algo::kLz4 : compress_algo::kNone;
    options.store_id    = destination_options->store_id;
    options.group_id    = destination_options->group_id;
    options.name =
        "s" + std::to_string(destination_options->store_id) + ".g" + std::to_string(destination_options->group_id);

    std::optional<std::string> start;
    std::optional<std::string> end;
    if (destination_options->range_bounded != 0) {
        if (destination_options->range_start != nullptr) {
            start.emplace(reinterpret_cast<const char *>(destination_options->range_start),
                          destination_options->range_start_len);
        }
        if (destination_options->range_end != nullptr) {
            end.emplace(reinterpret_cast<const char *>(destination_options->range_end),
                        destination_options->range_end_len);
        }
        options.key_range = KeyRange::bounded(std::move(start), std::move(end));
    }

    handle->store_bundle     = destination_options->page_store->bundle;
    options.page_store_owner = handle->store_bundle;
    options.page_store       = handle->store_bundle->store.get();
    options.async_page_store = handle->store_bundle->async_store_view != nullptr
                                 ? handle->store_bundle->async_store_view
                                 : handle->store_bundle->async_store.get();
    options.page_store_label = handle->store_bundle->page_store_label;
    RangeRebuildStats rebuilt;
    Status            status = rebuild_range(*source->tree, options.key_range, options, &handle->tree, &rebuilt);
    if (!status.ok()) {
        CRB_LOG_ERROR("range rebuild failed: {}", status.to_string());
        return to_status(status);
    }
    if (stats != nullptr) {
        *stats = {
            .entries_examined = rebuilt.entries_examined,
            .entries_emitted  = rebuilt.entries_emitted,
            .entries_filtered = rebuilt.entries_filtered,
            .pages_reused     = rebuilt.pages_reused,
            .pages_rebuilt    = rebuilt.pages_rebuilt,
            .subtrees_skipped = rebuilt.subtrees_skipped,
        };
    }
    *out = handle.release();
    return static_cast<ct_status>(Code::kOk);
}

catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

void ct_init_logging(const char *log_dir, const char *level, size_t max_file_mb, size_t max_files,
                     const char *file_prefix)
{
    crowdb::common::init_logging(log_dir == nullptr ? "" : std::string(log_dir),
                                 level == nullptr ? "info" : std::string(level), max_file_mb, max_files,
                                 file_prefix == nullptr ? "crowdb-tree" : std::string(file_prefix));
}

void ct_add_log_stderr(const char *level)
{
    crowdb::common::add_log_stderr(level == nullptr ? "error" : std::string(level));
}

void ct_flush_logging()
{
    crowdb::common::flush_logging();
}

void ct_shutdown_logging()
{
    crowdb::common::shutdown_logging();
}

ct_status ct_flush_with_persistent(ct_tree *t, uint64_t *out_last_applied)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->flush_with_persistent(out_last_applied));
}

ct_status ct_flush_with_persistent_info(ct_tree *t, uint64_t *out_persistent_sequence, uint64_t *out_last_applied)
{
    if (t == nullptr || out_persistent_sequence == nullptr || out_last_applied == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->flush_with_persistent(out_last_applied, out_persistent_sequence));
}

ct_status ct_durable_state(const ct_tree *t, uint64_t *out_persistent_sequence, uint64_t *out_last_applied)
{
    if (t == nullptr || out_persistent_sequence == nullptr || out_last_applied == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    *out_persistent_sequence = t->tree->durable_sequence();
    *out_last_applied        = t->tree->durable_coverage();
    return static_cast<ct_status>(Code::kOk);
}

ct_status ct_materialize_ownership(ct_tree *t, uint64_t *bytes_written, int32_t *complete)
{
    if (t == nullptr || bytes_written == nullptr || complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    bool   done   = false;
    Status status = t->tree->materialize_ownership(bytes_written, &done);
    *complete     = done ? 1 : 0;
    return to_status(status);
}

ct_status ct_prune_suffix(ct_tree *t, const uint8_t *end, size_t length, uint64_t cutover, int32_t *complete)
{
    if (t == nullptr || (end == nullptr && length != 0) || complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    bool done   = false;
    auto status = t->tree->prune_suffix(Slice(end, length), cutover, &done);
    *complete   = done ? 1 : 0;
    return to_status(status);
}

uint64_t ct_last_applied_slot(const ct_tree *t)
{
    return t == nullptr ? 0 : t->tree->last_applied_slot();
}

size_t ct_frozen_table_count(const ct_tree *t)
{
    return t == nullptr ? 0 : t->tree->frozen_table_count();
}

void ct_set_gc_watermark(ct_tree *t, uint64_t snapshot_slot, uint64_t safe_slot)
{
    if (t != nullptr) {
        t->tree->set_gc_watermark(snapshot_slot, safe_slot);
    }
}

ct_status ct_compact_sparse_blocks(ct_tree *t, ct_merge_gc_stats *out_stats)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    MergeGcStats stats;
    Status       status = t->tree->compact_sparse_blocks(&stats);
    if (out_stats != nullptr) {
        out_stats->blocks_selected = stats.blocks_selected;
        out_stats->pages_relocated = stats.pages_relocated;
        out_stats->bytes_relocated = stats.bytes_relocated;
        out_stats->blocks_deleted  = stats.blocks_deleted;
    }
    return to_status(status);
}

int32_t ct_io_failed(const ct_tree *t)
{
    return (t != nullptr && t->tree->io_failed()) ? 1 : 0;
}

void ct_clear_io_error(ct_tree *t)
{
    if (t != nullptr) {
        t->tree->clear_io_error();
    }
}

ct_status ct_clear(ct_tree *t)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->clear());
}

ct_status ct_approximate_split_key(const ct_tree *t, int32_t *found, ct_buf *key)
{
    if (t == nullptr || found == nullptr || key == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    const auto hint = t->tree->approximate_split_key();
    *found          = hint.has_value() ? 1 : 0;
    *key            = hint ? make_buf(hint->data(), hint->size()) : ct_buf{.data = nullptr, .len = 0};
    return static_cast<ct_status>(hint && !hint->empty() && key->data == nullptr ? Code::kResourceExhausted
                                                                                 : Code::kOk);
}

ct_status ct_inspect_page(const ct_tree *t, const uint32_t *path, size_t depth, uint64_t expected_version,
                          uint64_t *version, uint64_t *root, uint64_t *page, uint32_t *deltas, ct_buf *frame)
{
    if (t == nullptr || depth > 32 || (depth != 0 && path == nullptr) || version == nullptr || root == nullptr ||
        page == nullptr || deltas == nullptr || frame == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    *frame = ct_buf{.data = nullptr, .len = 0};
    std::vector<uint32_t> steps;
    if (depth != 0) {
        steps.assign(path, path + depth);
    }
    crowdb::tree::NativeFrame value;
    const auto                status = t->tree->inspect_page(steps, expected_version, &value, version, root, deltas);
    if (!status.ok()) {
        return to_status(status);
    }
    *page  = value.page_id;
    *frame = make_buf(value.frame.data(), value.frame.size());
    return static_cast<ct_status>(frame->data == nullptr ? Code::kResourceExhausted : Code::kOk);
}

ct_status ct_inspect_page_async(const ct_tree *t, const uint32_t *path, size_t depth, uint64_t expected_version,
                                void (*complete)(void *, ct_status, uint64_t, uint64_t, uint64_t, uint32_t, ct_buf),
                                void *context)
try {
    if (t == nullptr || complete == nullptr || depth > 32 || (depth != 0 && path == nullptr)) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto status = TreeCoreAccess::get(*t->tree)->inspect_page_async(
        {path, depth}, expected_version,
        [complete, context](Status result, crowdb::tree::NativeFrame value, uint64_t revision, uint64_t root,
                            uint32_t deltas) noexcept {
            ct_buf frame{};
            if (result.ok()) {
                frame = make_buf(value.frame.data(), value.frame.size());
                if (frame.data == nullptr) {
                    result = Status::resource_exhausted();
                }
            }
            complete(context, to_status(result), revision, root, value.page_id, deltas, frame);
        });
    return to_status(status);
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}

void ct_get_stats(const ct_tree *t, ct_stats *out)
{
    if (t == nullptr || out == nullptr) {
        return;
    }
    EngineStats s                  = t->tree->stats();
    out->last_applied_slot         = s.last_applied_slot;
    out->contiguous_slot           = s.contiguous_slot;
    out->gc_watermark              = s.gc_watermark;
    out->io_failed                 = s.io_failed ? 1 : 0;
    out->snapshot_pages_written    = s.snapshot_pages_written;
    out->snapshot_pages_total      = s.snapshot_pages_total;
    out->snapshot_segments_written = s.snapshot_segments_written;
    out->buffer_pool_hits          = s.buffer_pool_hits;
    out->buffer_pool_misses        = s.buffer_pool_misses;
    out->buffer_pool_evictions     = s.buffer_pool_evictions;
    out->buffer_pool_writebacks    = s.buffer_pool_writebacks;
    out->buffer_pool_resident      = s.buffer_pool_resident;
    out->buffer_pool_dirty         = s.buffer_pool_dirty;
    out->buffer_pool_used          = s.buffer_pool_used;
    out->buffer_pool_num_frames    = s.buffer_pool_num_frames;
}

void ct_get_tree_summary(const ct_tree *t, ct_tree_summary *out)
{
    if (t == nullptr || out == nullptr) {
        return;
    }
    const auto s                       = t->tree->tree_summary();
    out->root_version                  = s.root_version;
    out->covered_slot                  = s.covered_slot;
    out->live_kv                       = s.live_kv;
    out->live_key_bytes                = s.live_key_bytes;
    out->live_value_bytes              = s.live_value_bytes;
    out->reachable_leaf_pages          = s.reachable_leaf_pages;
    out->reachable_inner_pages         = s.reachable_inner_pages;
    out->reachable_overflow_pages      = s.reachable_overflow_pages;
    out->reachable_page_capacity_bytes = s.reachable_page_capacity_bytes;
    out->live_logical_bytes            = s.live_logical_bytes;
    out->exact                         = s.exact ? 1 : 0;
}

char *ct_flush_metrics_str(ct_tree *t, double window_secs, const char *timestamp, size_t width)
try {
    if (t == nullptr || timestamp == nullptr) {
        return nullptr;
    }
    std::string str = t->tree->flush_metrics_str(window_secs, timestamp, width);
    if (str.empty()) {
        return nullptr;
    }
    char *out = static_cast<char *>(std::malloc(str.size() + 1));
    if (out == nullptr) {
        return nullptr;
    }
    std::memcpy(out, str.data(), str.size());
    out[str.size()] = '\0';
    return out;
}
catch (...) {
    return nullptr;
}

char *ct_flush_metrics_str_ext(ct_tree *t, double window_secs, const char *timestamp, size_t width, size_t count_w,
                               size_t tps_w)
try {
    if (t == nullptr || timestamp == nullptr) {
        return nullptr;
    }
    std::string str = t->tree->flush_metrics_str(window_secs, timestamp, width, count_w, tps_w);
    if (str.empty()) {
        return nullptr;
    }
    char *out = static_cast<char *>(std::malloc(str.size() + 1));
    if (out == nullptr) {
        return nullptr;
    }
    std::memcpy(out, str.data(), str.size());
    out[str.size()] = '\0';
    return out;
}
catch (...) {
    return nullptr;
}

void ct_negotiate_widths(const ct_tree *t, ct_column_widths input, ct_column_widths *out)
{
    if (out == nullptr) {
        return;
    }
    // C++ preferred column widths: count=7, tps=7.
    // If t is null or no registry, just echo back C++ defaults.
    out->count_w = 7;
    out->tps_w   = 7;
    (void)t;
    (void)input;
}

size_t ct_max_name_len(const ct_tree *t)
{
    if (t == nullptr) {
        return 0;
    }
    return t->tree->max_name_len();
}

void ct_free_string(char *s)
{
    std::free(s);
}

uint64_t ct_evict_clean_leaves(ct_tree *t, uint64_t max_resident_leaves)
{
    if (t == nullptr) {
        return 0;
    }
    return t->tree->evict_clean_leaves(max_resident_leaves);
}

uint64_t ct_evict_clean_inner(ct_tree *t, uint64_t max_resident_inner)
{
    if (t == nullptr) {
        return 0;
    }
    return t->tree->evict_clean_inner(max_resident_inner);
}

ct_status ct_evict_clean_pages_async(ct_tree *t, uint8_t inner, uint64_t max_resident,
                                     void (*complete)(void *, uint64_t), void *context)
try {
    if (t == nullptr || inner > 1 || complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    const auto kind = inner == 0 ? PageCacheKind::Leaf : PageCacheKind::Inner;
    return to_status(TreeCoreAccess::get(*t->tree)->evict_clean_pages_async(
        kind, max_resident, [complete, context](size_t count) noexcept { complete(context, count); }));
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}

// ── Data path ─────────────────────────────────────────────────────

// plan-tree #5 B2d: allocate the key + encoded-cell buffers exactly once,
// directly from the raw C bytes, and move them straight down into
// Crowdbtree::apply_encoded -- no intermediate Batch/batch_op (plain
// std::string key/kind/value) that apply_batch would otherwise have to
// re-encode into a cell later. `val`/`vlen` are read via a non-owning
// Slice, so the value is only ever copied once (by encode_cell_buf itself).
ct_status ct_apply_put(ct_tree *t, uint64_t slot, const uint8_t *key, size_t klen, const uint8_t *val, size_t vlen)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    try {
        std::vector<Crowdbtree::encoded_op> ops;
        ops.push_back({
            .key  = std::string(reinterpret_cast<const char *>(key), klen),
            .cell = encode_cell_buf(slot, OpKind::kPut, Slice(reinterpret_cast<const char *>(val), vlen)),
        });
        return to_status(t->tree->apply_encoded(slot, std::move(ops)));
    }
    catch (...) {
        return static_cast<ct_status>(Code::kInternal);
    }
}

ct_status ct_apply_delete(ct_tree *t, uint64_t slot, const uint8_t *key, size_t klen)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    try {
        std::vector<Crowdbtree::encoded_op> ops;
        ops.push_back({
            .key  = std::string(reinterpret_cast<const char *>(key), klen),
            .cell = encode_cell_buf(slot, OpKind::kDelete),
        });
        return to_status(t->tree->apply_encoded(slot, std::move(ops)));
    }
    catch (...) {
        return static_cast<ct_status>(Code::kInternal);
    }
}

ct_status ct_apply_batch(ct_tree *t, uint64_t slot, const uint8_t *ops, size_t ops_len, uint64_t count)
try {
    if (t == nullptr || (ops == nullptr && ops_len != 0)) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::vector<Crowdbtree::encoded_op> encoded;
    size_t                              pos = 0;
    encoded.reserve(count);
    for (uint64_t i = 0; i < count; ++i) {
        if (pos >= ops_len) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        uint8_t kind_byte = ops[pos];
        ++pos;
        uint32_t klen = 0;
        if (!read_u32(ops, ops_len, &pos, &klen) || pos + klen > ops_len) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        std::string key(reinterpret_cast<const char *>(ops + pos), klen);
        pos += klen;
        uint32_t vlen = 0;
        if (!read_u32(ops, ops_len, &pos, &vlen) || pos + vlen > ops_len) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        if (kind_byte != 0 && kind_byte != 1) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        // Value bytes go straight from the wire buffer into the encoded cell
        // (a non-owning Slice into `ops`) -- no intermediate std::string.
        Slice value_slice(reinterpret_cast<const char *>(ops + pos), vlen);
        pos += vlen;
        OpKind kind = kind_byte == 0 ? OpKind::kPut : OpKind::kDelete;
        encoded.push_back(
            {.key = std::move(key), .cell = encode_cell_buf(slot, kind, kind == OpKind::kPut ? value_slice : Slice())});
    }
    return to_status(t->tree->apply_encoded(slot, std::move(encoded)));
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

ct_status ct_apply_batch_slices(ct_tree *t, uint64_t slot, const ct_kv_ref *ops, uint64_t count)
try {
    if (t == nullptr || (ops == nullptr && count != 0)) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::vector<Crowdbtree::encoded_op> encoded;
    encoded.reserve(count);
    for (uint64_t i = 0; i < count; ++i) {
        const ct_kv_ref &op = ops[i];
        if (op.key == nullptr && op.key_len != 0) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        if (op.kind != 0 && op.kind != 1) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        std::string key(reinterpret_cast<const char *>(op.key), op.key_len);
        OpKind      kind = op.kind == 0 ? OpKind::kPut : OpKind::kDelete;
        Slice       value_slice(reinterpret_cast<const char *>(op.value), op.value_len);
        encoded.push_back(
            {.key = std::move(key), .cell = encode_cell_buf(slot, kind, kind == OpKind::kPut ? value_slice : Slice())});
    }
    return to_status(t->tree->apply_encoded(slot, std::move(encoded)));
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

ct_status ct_apply_batch_external(ct_tree *t, uint64_t slot, const ct_ext_op *ops, uint64_t count)
try {
    if (ops == nullptr && count != 0) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }

    struct Unclaimed
    {
        const ct_ext_op *ops;
        uint64_t         count;
        uint64_t         next = 0;

        ~Unclaimed()
        {
            for (; next < count; ++next) {
                if (ops[next].kind == 0 && ops[next].drop_fn != nullptr) {
                    ops[next].drop_fn(ops[next].bytes_ref);
                }
            }
        }
    } unclaimed{.ops = ops, .count = count};

    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::vector<Crowdbtree::encoded_op> encoded;
    encoded.reserve(count);
    for (uint64_t i = 0; i < count; ++i) {
        const ct_ext_op &op = ops[i];
        if (op.key == nullptr && op.key_len != 0) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        if (op.kind != 0 && op.kind != 1) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        if (op.kind == 0 && op.value == nullptr && op.value_len != 0) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        std::string key(reinterpret_cast<const char *>(op.key), op.key_len);
        const auto  kind = op.kind == 0 ? OpKind::kPut : OpKind::kDelete;
        // This legacy ABI has no complete allocation identity or capacity.
        // Copy only the requested value into an owned cell, then release the
        // unknown page block allocation instead of retaining it at slice cost.
        const Slice value(reinterpret_cast<const char *>(op.value), op.kind == 0 ? op.value_len : 0);
        auto        cell = encode_cell_buf(slot, kind, value);
        unclaimed.next   = i + 1;
        if (op.kind == 0 && op.drop_fn != nullptr) {
            op.drop_fn(op.bytes_ref);
        }
        encoded.push_back({.key = std::move(key), .cell = std::move(cell)});
    }
    return to_status(t->tree->apply_encoded(slot, std::move(encoded)));
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

void ct_force_advance_slot(ct_tree *t, uint64_t slot)
{
    if (t != nullptr) {
        t->tree->force_advance_slot(slot);
    }
}

// ── Zero-copy write path (R3) ──────────────────────────────────────

ct_status ct_alloc(ct_tree *t, size_t key_len, size_t val_len, ct_write_handle **out_handle, ct_write_ptrs *out_ptrs)
try {
    if (out_handle == nullptr || out_ptrs == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    if (t != nullptr) {
        const size_t key_limit = t->tree->max_key_size();
        if (key_len > key_limit) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
    }
    auto h        = std::make_unique<ct_write_handle>();
    h->key        = std::string(key_len, '\0');
    h->cell       = buffer::alloc(val_len, kCellHeaderSize);
    out_ptrs->key = key_len > 0 ? reinterpret_cast<uint8_t *>(h->key.data()) : nullptr;
    out_ptrs->val = val_len > 0 ? h->cell.data() + kCellHeaderSize : nullptr;
    *out_handle   = h.release();
    return static_cast<ct_status>(Code::kOk);
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

ct_status ct_apply_put_owned(ct_tree *t, uint64_t slot, ct_write_handle *handle)
try {
    std::unique_ptr<ct_write_handle> owner(handle);
    if (t == nullptr || handle == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    uint8_t *p = handle->cell.data();
    for (int i = 0; i < 8; ++i) {
        p[i] = static_cast<uint8_t>((slot >> (8 * i)) & 0xff);
    }
    p[8] = 0; // kPut (no tombstone flag)
    std::vector<Crowdbtree::encoded_op> ops;
    ops.push_back({.key = std::move(handle->key), .cell = std::move(handle->cell)});
    auto status = to_status(t->tree->apply_encoded(slot, std::move(ops)));
    return status;
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

void ct_free_handle(ct_write_handle *handle)
{
    delete handle;
}

ct_status ct_put(ct_tree *t, const uint8_t *key, size_t klen, const uint8_t *val, size_t vlen)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->put(Slice(reinterpret_cast<const char *>(key), klen),
                                  Slice(reinterpret_cast<const char *>(val), vlen)));
}

ct_status ct_del(ct_tree *t, const uint8_t *key, size_t klen)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->del(Slice(reinterpret_cast<const char *>(key), klen)));
}

ct_status ct_flush(ct_tree *t)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->flush());
}

ct_status ct_begin_split_memtable_view(ct_tree *t, uint64_t *out_generation, uint64_t *out_journal_frontier)
{
    if (t == nullptr || out_generation == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->begin_split_memtable_view(out_generation, out_journal_frontier));
}

ct_status ct_install_split_memtable_overlay(ct_tree *destination, ct_tree *source, uint64_t journal_frontier)
{
    if (destination == nullptr || source == nullptr) {
        return to_status(Status::invalid_argument("split memtable overlay requires two trees"));
    }
    return to_status(destination->tree->install_split_memtable_overlay(*source->tree, journal_frontier));
}

ct_status ct_clear_split_memtable_overlay(ct_tree *destination, ct_tree *source)
{
    if (destination == nullptr || source == nullptr) {
        return to_status(Status::invalid_argument("split memtable overlay requires two trees"));
    }
    return to_status(destination->tree->clear_split_memtable_overlay(*source->tree));
}

ct_status ct_publish_split_memtable_view(ct_tree *source, uint64_t generation, uint64_t journal_frontier,
                                         ct_tree *destination, const uint8_t *range_start, size_t range_start_len,
                                         int has_range_start, const uint8_t *range_end, size_t range_end_len,
                                         int has_range_end)
{
    if (source == nullptr || destination == nullptr || (has_range_start != 0 && range_start == nullptr) ||
        (has_range_end != 0 && range_end == nullptr)) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::optional<std::string> start;
    std::optional<std::string> end;
    if (has_range_start != 0) {
        start.emplace(reinterpret_cast<const char *>(range_start), range_start_len);
    }
    if (has_range_end != 0) {
        end.emplace(reinterpret_cast<const char *>(range_end), range_end_len);
    }
    return to_status(source->tree->publish_split_memtable_view(generation, journal_frontier, *destination->tree,
                                                               KeyRange::bounded(std::move(start), std::move(end))));
}

ct_status ct_release_split_memtable_view(ct_tree *t, uint64_t generation)
{
    if (t == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(t->tree->release_split_memtable_view(generation));
}

ct_status ct_publish_installed_split_view_async(ct_tree *source, uint64_t generation, uint64_t journal_frontier,
                                                ct_tree *destination, const uint8_t *range_start,
                                                size_t range_start_len, int has_range_start, const uint8_t *range_end,
                                                size_t range_end_len, int                  has_range_end,
                                                void (*complete)(void *, ct_status), void *context)
try {
    if (source == nullptr || destination == nullptr || complete == nullptr ||
        (has_range_start != 0 && range_start == nullptr) || (has_range_end != 0 && range_end == nullptr)) {
        return to_status(Status::invalid_argument());
    }
    auto *parent = TreeCoreAccess::get(*source->tree);
    auto *child  = TreeCoreAccess::get(*destination->tree);
    if (parent == nullptr || child == nullptr) {
        return to_status(Status::not_supported());
    }
    std::optional<std::string> start;
    std::optional<std::string> end;
    if (has_range_start != 0) {
        start.emplace(reinterpret_cast<const char *>(range_start), range_start_len);
    }
    if (has_range_end != 0) {
        end.emplace(reinterpret_cast<const char *>(range_end), range_end_len);
    }
    return to_status(parent->publish_installed_split_view_async(
        generation, journal_frontier, *child, KeyRange::bounded(std::move(start), std::move(end)),
        [complete, context](Status status) { complete(context, to_status(status)); }));
}
catch (const std::bad_alloc &) {
    return to_status(Status::resource_exhausted());
}
catch (...) {
    return to_status(Status::internal_error());
}

// ── Async data path ───────────────────────────────────────────────

ct_future *ct_get_async(ct_tree *t, const uint8_t *key, size_t klen)
try {
    if (t == nullptr) {
        return nullptr;
    }
    auto impl           = make_tree_future(t);
    impl->kind          = ct_future_impl::Kind::kGet;
    auto   signal       = t->completion;
    Status range_status = t->tree->validate_key(Slice(reinterpret_cast<const char *>(key), klen));
    if (!range_status.ok()) {
        impl->status = to_status(range_status);
        impl->done.store(true, std::memory_order_release);
        signal->notify();
        return reinterpret_cast<ct_future *>(make_ct_future_handle(std::move(impl)));
    }
    if (auto *core = TreeCoreAccess::get(*t->tree); core != nullptr) {
        impl->result_controls = core->read_limits().metadata;
    }
    t->tree->get_async(Slice(reinterpret_cast<const char *>(key), klen), [impl, signal](Status status, GetView view) {
        impl->status     = to_status(status);
        impl->get_result = std::move(view);
        impl->done.store(true, std::memory_order_release);
        signal->notify();
    });
    return reinterpret_cast<ct_future *>(make_ct_future_handle(std::move(impl)));
}
catch (...) {
    return nullptr;
}

ct_future *ct_flush_async(ct_tree *t)
try {
    if (t == nullptr) {
        return nullptr;
    }
    auto impl   = make_tree_future(t);
    impl->kind  = ct_future_impl::Kind::kFlush;
    auto signal = t->completion;
    t->tree->flush_async([impl, signal](const Status &st) {
        impl->status = to_status(st);
        impl->done.store(true, std::memory_order_release);
        signal->notify();
    });
    return reinterpret_cast<ct_future *>(make_ct_future_handle(std::move(impl)));
}
catch (...) {
    return nullptr;
}

ct_future *ct_flush_with_persistent_async(ct_tree *t)
try {
    if (t == nullptr) {
        return nullptr;
    }
    auto impl   = make_tree_future(t);
    impl->kind  = ct_future_impl::Kind::kSnapshot;
    auto signal = t->completion;
    t->tree->flush_with_persistent_async([impl, signal](const Status &st, uint64_t last_applied) {
        impl->status = to_status(st);
        impl->slot   = last_applied;
        impl->done.store(true, std::memory_order_release);
        signal->notify();
    });
    return reinterpret_cast<ct_future *>(make_ct_future_handle(std::move(impl)));
}
catch (...) {
    return nullptr;
}

ct_future *ct_scan_async(ct_tree *t, const uint8_t *prefix, size_t plen, const uint8_t *start_after, size_t salen,
                         const uint8_t *end_key, size_t elen, size_t limit, size_t byte_budget, int keys_only,
                         uint64_t deadline_ms)
{
    return ct_scan_directional_async(t, prefix, plen, start_after, salen, end_key, elen, limit, byte_budget, keys_only,
                                     deadline_ms, 0);
}

ct_future *ct_scan_directional_async(ct_tree *t, const uint8_t *prefix, size_t plen, const uint8_t *start_after,
                                     size_t salen, const uint8_t *end_key, size_t elen, size_t limit,
                                     size_t byte_budget, int keys_only, uint64_t deadline_ms, int direction)
try {
    if (t == nullptr) {
        return nullptr;
    }
    auto impl  = make_tree_future(t);
    impl->kind = ct_future_impl::Kind::kScan;
    t->tree->scan_directional_async(
        Slice(reinterpret_cast<const char *>(prefix), plen), Slice(reinterpret_cast<const char *>(start_after), salen),
        Slice(reinterpret_cast<const char *>(end_key), elen), limit, byte_budget, keys_only != 0, deadline_ms,
        direction != 0, [impl, signal = t->completion](const Status &st, ScanPackedBuf packed, bool truncated) {
            impl->status = to_status(st);
            if (st.ok()) {
                impl->scan_count     = count_packed_entries(packed.data(), packed.size());
                impl->scan_packed    = std::move(packed);
                impl->scan_truncated = truncated;
            }
            impl->done.store(true, std::memory_order_release);
            signal->notify();
        });
    return reinterpret_cast<ct_future *>(make_ct_future_handle(std::move(impl)));
}
catch (...) {
    return nullptr;
}

ct_status ct_future_poll(ct_future *f, int32_t *done, int32_t *out_found, uint64_t *out_slot, ct_buf *out_value)
{
    if (f == nullptr || done == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto *handle = reinterpret_cast<ct_future_handle *>(f);
    auto *impl   = handle->get();
    if (impl->kind == ct_future_impl::Kind::kFlushReport || impl->kind == ct_future_impl::Kind::kCheckpointReport ||
        impl->kind == ct_future_impl::Kind::kChunkCollection || impl->kind == ct_future_impl::Kind::kCompaction) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    if (!impl->done.load(std::memory_order_acquire)) {
        *done = 0;
        return static_cast<ct_status>(Code::kOk);
    }
    *done            = 1;
    ct_status status = impl->status;
    if (impl->kind == ct_future_impl::Kind::kGet) {
        const GetView &view = impl->get_result;
        if (out_found != nullptr) {
            *out_found = view.found() ? 1 : 0;
        }
        if (view.found()) {
            if (out_slot != nullptr) {
                *out_slot = view.slot();
            }
            if (out_value != nullptr) {
                // Borrowed (zero-copy fast path):
                // never malloc'd, so the caller must NOT pass this to
                // ct_free_buf. Valid until ct_future_free destroys `handle`
                // (and, with it, view's epoch guard) -- see this
                // function's updated doc comment in c_api.h.
                Slice v    = view.value();
                *out_value = make_borrowed_buf(v.data(), v.size());
            }
        }
        else if (out_value != nullptr) {
            *out_value = make_borrowed_buf(nullptr, 0);
        }
        // Deliberately not `delete handle` here -- see ct_future_impl's
        // and c_api.h's doc comments. The caller must call ct_future_free.
        return status;
    }
    if (impl->kind == ct_future_impl::Kind::kSnapshot) {
        if (out_slot != nullptr) {
            *out_slot = impl->slot;
        }
    }
    else if (impl->kind == ct_future_impl::Kind::kScan) {
        if (out_slot != nullptr) {
            *out_slot = impl->scan_count;
        }
        if (out_found != nullptr) {
            *out_found = impl->scan_truncated ? 1 : 0;
        }
        if (out_value != nullptr) {
            // R57: ownership transfer — no make_buf malloc+memcpy. The
            // ScanPackedBuf's malloc'd buffer is released directly into
            // ct_buf; ct_free_buf's std::free correctly frees it.
            size_t sz = impl->scan_packed.size();
            if (sz > 0) {
                try {
                    out_value->data = impl->scan_packed.release();
                    out_value->len  = sz;
                }
                catch (const std::bad_alloc &) {
                    *out_value = {};
                    status     = static_cast<ct_status>(Code::kResourceExhausted);
                }
            }
            else {
                out_value->data = nullptr;
                out_value->len  = 0;
            }
        }
    }
    free_ct_future_handle(handle); // Flush/Snapshot/Scan: no borrowed state; free immediately.
    return status;
}

void ct_future_free(ct_future *f)
{
    if (f == nullptr) {
        return;
    }
    free_ct_future_handle(reinterpret_cast<ct_future_handle *>(f));
}

size_t ct_uring_eventfds(const ct_tree *t, int32_t *out_fds, size_t max_fds)
{
    if (t == nullptr) {
        return 0;
    }
    size_t total = t->completion != nullptr && t->completion->fd >= 0 ? 1 : 0;
    if (out_fds != nullptr && max_fds > 0 && total != 0) {
        out_fds[0] = t->completion->fd;
    }
#ifdef CROWDB_HAVE_LIBURING
    auto *uring = t->store_bundle == nullptr ? nullptr : t->store_bundle->uring.get();
    if (uring != nullptr) {
        const size_t room  = max_fds > total ? max_fds - total : 0;
        const size_t count = uring->eventfds(out_fds == nullptr ? nullptr : out_fds + total, room);
        return total + count;
    }
#endif
    return total;
}

ct_uring *ct_uring_create(uint32_t entries)
{
#ifdef CROWDB_HAVE_LIBURING
    auto                     handle = std::make_unique<ct_uring>();
    crowdb::common::Topology topology;
    topology.pipelines.push_back({.entries = entries == 0 ? 256U : entries});
    handle->engine = std::make_unique<crowdb::common::DiskIOUring>(std::move(topology));
    if (!handle->engine->valid()) {
        return nullptr;
    }
    return handle.release();
#else
    (void)entries;
    return nullptr;
#endif
}

void ct_uring_destroy(ct_uring *uring)
{
    delete uring;
}

int32_t ct_uring_register_fd(ct_uring *uring, int32_t fd)
{
#ifdef CROWDB_HAVE_LIBURING
    if (uring == nullptr || uring->engine == nullptr || fd < 0) {
        return -EINVAL;
    }
    uring->engine->register_fd(fd);
    return 0;
#else
    (void)uring;
    (void)fd;
    return -ENOSYS;
#endif
}

void ct_uring_unregister_fd(ct_uring *uring, int32_t fd)
{
#ifdef CROWDB_HAVE_LIBURING
    if (uring != nullptr && uring->engine != nullptr) {
        uring->engine->unregister_fd(fd);
    }
#else
    (void)uring;
    (void)fd;
#endif
}

void ct_uring_submit_read(ct_uring *uring, int32_t fd, uint8_t *buf, size_t len, uint64_t offset,
                          ct_uring_callback callback, void *context)
{
#ifdef CROWDB_HAVE_LIBURING
    if (uring != nullptr && uring->engine != nullptr) {
        uring->engine->submit_read(fd, buf, len, static_cast<off_t>(offset),
                                   [callback, context](int result) { callback(context, result); });
        return;
    }
#else
    (void)uring;
    (void)fd;
    (void)buf;
    (void)len;
    (void)offset;
#endif
    callback(context, -ENOSYS);
}

void ct_uring_submit_writev(ct_uring *uring, int32_t fd, const uint8_t *const *bases, const size_t *lengths,
                            size_t count, uint64_t offset, ct_uring_callback callback, void *context)
{
#ifdef CROWDB_HAVE_LIBURING
    if (uring != nullptr && uring->engine != nullptr) {
        std::vector<struct iovec> iov(count);
        for (size_t i = 0; i < count; ++i) {
            iov[i].iov_base = const_cast<uint8_t *>(bases[i]);
            iov[i].iov_len  = lengths[i];
        }
        uring->engine->submit_writev(fd, iov.data(), iov.size(), static_cast<off_t>(offset),
                                     [callback, context](int result) { callback(context, result); });
        return;
    }
#else
    (void)uring;
    (void)fd;
    (void)bases;
    (void)lengths;
    (void)count;
    (void)offset;
#endif
    callback(context, -ENOSYS);
}

void ct_uring_submit_sync(ct_uring *uring, int32_t fd, int32_t data_only, ct_uring_callback callback, void *context)
{
#ifdef CROWDB_HAVE_LIBURING
    if (uring != nullptr && uring->engine != nullptr) {
        uring->engine->submit_fsync(fd, data_only != 0, [callback, context](int result) { callback(context, result); });
        return;
    }
#else
    (void)uring;
    (void)fd;
    (void)data_only;
#endif
    callback(context, -ENOSYS);
}

static ct_status scan_with_budget(ct_tree *t, const uint8_t *prefix, size_t plen, const uint8_t *start_key,
                                  size_t sklen, int has_start_bound, int start_inclusive, const uint8_t *end_key,
                                  size_t elen, size_t limit, size_t byte_budget, int keys_only, uint64_t deadline_ms,
                                  int include_tombstones, ct_buf *out_entries, uint64_t *out_count, int32_t *truncated,
                                  bool strict_byte_budget)
try {
    if (t == nullptr || out_entries == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    // R57: pack the wire format directly in the engine's consider lambda
    // (ScanPackedBuf), then transfer ownership via release() — no
    // std::vector<scan_entry> intermediate, no make_buf malloc+memcpy.
    ScanPackedBuf packed;
    size_t        count = 0;
    bool          tr    = false;
    Status        s     = t->tree->scan(
        Slice(reinterpret_cast<const char *>(prefix), plen), Slice(reinterpret_cast<const char *>(start_key), sklen),
        Slice(reinterpret_cast<const char *>(end_key), elen), limit, byte_budget, keys_only != 0, deadline_ms, nullptr,
        &tr, include_tombstones != 0, &packed, &count, has_start_bound != 0, start_inclusive != 0, strict_byte_budget);
    if (!s.ok()) {
        return to_status(s);
    }
    size_t sz = packed.size();
    if (sz > 0) {
        out_entries->data = packed.release();
        out_entries->len  = sz;
    }
    else {
        out_entries->data = nullptr;
        out_entries->len  = 0;
    }
    if (out_count != nullptr) {
        *out_count = count;
    }
    if (truncated != nullptr) {
        *truncated = tr ? 1 : 0;
    }
    return static_cast<ct_status>(Code::kOk);
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

ct_status ct_scan(ct_tree *t, const uint8_t *prefix, size_t plen, const uint8_t *start_key, size_t sklen,
                  int has_start_bound, int start_inclusive, const uint8_t *end_key, size_t elen, size_t limit,
                  size_t byte_budget, int keys_only, uint64_t deadline_ms, int include_tombstones, ct_buf *out_entries,
                  uint64_t *out_count, int32_t *truncated)
{
    return scan_with_budget(t, prefix, plen, start_key, sklen, has_start_bound, start_inclusive, end_key, elen, limit,
                            byte_budget, keys_only, deadline_ms, include_tombstones, out_entries, out_count, truncated,
                            false);
}

ct_status ct_scan_strict(ct_tree *t, const uint8_t *prefix, size_t plen, const uint8_t *start_key, size_t sklen,
                         int has_start_bound, int start_inclusive, const uint8_t *end_key, size_t elen, size_t limit,
                         size_t byte_budget, int keys_only, uint64_t deadline_ms, int include_tombstones,
                         ct_buf *out_entries, uint64_t *out_count, int32_t *truncated)
{
    if (byte_budget == 0) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return scan_with_budget(t, prefix, plen, start_key, sklen, has_start_bound, start_inclusive, end_key, elen, limit,
                            byte_budget, keys_only, deadline_ms, include_tombstones, out_entries, out_count, truncated,
                            true);
}

ct_status ct_seek_reverse(ct_tree *t, const uint8_t *start_key, size_t sklen, int start_inclusive,
                          const uint8_t *begin_key, size_t bklen, int32_t *found, ct_buf *out_key, uint64_t *out_slot,
                          ct_buf *out_value)
{
    if (t == nullptr || found == nullptr || out_key == nullptr || out_slot == nullptr || out_value == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    scan_entry entry;
    bool       present = false;
    Status status = t->tree->seek_reverse(Slice(reinterpret_cast<const char *>(start_key), sklen), start_inclusive != 0,
                                          Slice(reinterpret_cast<const char *>(begin_key), bklen), &entry, &present);
    if (!status.ok()) {
        return to_status(status);
    }
    *found = present ? 1 : 0;
    if (!present) {
        *out_key   = make_buf(nullptr, 0);
        *out_value = make_buf(nullptr, 0);
        *out_slot  = 0;
        return static_cast<ct_status>(Code::kOk);
    }
    *out_key   = make_buf(entry.key.data(), entry.key.size());
    *out_value = make_buf(entry.value.data(), entry.value.size());
    *out_slot  = entry.slot;
    return static_cast<ct_status>(Code::kOk);
}

ct_status ct_scan_reverse(ct_tree *t, const uint8_t *start_key, size_t sklen, int has_start_bound, int start_inclusive,
                          const uint8_t *begin_key, size_t bklen, size_t limit, size_t byte_budget, ct_buf *out_entries,
                          uint64_t *out_count, int32_t *truncated)
{
    if (t == nullptr || out_entries == nullptr || out_count == nullptr || truncated == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::vector<scan_entry> entries;
    bool                    was_truncated = false;
    Status status = t->tree->scan_reverse(Slice(reinterpret_cast<const char *>(start_key), sklen), has_start_bound != 0,
                                          start_inclusive != 0, Slice(reinterpret_cast<const char *>(begin_key), bklen),
                                          limit, byte_budget, &entries, &was_truncated);
    if (!status.ok()) {
        return to_status(status);
    }
    ScanPackedBuf packed;
    for (const scan_entry &entry : entries) {
        packed.pack_u32(static_cast<uint32_t>(entry.key.size()));
        packed.append(Slice(entry.key));
        packed.pack_u64(entry.slot);
        packed.push_back(0);
        packed.pack_u32(static_cast<uint32_t>(entry.value.size()));
        packed.append(Slice(entry.value));
    }
    out_entries->len  = packed.size();
    out_entries->data = packed.release();
    *out_count        = entries.size();
    *truncated        = was_truncated ? 1 : 0;
    return static_cast<ct_status>(Code::kOk);
}

// ── Snapshot view + iterator ──────────────────────────────────────

ct_status ct_snapshot_view(ct_tree *t, ct_view **out)
try {
    if (t == nullptr || out == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    *out    = nullptr;
    auto v  = std::make_unique<ct_view>();
    v->snap = t->tree->snapshot_view();
    *out    = v.release();
    return static_cast<ct_status>(Code::kOk);
}
catch (const SnapshotReadError &error) {
    return static_cast<ct_status>(error.code());
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

uint64_t ct_view_at_slot(const ct_view *v)
{
    return v == nullptr ? 0 : v->snap->at_slot();
}

ct_status ct_view_iter(ct_view *v, ct_iter **out)
try {
    if (v == nullptr || out == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    *out     = nullptr;
    auto it  = std::make_unique<ct_iter>();
    it->snap = v->snap;
    it->pos  = 0;
    *out     = it.release();
    return static_cast<ct_status>(Code::kOk);
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

ct_status ct_iter_next(ct_iter *it, ct_buf *key, uint64_t *slot, uint8_t *kind, ct_buf *value, int32_t *valid)
try {
    if (it == nullptr || valid == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    *valid              = 0;
    const auto &entries = it->snap->entries();
    if (it->pos >= entries.size()) {
        *valid = 0;
        return static_cast<ct_status>(Code::kOk);
    }
    const leaf_entry &e = entries[it->pos];
    CellView          cv{Slice(e.cell)};
    auto              returned_key   = key != nullptr ? make_buf(e.key.data(), e.key.size()) : ct_buf{};
    const auto        bytes          = cv.value();
    auto              returned_value = value != nullptr ? make_buf(bytes.data(), bytes.size()) : ct_buf{};
    if ((returned_key.len != 0 && returned_key.data == nullptr) ||
        (returned_value.len != 0 && returned_value.data == nullptr)) {
        ct_free_buf(&returned_key);
        ct_free_buf(&returned_value);
        return static_cast<ct_status>(Code::kResourceExhausted);
    }
    if (key != nullptr) {
        *key = returned_key;
    }
    if (slot != nullptr) {
        *slot = cv.slot();
    }
    if (kind != nullptr) {
        *kind = cv.is_tombstone() ? 1 : 0;
    }
    if (value != nullptr) {
        *value = returned_value;
    }
    ++it->pos;
    *valid = 1;
    return static_cast<ct_status>(Code::kOk);
}
catch (const SnapshotReadError &error) {
    return static_cast<ct_status>(error.code());
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

void ct_iter_release(ct_iter *it)
{
    delete it;
}

void ct_view_release(ct_view *v)
{
    delete v;
}

// ── Snapshot export / import ──────────────────────────────────────

ct_status ct_snapshot_import_begin(ct_tree *t, ct_import **out)
{
    if (t == nullptr || out == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto im   = std::make_unique<ct_import>();
    im->owner = t;
    im->imp   = std::make_unique<SnapshotImport>(*t->tree);
    *out      = im.release();
    return static_cast<ct_status>(Code::kOk);
}

ct_status ct_snapshot_import_feed(ct_import *im, const uint8_t *chunk, size_t len)
{
    if (im == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(im->imp->feed(Slice(reinterpret_cast<const char *>(chunk), len)));
}

ct_status ct_snapshot_import_finish(ct_import *im, uint64_t *out_at_slot)
{
    if (im == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(im->imp->finish(out_at_slot));
}

ct_status ct_snapshot_import_finish_async(ct_import *im, ct_snapshot_import_complete complete, void *context)
try {
    if (im == nullptr || complete == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    return to_status(im->imp->finish_async([complete, context](Status result, uint64_t coverage) noexcept {
        complete(context, to_status(result), result.ok() ? coverage : 0);
    }));
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(Code::kInternal);
}

void ct_snapshot_import_end(ct_import *im)
{
    delete im;
}
