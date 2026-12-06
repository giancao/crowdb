// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "c_api_internal.h"
#include "crowdb-tree/page_store/page_disk_store.h"
#include "snapshot/metadata_frame.h"
#include "snapshot/root_catalog.h"

namespace
{
using namespace crowdb::tree;

Status medium_status(ct_status code)
{
    switch (static_cast<Code>(code)) {
    case Code::kOk:
        return Status::Ok();
    case Code::kNotFound:
        return Status::not_found();
    case Code::kResourceExhausted:
        return Status::resource_exhausted();
    case Code::kCorruption:
        return Status::corruption();
    case Code::kUnavailable:
        return Status::unavailable();
    default:
        return Status::io_error("local block medium");
    }
}

class LocalMedium final : public PageStoreMedium
{
  public:
    explicit LocalMedium(ct_local_medium ops) : ops_(ops)
    {
    }

    ~LocalMedium() override
    {
        if (owns_context) {
            ops_.release(ops_.context);
        }
    }

    Status pwrite_at(uint64_t off, const uint8_t *buf, size_t len) override
    {
        return medium_status(ops_.write(ops_.context, off, buf, len));
    }

    Status pread_partial(uint64_t off, uint8_t *buf, size_t len, size_t *got) const override
    {
        return medium_status(ops_.read(ops_.context, off, buf, len, got));
    }

    Status fsync() override
    {
        return medium_status(ops_.sync(ops_.context));
    }

    [[nodiscard]] uint64_t size() const override
    {
        return ops_.size(ops_.context);
    }

    [[nodiscard]] std::optional<uint32_t> next_block(uint64_t first) const override
    {
        const auto found = ops_.next_block(ops_.context, first);
        return found <= UINT32_MAX ? std::optional(static_cast<uint32_t>(found)) : std::nullopt;
    }

    Status release_block(uint32_t i) override
    {
        return medium_status(ops_.delete_block(ops_.context, i));
    }

    bool owns_context = false;

  private:
    ct_local_medium ops_;
};
} // namespace

ct_status ct_page_store_open_local(const ct_local_medium *medium, uint32_t iu, uint64_t block_bytes,
                                   ct_page_store **out)
try {
    using namespace crowdb::tree;
    if (medium == nullptr || medium->context == nullptr || medium->release == nullptr || medium->read == nullptr ||
        medium->write == nullptr || medium->sync == nullptr || medium->size == nullptr ||
        medium->next_block == nullptr || medium->delete_block == nullptr || out == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    auto adapter   = std::make_shared<LocalMedium>(*medium);
    auto handle    = std::make_unique<ct_page_store>();
    handle->bundle = std::make_shared<PageStoreBundle>();
    std::unique_ptr<PageDiskStore> store;
    auto                           status = PageDiskStore::open_local_medium(adapter, iu, block_bytes, &store);
    if (!status.ok()) {
        return static_cast<ct_status>(status.code());
    }
    std::vector<snapshot::RootRecord> roots;
    snapshot::CommitRecord            commit;
    status = snapshot::read_root_catalog(*store, iu, &roots, &commit);
    if (!status.ok() || commit.commit_seq == 0) {
        return static_cast<ct_status>(status.ok() ? Code::kCorruption : status.code());
    }
    handle->bundle->store            = std::move(store);
    handle->bundle->page_store_label = "local";
    adapter->owns_context            = true;
    *out                             = handle.release();
    return 0;
}
catch (const std::bad_alloc &) {
    return static_cast<ct_status>(crowdb::tree::Code::kResourceExhausted);
}
catch (...) {
    return static_cast<ct_status>(crowdb::tree::Code::kInternal);
}

ct_status ct_local_empty_commits(uint32_t iu, uint8_t *output, size_t bytes)
{
    using namespace crowdb::tree;
    using namespace snapshot;
    if (iu == 0 || output == nullptr) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    const auto slot = superblock_slot_bytes(iu);
    if (bytes != (slot * 2) + (static_cast<uint64_t>(iu) * 2)) {
        return static_cast<ct_status>(Code::kInvalidArgument);
    }
    std::span<uint8_t> image(output, bytes);
    std::ranges::fill(image, uint8_t{0});
    std::array<uint8_t, kRootCatalogHeaderBytes> header{};
    encode_root_catalog_header(0, header);
    for (uint64_t seq = 1; seq <= 2; ++seq) {
        const auto off = (slot * 2) + ((seq - 1) * iu);
        if (write_metadata_frame(header, metadata_frame_id(MetadataKind::kRootCatalog, seq), image.subspan(off, iu)) ==
            0) {
            return static_cast<ct_status>(Code::kInvalidArgument);
        }
        auto status = encode_commit_record_into({.commit_seq   = seq,
                                                 .catalog_addr = off,
                                                 .catalog_len  = header.size(),
                                                 .catalog_crc  = crowdb::common::crc32c(header.data(), header.size())},
                                                image.subspan((seq - 1) * slot, slot));
        if (!status.ok()) {
            return static_cast<ct_status>(status.code());
        }
    }
    return 0;
}
