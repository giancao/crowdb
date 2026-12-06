// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "crowdb-common/crc32c.h"
#include "snapshot/metadata_frame.h"
#include "snapshot/root_catalog.h"

#include <gtest/gtest.h>

#include <vector>

namespace crowdb::tree::test_metadata
{
// The stored write frames of one Local metadata object.
[[nodiscard]] inline std::vector<uint8_t> framed(std::span<const uint8_t> content, snapshot::MetadataKind kind,
                                                 uint64_t identity, uint32_t *reference_crc = nullptr)
{
    std::vector<uint8_t>          output(snapshot::metadata_framed_bytes(content.size()));
    snapshot::MetadataFrameWriter writer(content.size(), snapshot::metadata_frame_id(kind, identity));
    size_t                        written  = 0;
    size_t                        consumed = 0;
    EXPECT_TRUE(writer
                    .next(output, &written,
                          [&](std::span<uint8_t> window) {
                              std::copy_n(content.begin() + static_cast<ptrdiff_t>(consumed), window.size(),
                                          window.begin());
                              consumed += window.size();
                              return Status::Ok();
                          })
                    .ok());
    EXPECT_EQ(written, output.size());
    EXPECT_TRUE(writer.complete());
    if (reference_crc != nullptr) {
        *reference_crc = writer.reference_crc();
    }
    return output;
}

// The content of stored frames; empty when they do not verify.
[[nodiscard]] inline std::vector<uint8_t> content(std::span<const uint8_t> stored, uint64_t content_bytes,
                                                  snapshot::MetadataKind kind, uint64_t identity)
{
    std::vector<uint8_t>          output;
    snapshot::MetadataFrameReader reader(content_bytes, snapshot::metadata_frame_id(kind, identity));
    const auto                    status = reader.next(stored, [&](std::span<const uint8_t> window) {
        output.insert(output.end(), window.begin(), window.end());
        return Status::Ok();
    });
    if (!status.ok() || !reader.complete()) {
        output.clear();
    }
    return output;
}

// Rewrites the committed root catalog in place with `roots` and points its
// commit record at the new content. The root count must stay the same.
inline Status rewrite_root_catalog(PageStore &device, uint32_t iu, const std::vector<snapshot::RootRecord> &roots)
{
    std::vector<snapshot::RootRecord> current;
    snapshot::CommitRecord            record;
    auto                              status = snapshot::read_root_catalog(device, iu, &current, &record);
    if (!status.ok() || current.size() != roots.size()) {
        return status.ok() ? Status::invalid_argument() : status;
    }
    std::vector<uint8_t> bytes(record.catalog_len);
    snapshot::encode_root_catalog_header(
        static_cast<uint32_t>(roots.size()),
        std::span<uint8_t, snapshot::kRootCatalogHeaderBytes>(bytes.data(), snapshot::kRootCatalogHeaderBytes));
    for (size_t i = 0; i < roots.size(); ++i) {
        snapshot::encode_root_record(
            roots[i], std::span<uint8_t, snapshot::kRootRecordBytes>(bytes.data() + snapshot::kRootCatalogHeaderBytes +
                                                                         (i * snapshot::kRootRecordBytes),
                                                                     snapshot::kRootRecordBytes));
    }
    record.catalog_crc = common::crc32c(bytes.data(), bytes.size());
    bytes              = framed(bytes, snapshot::MetadataKind::kRootCatalog, record.commit_seq);
    bytes.resize(round_up_to_iu(bytes.size(), iu));
    status = device.write_at(record.catalog_addr, bytes.data(), bytes.size());
    if (!status.ok()) {
        return status;
    }
    const auto           slot_bytes = snapshot::superblock_slot_bytes(iu);
    std::vector<uint8_t> slot(slot_bytes);
    status = snapshot::encode_commit_record_into(record, slot);
    return status.ok()
             ? device.write_at(snapshot::commit_record_slot(record.commit_seq) * slot_bytes, slot.data(), slot.size())
             : status;
}

// Replaces the record of root `root.snapshot_seq` in the committed catalog.
inline Status rewrite_root(PageStore &device, uint32_t iu, const snapshot::RootRecord &root)
{
    std::vector<snapshot::RootRecord> roots;
    auto                              status = snapshot::read_root_catalog(device, iu, &roots);
    if (!status.ok()) {
        return status;
    }
    for (auto &current : roots) {
        if (current.snapshot_seq == root.snapshot_seq) {
            current = root;
            return rewrite_root_catalog(device, iu, roots);
        }
    }
    return Status::not_found();
}
} // namespace crowdb::tree::test_metadata
