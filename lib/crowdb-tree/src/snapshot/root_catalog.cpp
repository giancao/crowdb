// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "snapshot/root_catalog.h"

#include "crowdb-common/crc32c.h"
#include "snapshot/index_summary_codec.h"
#include "snapshot/metadata_frame.h"

#include <algorithm>

namespace crowdb::tree::snapshot
{
namespace
{
template <class T> T get(const uint8_t *p)
{
    T v = 0;
    for (size_t i = 0; i < sizeof(T); ++i) {
        v |= static_cast<T>(p[i]) << (8 * i);
    }
    return v;
}

template <class T> void put(uint8_t *p, T value)
{
    for (size_t i = 0; i < sizeof(T); ++i) {
        p[i] = static_cast<uint8_t>(value >> (8 * i));
    }
}
} // namespace

Status encode_commit_record_into(const CommitRecord &record, std::span<uint8_t> slot)
{
    if (slot.size() < kCommitRecordSlotBytes) {
        return Status::invalid_argument();
    }
    // The fields are written at their place inside the frame.
    auto *output = slot.data() + crowdb::protocol::kFrameHeaderBytes;
    put(output, kCommitRecordMagic);
    put(output + 4, kFormatVersion);
    put(output + 8, record.commit_seq);
    put(output + 16, record.catalog_addr);
    put(output + 24, record.catalog_len);
    put(output + 28, record.catalog_crc);
    const auto framed = write_metadata_frame(
        {output, kCommitRecordContentBytes},
        metadata_frame_id(MetadataKind::kCommitRecord, commit_record_slot(record.commit_seq)), slot);
    std::ranges::fill(slot.subspan(framed), uint8_t{0});
    return Status::Ok();
}

bool decode_commit_record(std::span<const uint8_t> input, uint64_t slot, CommitRecord *out, bool *unsupported)
{
    const auto content = read_metadata_frame(input, metadata_frame_id(MetadataKind::kCommitRecord, slot));
    if (content.size() != kCommitRecordContentBytes || out == nullptr ||
        get<uint32_t>(content.data()) != kCommitRecordMagic) {
        return false;
    }
    if (get<uint32_t>(content.data() + 4) != kFormatVersion) {
        if (unsupported != nullptr) {
            *unsupported = true;
        }
        return false;
    }
    const CommitRecord record{.commit_seq   = get<uint64_t>(content.data() + 8),
                              .catalog_addr = get<uint64_t>(content.data() + 16),
                              .catalog_len  = get<uint32_t>(content.data() + 24),
                              .catalog_crc  = get<uint32_t>(content.data() + 28)};
    if (record.commit_seq == 0 || commit_record_slot(record.commit_seq) != slot ||
        record.catalog_len < kRootCatalogHeaderBytes ||
        (record.catalog_len - kRootCatalogHeaderBytes) % kRootRecordBytes != 0) {
        return false;
    }
    *out = record;
    return true;
}

void encode_root_catalog_header(uint32_t roots, std::span<uint8_t, kRootCatalogHeaderBytes> output)
{
    put(output.data(), kRootCatalogMagic);
    put(output.data() + 4, roots);
}

bool decode_root_catalog_header(std::span<const uint8_t, kRootCatalogHeaderBytes> input, uint32_t *roots)
{
    if (get<uint32_t>(input.data()) != kRootCatalogMagic) {
        return false;
    }
    *roots = get<uint32_t>(input.data() + 4);
    return true;
}

void encode_root_record(const RootRecord &root, std::span<uint8_t, kRootRecordBytes> output)
{
    auto *p = output.data();
    put(p, root.snapshot_seq);
    put(p + 8, root.root_page_id);
    put(p + 16, root.last_applied_slot);
    put(p + 24, root.next_page_id);
    put(p + 32, root.commit_time_ms);
    put(p + 40, root.segdir_addr);
    put(p + 48, root.segdir_len);
    put(p + 52, root.segdir_crc);
    put(p + 56, root.leaf_count);
    put(p + 64, root.inner_count);
    put(p + 72, root.summaries_addr);
    put(p + 80, root.summaries_len);
    put(p + 84, root.summaries_crc);
    put(p + 88, root.segment_slots);
    if (root.root_summary) {
        encode_index_summary(p + 92, 1, *root.root_summary);
        put(p + 124, uint32_t{0});
    }
    else {
        std::ranges::fill(output.subspan<92>(), uint8_t{0});
    }
}

bool decode_root_record(std::span<const uint8_t, kRootRecordBytes> input, RootRecord *out)
{
    const auto  *p = input.data();
    IndexSummary root_summary;
    uint32_t     has_root_summary;
    if (out == nullptr || !decode_index_summary(p + 92, &has_root_summary, &root_summary) || has_root_summary > 1 ||
        (has_root_summary == 0 && root_summary.exact) || get<uint32_t>(p + 124) != 0) {
        return false;
    }
    out->snapshot_seq      = get<uint64_t>(p);
    out->root_page_id      = get<uint64_t>(p + 8);
    out->last_applied_slot = get<uint64_t>(p + 16);
    out->next_page_id      = get<uint64_t>(p + 24);
    out->commit_time_ms    = get<uint64_t>(p + 32);
    out->segdir_addr       = get<uint64_t>(p + 40);
    out->segdir_len        = get<uint32_t>(p + 48);
    out->segdir_crc        = get<uint32_t>(p + 52);
    out->leaf_count        = get<uint64_t>(p + 56);
    out->inner_count       = get<uint64_t>(p + 64);
    out->summaries_addr    = get<uint64_t>(p + 72);
    out->summaries_len     = get<uint32_t>(p + 80);
    out->summaries_crc     = get<uint32_t>(p + 84);
    out->segment_slots     = get<uint32_t>(p + 88);
    out->root_summary      = has_root_summary != 0 ? std::optional(root_summary) : std::nullopt;
    return out->snapshot_seq != 0;
}

namespace
{
// Reads and verifies one commit record's catalog. Returns false when the
// catalog does not verify; I/O errors are reported through `status`.
bool read_catalog(const PageStore &store, uint32_t iu, const CommitRecord &record, std::vector<RootRecord> *out,
                  Status *status)
{
    const auto bytes = round_up_to_iu(metadata_framed_bytes(record.catalog_len), iu);
    if (record.catalog_addr < region_base_for(iu) || record.catalog_addr % iu != 0 ||
        record.catalog_addr > store.size() || bytes > store.size() - record.catalog_addr) {
        return false;
    }
    std::vector<uint8_t> framed(bytes);
    *status = store.read_at(record.catalog_addr, framed.data(), framed.size());
    if (!status->ok()) {
        return false;
    }
    std::vector<uint8_t> content;
    content.reserve(record.catalog_len);
    MetadataFrameReader reader(record.catalog_len, metadata_frame_id(MetadataKind::kRootCatalog, record.commit_seq));
    const auto          read  = reader.next(framed, [&](std::span<const uint8_t> piece) {
        content.insert(content.end(), piece.begin(), piece.end());
        return Status::Ok();
    });
    uint32_t            count = 0;
    if (!read.ok() || !reader.complete() || content.size() != record.catalog_len ||
        crowdb::common::crc32c(content.data(), content.size()) != record.catalog_crc ||
        !decode_root_catalog_header(
            std::span<const uint8_t, kRootCatalogHeaderBytes>(content.data(), kRootCatalogHeaderBytes), &count) ||
        root_catalog_bytes(count) != record.catalog_len) {
        return false;
    }
    out->clear();
    for (uint32_t i = 0; i < count; ++i) {
        RootRecord root;
        if (!decode_root_record(std::span<const uint8_t, kRootRecordBytes>(content.data() + kRootCatalogHeaderBytes +
                                                                               (size_t{i} * kRootRecordBytes),
                                                                           kRootRecordBytes),
                                &root) ||
            root.snapshot_seq > record.commit_seq || (!out->empty() && out->back().snapshot_seq >= root.snapshot_seq)) {
            return false;
        }
        out->push_back(root);
    }
    return true;
}
} // namespace

Status read_root_catalog(const PageStore &store, uint32_t iu, std::vector<RootRecord> *out, CommitRecord *record)
{
    const uint64_t            slot_bytes = superblock_slot_bytes(iu);
    std::vector<CommitRecord> records;
    out->clear();
    for (const uint64_t index : {uint64_t{0}, uint64_t{1}}) {
        const uint64_t slot = index * slot_bytes;
        if (slot + slot_bytes > store.size()) {
            continue;
        }
        std::vector<uint8_t> buf(slot_bytes);
        Status               status = store.read_at(slot, buf.data(), buf.size());
        if (status.code() == Code::kNotFound) {
            // A growing block file may not have written the other slot yet.
            continue;
        }
        if (!status.ok()) {
            return status;
        }
        CommitRecord decoded;
        bool         unsupported = false;
        if (decode_commit_record(buf, index, &decoded, &unsupported)) {
            records.push_back(decoded);
        }
        else if (unsupported) {
            return Status::not_supported("unsupported local commit record format");
        }
    }
    if (records.empty()) {
        return Status::Ok();
    }
    const auto &latest = *std::ranges::max_element(records, {}, &CommitRecord::commit_seq);
    Status      status;
    if (!read_catalog(store, iu, latest, out, &status)) {
        out->clear();
        return status.ok() ? Status::corruption("invalid committed root catalog") : status;
    }
    if (record != nullptr) {
        *record = latest;
    }
    return Status::Ok();
}

} // namespace crowdb::tree::snapshot
