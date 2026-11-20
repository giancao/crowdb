// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// Durable form of one page: a CrowDB write frame.
//
// Compression is on-disk only: a frame body is compressed at write_page time and
// decompressed into a full frame at read_page time, so the buffer pool always
// holds uncompressed frames and in-memory access stays zero-copy. LZ4 is the
// default; when the LZ4 library is unavailable at build time the codec degrades
// to identity (store raw), so callers always work.
//
// Durable page (what a page store writes for one page):
//   [write frame header 17][Tree header 128, clear][body + trailer][footer 20]
// The Tree header is the clear part and is never compressed; the body and
// trailer are stored as LZ4 only when that is strictly smaller. The footer
// holds the CRC32C of the header and stored payload, then the owner id. A page
// larger than one write frame is cut into consecutive untransformed frames.
//
// Key work: algo enum, LZ4/none codecs, durable page encode/decode.
#pragma once

#include "crowdb-tree/status.h"

#include <cstdint>
#include <span>
#include <vector>

namespace crowdb::tree
{

enum class compress_algo : uint8_t { kNone = 0, kLz4 = 1 };

// Write frame bytes before and after the stored page.
inline constexpr size_t kDurablePageHeader   = 17;
inline constexpr size_t kDurablePageFooter   = 20;
inline constexpr size_t kDurablePageOverhead = kDurablePageHeader + kDurablePageFooter;
// Page bytes one write frame can hold.
inline constexpr size_t kDurablePagePayload = (64 * 1024) - kDurablePageOverhead;

// Footer id of a page that is not on a chunk: {0xFF, BtreePage, 0...; page id}.
struct DurablePageId
{
    uint64_t high = 0;
    uint64_t low  = 0;

    [[nodiscard]] bool operator==(const DurablePageId &) const = default;
};

[[nodiscard]] DurablePageId local_page_id(uint64_t page_id) noexcept;

// True if LZ4 was linked in this build.
[[nodiscard]] bool lz4_available();

// Durable bytes of an untransformed page: its frames' headers and footers included.
[[nodiscard]] size_t durable_page_bytes(size_t page_bytes) noexcept;

// Size of a page larger than the configured one. Its durable form stays a
// power of two: one write frame up to 64 KiB, then a power-of-two number of
// full frames.
[[nodiscard]] size_t durable_exceptional_page_bytes(size_t required) noexcept;

// Encode `frame[0,page_bytes)` into a durable page, compressing with `prefer`
// when it actually shrinks the page (else stored raw with codec none).
void encode_durable_page(const uint8_t *frame, uint32_t page_bytes, compress_algo prefer, std::vector<uint8_t> *out);

// Allocation-free encoding into a caller-owned output window of at least
// durable_page_bytes(frame.size()) bytes. Input/output must not overlap.
// Scratch includes codec-state alignment slack and may start at any address.
// The returned logical length excludes any page store alignment padding.
[[nodiscard]] size_t durable_encode_scratch_bytes(compress_algo prefer) noexcept;
Status encode_durable_page_into(std::span<const uint8_t> frame, compress_algo prefer, std::span<uint8_t> output,
                                std::span<uint8_t> scratch, uint32_t *logical_bytes);

// Finish the write frame around a freshly encoded, checksummed page of at
// most kDurablePagePayload bytes already present at kDurablePageHeader. The
// bytes after its footer are IU padding.
void finish_raw_durable_page(std::span<uint8_t> output, uint32_t frame_bytes) noexcept;

// Replace the owner id of every write frame of one durable page. The CRC does
// not cover the id. Returns false when the bytes are not that many frames.
[[nodiscard]] bool set_durable_page_id(std::span<uint8_t> blob, uint32_t logical_bytes, DurablePageId id) noexcept;

// Read the logical (raw, uncompressed) frame length recorded in a durable
// page, so a reader can size the decode buffer without knowing the
// frame geometry up front. Returns 0 if the bytes do not start a durable page.
[[nodiscard]] uint32_t durable_blob_raw_len(const uint8_t *blob, size_t blob_len);

// Read the logical (unpadded) on-disk length = every frame of the page.
// This is the value the manifest records and store_unloaded re-tags. Returns 0
// if the bytes do not start a durable page.
[[nodiscard]] uint32_t durable_blob_logical_len(const uint8_t *blob, size_t blob_len);

// True when the page is one untransformed write frame whose bytes can be borrowed.
[[nodiscard]] bool durable_page_is_raw(std::span<const uint8_t> blob) noexcept;

// Validate an untransformed single-frame page and borrow its bytes from the caller's buffer.
Status view_raw_durable_page(std::span<const uint8_t> blob, uint32_t page_bytes, std::span<const uint8_t> *frame);

// Decode a durable page back into exactly `page_bytes` at `frame_out`. Verifies
// the header, the stored-bytes CRC, the owner id and the decompressed length.
// Returns corruption on any mismatch, kInvalidArgument on a short/garbled header.
// A local owner id must name the page recorded in the Tree header; `owner`
// receives the id for callers that hold the page on a chunk.
Status decode_durable_page(const uint8_t *blob, size_t blob_len, uint8_t *frame_out, uint32_t page_bytes,
                           DurablePageId *owner = nullptr);

} // namespace crowdb::tree
