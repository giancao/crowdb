// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "crowdb-common/crc32c.h"
#include "crowdb-protocol/frame.h"
#include "crowdb-tree/status.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <span>

namespace crowdb::tree::snapshot
{
// Local metadata is stored as PageIndex write frames around its unchanged
// content. A reader derives the owner id from the structure that refers to
// the data, before reading it.
enum class MetadataKind : uint8_t {
    kCommitRecord = 1, // identity: the commit record slot index
    kSegment      = 2, // identity: the mapping segment index
    kDirectory    = 3, // identity: 0
    kSummaries    = 4, // identity: 0
    kRootCatalog  = 5, // identity: the commit sequence that wrote it
};

[[nodiscard]] constexpr crowdb::protocol::FrameChunkId metadata_frame_id(MetadataKind kind, uint64_t identity) noexcept
{
    return crowdb::protocol::local_frame_id((static_cast<uint64_t>(crowdb::protocol::FrameType::PageIndex) << 48U) |
                                                (static_cast<uint64_t>(kind) << 40U),
                                            identity);
}

// Bytes that `content` bytes occupy as consecutive write frames. Content
// beyond one frame is cut by raw bytes; the referring structure keeps its length.
[[nodiscard]] constexpr uint64_t metadata_framed_bytes(uint64_t content) noexcept
{
    constexpr uint64_t payload  = crowdb::protocol::kMaxFramePayloadBytes;
    constexpr uint64_t overhead = crowdb::protocol::kFrameHeaderBytes + crowdb::protocol::kFrameFooterBytes;
    return content + (((content + payload - 1) / payload) * overhead);
}

// Emits the write frames of one metadata object across output windows of any
// size. Content is produced in place by the caller; nothing is buffered
// beyond one header or footer.
class MetadataFrameWriter
{
  public:
    MetadataFrameWriter(uint64_t content_bytes, crowdb::protocol::FrameChunkId id) noexcept;

    [[nodiscard]] bool complete() const noexcept
    {
        return content_ == 0 && phase_ == Phase::kHeader && piece_size_ == 0;
    }

    // Once complete, CRC of the concatenated frame headers and stored payloads.
    [[nodiscard]] uint32_t reference_crc() const noexcept
    {
        return reference_crc_;
    }

    // `fill(std::span<uint8_t>)` writes the next content bytes into the whole
    // span and returns a Status. Stops when the window is full or the object ends.
    template <class Fill> Status next(std::span<uint8_t> output, size_t *written, Fill &&fill)
    {
        *written = 0;
        while (*written < output.size() && !complete()) {
            if (phase_ == Phase::kHeader && piece_size_ == 0) {
                begin_frame();
            }
            if (phase_ != Phase::kPayload) {
                const auto count = std::min(piece_size_ - piece_offset_, output.size() - *written);
                std::copy_n(piece_.data() + piece_offset_, count, output.data() + *written);
                piece_offset_ += count;
                *written += count;
                if (piece_offset_ == piece_size_) {
                    piece_size_   = 0;
                    piece_offset_ = 0;
                    phase_        = phase_ == Phase::kHeader ? Phase::kPayload : Phase::kHeader;
                }
                continue;
            }
            const auto count  = static_cast<size_t>(std::min<uint64_t>(frame_, output.size() - *written));
            const auto window = output.subspan(*written, count);
            if (auto status = fill(window); !status.ok()) {
                return status;
            }
            crc_ = crowdb::common::crc32c_update(crc_, window.data(), window.size());
            frame_ -= count;
            content_ -= count;
            *written += count;
            if (frame_ == 0) {
                end_frame();
            }
        }
        return Status::Ok();
    }

  private:
    enum class Phase : uint8_t { kHeader, kPayload, kFooter };

    void begin_frame() noexcept;
    void end_frame() noexcept;

    crowdb::protocol::FrameChunkId                           id_;
    uint64_t                                                 write_time_ = 0;
    uint64_t                                                 content_    = 0;
    uint64_t                                                 frame_      = 0;
    std::array<uint8_t, crowdb::protocol::kFrameFooterBytes> piece_{};
    size_t                                                   piece_size_    = 0;
    size_t                                                   piece_offset_  = 0;
    uint32_t                                                 crc_           = 0;
    size_t                                                   covered_bytes_ = 0;
    uint32_t                                                 reference_crc_ = 0;
    Phase                                                    phase_         = Phase::kHeader;
};

// Verifies the write frames of one metadata object read as windows of any
// size and hands the content to the caller. Content is delivered before its
// frame's CRC is checked: it is valid only once complete() holds.
class MetadataFrameReader
{
  public:
    MetadataFrameReader(uint64_t content_bytes, crowdb::protocol::FrameChunkId id) noexcept;

    [[nodiscard]] bool complete() const noexcept
    {
        return !failed_ && content_ == 0 && phase_ == Phase::kHeader && piece_offset_ == 0;
    }

    [[nodiscard]] uint32_t reference_crc() const noexcept
    {
        return reference_crc_;
    }

    // `sink(std::span<const uint8_t>)` consumes content bytes and returns a
    // Status. Bytes after the last frame, such as IU padding, are ignored.
    template <class Sink> Status next(std::span<const uint8_t> input, Sink &&sink)
    {
        while (!input.empty() && !failed_ && !complete()) {
            if (phase_ != Phase::kPayload) {
                const auto size  = phase_ == Phase::kHeader ? crowdb::protocol::kFrameHeaderBytes
                                                            : crowdb::protocol::kFrameFooterBytes;
                const auto count = std::min(size - piece_offset_, input.size());
                std::copy_n(input.data(), count, piece_.data() + piece_offset_);
                piece_offset_ += count;
                input = input.subspan(count);
                if (piece_offset_ == size) {
                    piece_offset_ = 0;
                    if (!(phase_ == Phase::kHeader ? begin_frame() : end_frame())) {
                        failed_ = true;
                    }
                }
                continue;
            }
            const auto count = static_cast<size_t>(std::min<uint64_t>(frame_, input.size()));
            if (auto status = sink(input.first(count)); !status.ok()) {
                failed_ = true;
                return status;
            }
            crc_ = crowdb::common::crc32c_update(crc_, input.data(), count);
            frame_ -= count;
            content_ -= count;
            input = input.subspan(count);
            if (frame_ == 0) {
                phase_ = Phase::kFooter;
            }
        }
        return failed_ ? Status::corruption("local metadata frame") : Status::Ok();
    }

  private:
    enum class Phase : uint8_t { kHeader, kPayload, kFooter };

    [[nodiscard]] bool begin_frame() noexcept;
    [[nodiscard]] bool end_frame() noexcept;

    crowdb::protocol::FrameChunkId                           id_;
    uint64_t                                                 content_ = 0;
    uint64_t                                                 frame_   = 0;
    std::array<uint8_t, crowdb::protocol::kFrameFooterBytes> piece_{};
    size_t                                                   piece_offset_  = 0;
    uint32_t                                                 crc_           = 0;
    size_t                                                   covered_bytes_ = 0;
    uint32_t                                                 reference_crc_ = 0;
    Phase                                                    phase_         = Phase::kHeader;
    bool                                                     failed_        = false;
};

// One metadata object that fits a single frame, written into `output`.
// Returns the framed length; `output` needs metadata_framed_bytes(content.size()).
[[nodiscard]] size_t write_metadata_frame(std::span<const uint8_t> content, crowdb::protocol::FrameChunkId id,
                                          std::span<uint8_t> output, uint32_t *frame_crc = nullptr) noexcept;

// The content of a single-frame metadata object at the start of `input`.
// Empty when the bytes are not that object's frame.
[[nodiscard]] std::span<const uint8_t> read_metadata_frame(std::span<const uint8_t>       input,
                                                           crowdb::protocol::FrameChunkId id,
                                                           uint32_t                      *frame_crc = nullptr) noexcept;
} // namespace crowdb::tree::snapshot
