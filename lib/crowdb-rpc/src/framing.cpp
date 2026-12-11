// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-rpc/framing.h"

#include "crowdb-rpc/buffer.h"
#include "crowdb-rpc/connection.h"

#include <cassert>
#include <cstdlib>
#include <new>

namespace crowdb::rpc
{

Frame::~Frame()
{
    if (release_callback != nullptr) {
        release_callback(release_context, data_buf);
    }
    if (data_buf != nullptr) {
        data_buf->release();
    }
    if (tcp_request_cache_bytes != 0) {
        connection_owner->release_request_cache_bytes(tcp_request_cache_bytes);
    }
}

// extract_control_fields is implemented in message.cpp (needs flatbuffer
// generated headers not available here).

// ── Header serialize/parse (little-endian, field-by-field) ────────

void serialize_header(uint8_t *buf, const Header &h)
{
    buf[0]  = static_cast<uint8_t>(h.magic & 0xFF);
    buf[1]  = static_cast<uint8_t>(h.magic >> 8);
    buf[2]  = static_cast<uint8_t>(h.msg_type & 0xFF);
    buf[3]  = static_cast<uint8_t>(h.msg_type >> 8);
    buf[4]  = static_cast<uint8_t>(h.msg_size & 0xFF);
    buf[5]  = static_cast<uint8_t>(h.msg_size >> 8);
    buf[6]  = static_cast<uint8_t>(h.msg_size >> 16);
    buf[7]  = static_cast<uint8_t>(h.msg_size >> 24);
    buf[8]  = static_cast<uint8_t>(h.data_size & 0xFF);
    buf[9]  = static_cast<uint8_t>(h.data_size >> 8);
    buf[10] = static_cast<uint8_t>(h.data_size >> 16);
    buf[11] = static_cast<uint8_t>(h.data_size >> 24);
    buf[12] = h.msg_offset;
    buf[13] = h.flags;
}

Header parse_header(const uint8_t *buf)
{
    Header h;
    h.magic      = static_cast<uint16_t>(buf[0]) | (static_cast<uint16_t>(buf[1]) << 8);
    h.msg_type   = static_cast<uint16_t>(buf[2]) | (static_cast<uint16_t>(buf[3]) << 8);
    h.msg_size   = static_cast<uint32_t>(buf[4]) | (static_cast<uint32_t>(buf[5]) << 8) |
                   (static_cast<uint32_t>(buf[6]) << 16) | (static_cast<uint32_t>(buf[7]) << 24);
    h.data_size  = static_cast<uint32_t>(buf[8]) | (static_cast<uint32_t>(buf[9]) << 8) |
                   (static_cast<uint32_t>(buf[10]) << 16) | (static_cast<uint32_t>(buf[11]) << 24);
    h.msg_offset = buf[12];
    h.flags      = buf[13];
    return h;
}

// ── FrameParser ───────────────────────────────────────────────────

FrameParser::FrameParser(uint32_t max_data_size) : max_data_size_(max_data_size)
{
    reset();
}

void FrameParser::reset()
{
    disk_layout_     = {};
    physical_offset_ = 0;
    next_hole_       = 0;
    state_           = ParseState::ReadingHeader;
    error_           = FramingError::None;
    header_offset_   = 0;
    control_offset_  = 0;
    data_offset_     = 0;
    frame_.reset();
}

FramingError FrameParser::validate_header() const
{
    if (header_.magic != MAGIC) {
        return FramingError::BadMagic;
    }
    if (header_.msg_offset < HEADER_SIZE) {
        return FramingError::BadOffset;
    }
    if (header_.data_size > max_data_size_) {
        return FramingError::DataTooLarge;
    }
    return FramingError::None;
}

Frame *FrameParser::yield_frame()
{
    assert(frame_ != nullptr);
    frame_->header               = header_;
    frame_->request_id           = parsed_request_id_;
    frame_->rpc_create_nano      = parsed_rpc_create_nano_;
    frame_->response_create_nano = parsed_response_create_nano_;
    Frame *out                   = frame_.release();

    // Reset for the next frame.
    disk_layout_                 = {};
    physical_offset_             = 0;
    next_hole_                   = 0;
    state_                       = ParseState::ReadingHeader;
    header_offset_               = 0;
    control_offset_              = 0;
    data_offset_                 = 0;
    parsed_request_id_           = 0;
    parsed_rpc_create_nano_      = 0;
    parsed_response_create_nano_ = 0;

    return out;
}

FrameParser::ReadTarget FrameParser::next_read_target()
{
    switch (state_) {
    case ParseState::ReadingHeader:
        return {.ptr = header_buf_ + header_offset_, .len = HEADER_SIZE - header_offset_};
    case ParseState::ReadingControl:
        return {.ptr = frame_->control.data() + control_offset_, .len = header_.msg_size - control_offset_};
    case ParseState::ReadingData:
        if (auto *data = frame_->data_buf; data != nullptr) {
            const uint32_t data_end = (disk_layout_.physical != 0U) ? disk_layout_.physical : header_.data_size;
            const uint32_t end      = next_hole_ < disk_layout_.count ? disk_layout_.offset(next_hole_) : data_end;
            return {.ptr = data->data + physical_offset_, .len = end - physical_offset_};
        }
        return {.ptr = nullptr, .len = 0};
    }
    return {.ptr = nullptr, .len = 0};
}

Frame *FrameParser::advance(uint32_t bytes_read)
{
    if (error_ != FramingError::None) {
        return nullptr;
    }

    switch (state_) {
    case ParseState::ReadingHeader: {
        header_offset_ += bytes_read;
        if (header_offset_ < HEADER_SIZE) {
            return nullptr; // need more header bytes
        }
        // Header complete — parse and validate.
        header_ = parse_header(header_buf_);
        error_  = validate_header();
        if (error_ != FramingError::None) {
            return nullptr;
        }
        frame_ = std::make_unique<Frame>();
        if (header_.msg_size == 0) {
            // No control message.
            parsed_request_id_           = 0;
            parsed_rpc_create_nano_      = 0;
            parsed_response_create_nano_ = 0;
            if (header_.data_size == 0) {
                // Control-only, data-less frame (e.g. one-way ping).
                return yield_frame();
            }
            // Data-only frame (no control message).
            if (pool_ != nullptr) {
                frame_->data_buf = pool_->alloc(header_.data_size);
            }
            if (frame_->data_buf == nullptr) {
                error_ = FramingError::DataTooLarge;
                return nullptr;
            }
            state_ = ParseState::ReadingData;
        }
        else {
            frame_->control.resize(header_.msg_size);
            control_offset_ = 0;
            state_          = ParseState::ReadingControl;
        }
        return nullptr;
    }

    case ParseState::ReadingControl: {
        control_offset_ += bytes_read;
        if (control_offset_ < header_.msg_size) {
            return nullptr; // need more control bytes
        }
        // Control complete — extract fields.
        extract_control_fields(frame_->control.data(), header_.msg_size, parsed_request_id_, parsed_rpc_create_nano_,
                               parsed_response_create_nano_);
        if (header_.data_size == 0) {
            // Control-only frame.
            return yield_frame();
        }
        disk_layout_ = disk_write_layout(header_.msg_type, frame_->control, header_.data_size, max_data_size_);
        if (pool_ != nullptr) {
            frame_->data_buf = (disk_layout_.physical != 0U) ? pool_->alloc_disk_write(disk_layout_.physical)
                                                             : pool_->alloc(header_.data_size);
        }
        if (frame_->data_buf == nullptr) {
            error_ = FramingError::DataTooLarge;
            return nullptr;
        }
        state_ = ParseState::ReadingData;
        return nullptr;
    }

    case ParseState::ReadingData: {
        data_offset_ += bytes_read;
        auto *data = frame_->data_buf;
        if (data == nullptr) {
            return nullptr;
        }
        physical_offset_ += bytes_read;
        if (next_hole_ < disk_layout_.count && physical_offset_ == disk_layout_.offset(next_hole_)) {
            const auto length = disk_layout_.length(next_hole_++);
            std::memset(data->data + physical_offset_, 0, length);
            physical_offset_ += length;
        }
        if (data_offset_ < header_.data_size) {
            return nullptr; // need more data bytes
        }
        // Frame complete — set len so consumers know how much data is valid.
        data->len = physical_offset_;
        return yield_frame();
    }
    }
    return nullptr;
}

} // namespace crowdb::rpc
