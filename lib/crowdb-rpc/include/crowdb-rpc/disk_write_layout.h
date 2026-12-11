// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#pragma once
#include <cstdint>
#include <span>

namespace crowdb::rpc
{
// Borrows the verified descriptor vector inside the frame's immutable control.
struct DiskWriteLayout
{
    const uint8_t         *holes    = nullptr;
    uint32_t               count    = 0;
    uint32_t               physical = 0;
    [[nodiscard]] uint32_t offset(uint32_t index) const noexcept;
    [[nodiscard]] uint32_t length(uint32_t index) const noexcept;
    // The single registered receive slot is private until frame dispatch.
    void expand(uint8_t *bytes) const noexcept;
};

DiskWriteLayout disk_write_layout(uint16_t type, std::span<const uint8_t> control, uint32_t wire,
                                  uint32_t limit) noexcept;
} // namespace crowdb::rpc
