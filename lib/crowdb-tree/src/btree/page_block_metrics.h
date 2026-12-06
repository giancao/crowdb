// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include <array>
#include <atomic>
#include <cstdint>
#include <memory>

namespace crowdb::tree
{
class TreeResourceMetrics;

// Exactly one observation per physical extent or pack. The page store embeds it
// in its paid allocation owner; page views share an alias of that same owner.
class PageBlockMetricExtent
{
  public:
    PageBlockMetricExtent() = default;
    ~PageBlockMetricExtent();
    PageBlockMetricExtent(const PageBlockMetricExtent &)            = delete;
    PageBlockMetricExtent &operator=(const PageBlockMetricExtent &) = delete;
    // Ends the physical observation after an authoritative Delete acknowledgement.
    void mark_deleted() noexcept;
    void activate(const std::shared_ptr<TreeResourceMetrics> &metrics, uint64_t capacity) noexcept;
    // Follows an allocation that grew or shrank while it stays observed.
    void resize(uint64_t capacity) noexcept;

  private:
    std::weak_ptr<TreeResourceMetrics> metrics_;
    uint64_t                           capacity_ = 0;
    std::atomic<bool>                  allocated_{false};
};
} // namespace crowdb::tree
