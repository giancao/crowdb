// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "btree/flush_operation.h"

#include <atomic>
#include <memory>
#include <optional>

namespace crowdb::tree
{
namespace detail
{
// Holds a tree's split administration for one scope when it was free.
class SplitGate
{
  public:
    explicit SplitGate(std::atomic_flag &flag) : flag_(flag), held_(!flag.test_and_set(std::memory_order_acquire))
    {
    }

    ~SplitGate()
    {
        if (held_) {
            flag_.clear(std::memory_order_release);
        }
    }

    [[nodiscard]] bool held() const noexcept
    {
        return held_;
    }

  private:
    std::atomic_flag &flag_;
    bool              held_;
};
} // namespace detail

struct SplitGeneration
{
    std::shared_ptr<const TreeRoot>         expected;
    std::shared_ptr<const PublishedSources> inherited;
};

struct SplitSourceSession
{
    struct Interval
    {
        uint64_t floor    = 0;
        uint64_t frontier = 0;
    };

    // The prepared tail and the slots it carries, set when it is installed.
    std::shared_ptr<MemTable> table;
    std::optional<Interval>   interval;
    SourceWriteOptions        limits;
    uint64_t                  session  = 0;
    uint64_t                  frontier = 0;
    bool                      active   = false;

    [[nodiscard]] bool covers(uint64_t floor, uint64_t end) const noexcept;
};

struct SplitHandoff
{
    detail::FlushReservations                  reservations;
    std::shared_ptr<FlushBatch>                operation;
    std::shared_ptr<SourceAdmission::Coverage> coverage;
    FlushBatch::Maintenance                    maintenance;
    uint64_t                                   source_identity = 0;
    uint64_t                                   session         = 0;
    uint64_t                                   frontier        = 0;

    ~SplitHandoff()
    {
        reservations.seal();
    }
};
} // namespace crowdb::tree
