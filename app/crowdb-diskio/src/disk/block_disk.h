// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// BlockDisk owns a raw block device or its regular-file backing.
// block_size() = logical block size (from BLKSSZGET ioctl, or default 512).
// Linux-only.
#pragma once

#include "disk/disk.h"
#include "disk/types.h"

#include <memory>
#include <string>
#include <vector>

namespace crowdb::diskio
{

class BlockDisk : public Disk
{
  public:
    BlockDisk(DiskId id, const std::string &path, std::shared_ptr<IoEngine> engine, std::vector<Zone> zones,
              bool o_direct);
    ~BlockDisk() override;

    [[nodiscard]] DiskType type() const override
    {
        return type_;
    }

    [[nodiscard]] int fd() const override
    {
        return fd_;
    }

    [[nodiscard]] bool is_o_direct() const override
    {
        return o_direct_;
    }

    [[nodiscard]] size_t block_size() const override
    {
        return block_size_;
    }

    IoEngine *engine() override
    {
        return engine_.get();
    }

    [[nodiscard]] DiskId id() const override
    {
        return id_;
    }

    Zone *find_zone(uint32_t zone_index) override;

  private:
    DiskId                    id_;
    int                       fd_;
    DiskType                  type_     = DiskType::File;
    bool                      o_direct_ = false;
    size_t                    block_size_;
    std::shared_ptr<IoEngine> engine_;
};

} // namespace crowdb::diskio
