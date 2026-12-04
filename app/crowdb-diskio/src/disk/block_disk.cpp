// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "disk/block_disk.h"

#include <fcntl.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef __linux__
#    include <linux/fs.h>
#endif

namespace crowdb::diskio
{

namespace
{
size_t query_block_size(int fd)
{
#ifdef __linux__
    int blk_size = 0;
    if (ioctl(fd, BLKSSZGET, &blk_size) == 0 && blk_size > 0) {
        return static_cast<size_t>(blk_size);
    }
#else
    (void)fd;
#endif
    return 512; // default
}
} // namespace

BlockDisk::BlockDisk(DiskId id, const std::string &path, std::shared_ptr<IoEngine> engine, std::vector<Zone> zones,
                     bool o_direct)
    : id_(id),
      engine_(std::move(engine))
{
    // Linux keeps this raw-device claim until the retired descriptor closes.
    int flags = O_RDWR | O_NOFOLLOW | O_EXCL;
#ifdef O_DIRECT
    if (o_direct) {
        flags |= O_DIRECT;
        o_direct_ = true;
    }
#else
    (void)o_direct;
#endif
    fd_ = ::open(path.c_str(), flags);
    struct stat info{};
    if (fd_ >= 0 && ::fstat(fd_, &info) == 0 && S_ISBLK(info.st_mode)) {
        type_ = DiskType::Block;
    }
    block_size_ = (fd_ >= 0) ? query_block_size(fd_) : 512;
    zones_      = std::move(zones);
}

BlockDisk::~BlockDisk()
{
    if (fd_ >= 0) {
        ::close(fd_);
    }
}

Zone *BlockDisk::find_zone(uint32_t zone_index)
{
    for (auto &z : zones_) {
        if (z.zone_index == zone_index) {
            return &z;
        }
    }
    return nullptr;
}

} // namespace crowdb::diskio
