// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-common/runtime_path.h"
#include "group0/backing_identity.h"

#include <fcntl.h>
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <optional>

namespace
{
auto use_test_host()
{
    const char *previous = std::getenv("CROWDB_PHYSICAL_HOST_ID");
    const auto  saved    = (previous != nullptr) ? std::optional<std::string>(previous) : std::nullopt;
    EXPECT_EQ(setenv("CROWDB_PHYSICAL_HOST_ID", "owned-host", 1), 0);
    return folly::makeGuard([saved] {
        if (saved) {
            setenv("CROWDB_PHYSICAL_HOST_ID", saved->c_str(), 1);
        }
        else {
            unsetenv("CROWDB_PHYSICAL_HOST_ID");
        }
    });
}
} // namespace

TEST(BackingIdentity, RetainedFileRejectsReplacementTruncationSymlinkAndWrongBackend)
{
    const auto host = use_test_host();
    auto       root = crowdb::common::test_runtime_path("diskio-backing-identity");
    std::filesystem::create_directories(root);
    std::string pattern = (root / "disk-XXXXXX").string();
    int         fd      = mkstemp(pattern.data());
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, 8192), 0);
    struct stat metadata{};
    ASSERT_EQ(fstat(fd, &metadata), 0);
    auto           identity = "file:" + std::to_string(metadata.st_dev) + ":" + std::to_string(metadata.st_ino);
    folly::dynamic storage =
        folly::dynamic::object("version", 2)("removed", false)("backend", "file")("backing_identity", identity)(
            "geometry", folly::dynamic::object("device_path", pattern)("capacity_units", 2)("unit_size_bytes", 4096))(
            "physical_backing", folly::dynamic::object("physical_host_id", "owned-host")("resource_identity", identity)(
                                    "capacity_bytes", 8192));
    EXPECT_TRUE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["backend"] = "block-device";
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["backend"] = "file";
    ASSERT_EQ(ftruncate(fd, 4096), 0);
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    ASSERT_EQ(ftruncate(fd, 8192), 0);
    std::string retained = pattern + ".retained";
    ASSERT_EQ(rename(pattern.c_str(), retained.c_str()), 0);
    int replacement = open(pattern.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
    ASSERT_GE(replacement, 0);
    ASSERT_EQ(ftruncate(replacement, 8192), 0);
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(replacement, pattern, storage));
    close(replacement);
    ASSERT_EQ(unlink(pattern.c_str()), 0);
    ASSERT_EQ(symlink(retained.c_str(), pattern.c_str()), 0);
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    unlink(pattern.c_str());
    unlink(retained.c_str());
    close(fd);
}

TEST(BackingIdentity, PhysicalCapacityAndHostAreSeparateFromWholeZoneUsableBytes)
{
    const auto host = use_test_host();
    auto       root = crowdb::common::test_runtime_path("diskio-physical-backing");
    std::filesystem::create_directories(root);
    std::string pattern = (root / "disk-XXXXXX").string();
    int         fd      = mkstemp(pattern.data());
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, 12288), 0);
    struct stat metadata{};
    ASSERT_EQ(fstat(fd, &metadata), 0);
    auto           identity = "file:" + std::to_string(metadata.st_dev) + ":" + std::to_string(metadata.st_ino);
    folly::dynamic storage =
        folly::dynamic::object("version", 2)("removed", false)("backend", "file")("backing_identity", identity)(
            "geometry", folly::dynamic::object("device_path", pattern)("capacity_units", 2)("unit_size_bytes", 4096))(
            "physical_backing", folly::dynamic::object("physical_host_id", "owned-host")("resource_identity", identity)(
                                    "capacity_bytes", 12288));
    EXPECT_TRUE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["physical_backing"]["resource_identity"] = "file:1:2";
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["physical_backing"]["resource_identity"] = identity;
    storage["physical_backing"]["capacity_bytes"]    = 8192;
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["physical_backing"]["capacity_bytes"] = 4096;
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["physical_backing"]["capacity_bytes"]   = 12288;
    storage["physical_backing"]["physical_host_id"] = "other-host";
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["physical_backing"]["physical_host_id"] = "owned-host";
    storage["version"]                              = 1;
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage.erase("physical_backing");
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["geometry"]["capacity_units"] = 3;
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    storage["version"] = 2;
    EXPECT_FALSE(crowdb::diskio::matches_backing_identity(fd, pattern, storage));
    close(fd);
    unlink(pattern.c_str());
}
