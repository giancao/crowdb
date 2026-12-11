// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-common/runtime_path.h"
#include "dio_config.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <string>

namespace crowdb::diskio
{

namespace
{
class TempConfig
{
  public:
    explicit TempConfig(const std::string &content)
        : path_(crowdb::common::test_runtime_path("crowdb-diskio-config") /
                ("crowdb-diskio-config-" + std::to_string(::getpid()) + "-" + std::to_string(next_id_++) + ".toml"))
    {
        std::ofstream output(path_);
        output << content;
    }

    ~TempConfig()
    {
        std::error_code error;
        std::filesystem::remove(path_, error);
    }

    [[nodiscard]] const std::filesystem::path &path() const
    {
        return path_;
    }

  private:
    inline static uint32_t next_id_ = 0;
    std::filesystem::path  path_;
};
} // namespace

TEST(DioConfigTest, RejectsZeroRpcWorkers)
{
    DioConfig   config;
    std::string error;
    config.rpc_workers = 0;

    EXPECT_FALSE(config.validate(error));
    EXPECT_EQ(error, "rpc_workers must be > 0");
}

// The configuration file is the only source of configuration.
TEST(DioConfigTest, CommandLineTakesTheConfigurationFileAndNothingElse)
{
    TempConfig  file("[server]\nlisten_port = 13042\nrpc_workers = 7\n[engine]\nthread_pool_size = 6\n"
                     "[group0]\nsync_interval_ms = 200\nregistration_ttl_ms = 10000\n");
    std::string path          = file.path().string();
    char        program[]     = "crowdb-diskio";
    char        config_flag[] = "--config";
    char       *argv[]        = {program, config_flag, path.data()};
    DioConfig   config;
    std::string error;

    ASSERT_TRUE(DioConfig::parse_args(3, argv, config, error)) << error;
    EXPECT_EQ(config.listen_port, 13042);
    EXPECT_EQ(config.rpc_workers, 7U);
    EXPECT_EQ(config.thread_pool_size, 6U);
    EXPECT_EQ(config.sync_interval_ms, 200U);
    EXPECT_EQ(config.registration_ttl_ms, 10000U);
    EXPECT_TRUE(config.validate(error)) << error;

    char *missing[] = {program};
    EXPECT_FALSE(DioConfig::parse_args(1, missing, config, error));
    EXPECT_EQ(error, "--config <path> is required");

    char *twice[] = {program, config_flag, path.data(), config_flag, path.data()};
    EXPECT_FALSE(DioConfig::parse_args(5, twice, config, error));
    EXPECT_EQ(error, "--config may be specified only once");

    // Where the log goes is the launcher's choice, like every other service.
    char  log_flag[]  = "--log-dir";
    char  log_path[]  = "/var/log/crowdb";
    char *with_logs[] = {program, config_flag, path.data(), log_flag, log_path};
    ASSERT_TRUE(DioConfig::parse_args(5, with_logs, config, error)) << error;
    EXPECT_EQ(config.metrics_log_dir, "/var/log/crowdb");
    EXPECT_EQ(config.listen_port, 13042);

    for (const char *removed :
         {"--port", "--bind", "--rpc-workers", "--threads", "--disk", "--kv-seeds", "--sync-interval-ms",
          "--registration-ttl-ms", "--no-o-direct", "--auto-discover-disks", "--metrics-interval"}) {
        std::string flag    = removed;
        char        value[] = "1";
        char       *argv[]  = {program, config_flag, path.data(), flag.data(), value};
        EXPECT_FALSE(DioConfig::parse_args(5, argv, config, error)) << removed;
        EXPECT_EQ(error, "unknown argument: " + flag);
    }
}

TEST(DioConfigTest, LoadsCompleteToml)
{
    TempConfig  file(R"(
[server]
bind_address = "0.0.0.0"
listen_port = 13042
rpc_workers = 7
node_id = 9
dummy_disk_type = "mem"
o_direct = false
max_write_request_age_ms = 20000
max_clock_skew_ms = 500
fault_latency_min_ms = 2
fault_latency_max_ms = 8
fault_error_rate = 0.25

[engine]
thread_pool_size = 6
sq_entries = 512

[group0]
kv_seeds = ["http://127.0.0.1:10000", "http://127.0.0.1:10001"]
instance_id = 10
rack_id = 11
disk_group_id = 12
sync_interval_ms = 900
registration_ttl_ms = 2700
auto_discover_disks = true

[metrics]
interval_secs = 13

[[disk]]
id = "a:b"
path = "/dev/test"
zone_capacity = 4096
)");
    DioConfig   config;
    std::string error;

    ASSERT_TRUE(DioConfig::load_file(file.path().string(), config, error)) << error;
    EXPECT_EQ(config.bind_address, "0.0.0.0");
    EXPECT_EQ(config.listen_port, 13042);
    EXPECT_EQ(config.rpc_workers, 7U);
    EXPECT_EQ(config.node_id, 9U);
    EXPECT_EQ(config.dummy_disk_type, DummyDiskType::Mem);
    EXPECT_FALSE(config.o_direct);
    EXPECT_EQ(config.max_write_request_age_ms, 20000U);
    EXPECT_EQ(config.max_clock_skew_ms, 500U);
    ASSERT_TRUE(config.dummy_props.has_value());
    const auto properties = config.dummy_props.value();
    EXPECT_EQ(properties.latency_min_ms, 2U);
    EXPECT_EQ(properties.latency_max_ms, 8U);
    EXPECT_DOUBLE_EQ(properties.error_rate, 0.25);
    EXPECT_EQ(config.thread_pool_size, 6U);
    EXPECT_EQ(config.sq_entries, 512U);
    EXPECT_EQ(config.kv_seeds.size(), 2U);
    EXPECT_EQ(config.instance_id, 10U);
    EXPECT_EQ(config.rack_id, 11U);
    EXPECT_EQ(config.dg_id, 12U);
    EXPECT_EQ(config.sync_interval_ms, 900U);
    EXPECT_EQ(config.registration_ttl_ms, 2700U);
    EXPECT_TRUE(config.auto_discover_disks);
    EXPECT_EQ(config.metrics_log_dir, DioConfig{}.metrics_log_dir);
    EXPECT_EQ(config.metrics_interval_secs, 13U);
    ASSERT_EQ(config.disks.size(), 1U);
    EXPECT_EQ(config.disks[0].id.high, 0xAU);
    EXPECT_EQ(config.disks[0].id.low, 0xBU);
    EXPECT_EQ(config.disks[0].path, "/dev/test");
    ASSERT_EQ(config.disks[0].zones.size(), 1U);
    EXPECT_EQ(config.disks[0].zones[0].capacity, 4096);
}

TEST(DioConfigTest, RejectsPoliciesBeyondSharedRecoveryBounds)
{
    DioConfig   config;
    std::string error;
    config.max_write_request_age_ms = crowdb::protocol::kMaxWriteRequestAgeMs + 1;
    EXPECT_FALSE(config.validate(error));
    EXPECT_EQ(error, "write request age and clock skew must not exceed the shared recovery bounds");
    config.max_write_request_age_ms = crowdb::protocol::kMaxWriteRequestAgeMs;
    config.max_clock_skew_ms        = crowdb::protocol::kMaxWriteClockSkewMs + 1;
    EXPECT_FALSE(config.validate(error));
    config.max_write_request_age_ms = 100;
    config.max_clock_skew_ms        = 0;
    EXPECT_TRUE(config.validate(error)) << error;
}

// A registration must outlive one heartbeat that was not written.
TEST(DioConfigTest, RejectsRegistrationTtlWithinOneSyncInterval)
{
    DioConfig   config;
    std::string error;
    EXPECT_EQ(config.sync_interval_ms, 5000U);
    EXPECT_EQ(config.registration_ttl_ms, 20000U);
    EXPECT_TRUE(config.validate(error)) << error;
    config.sync_interval_ms    = 2000;
    config.registration_ttl_ms = 6000;
    EXPECT_TRUE(config.validate(error)) << error;
    config.registration_ttl_ms = 2000;
    EXPECT_FALSE(config.validate(error));
    EXPECT_EQ(error, "group0.registration_ttl_ms must exceed a positive group0.sync_interval_ms");
    config.sync_interval_ms = 0;
    EXPECT_FALSE(config.validate(error));
}

TEST(DioConfigTest, FailedLoadLeavesOutputUnchanged)
{
    TempConfig file("[server]\nrpc_workers = \"many\"\n");
    DioConfig  config;
    config.rpc_workers = 9;
    std::string error;

    EXPECT_FALSE(DioConfig::load_file(file.path().string(), config, error));
    EXPECT_EQ(config.rpc_workers, 9U);
    EXPECT_NE(error.find("rpc_workers"), std::string::npos);
}

TEST(DioConfigTest, RejectsReversedFaultLatencyRange)
{
    TempConfig  file("[server]\nfault_latency_min_ms = 8\nfault_latency_max_ms = 2\n");
    DioConfig   config;
    std::string error;

    EXPECT_FALSE(DioConfig::load_file(file.path().string(), config, error));
    EXPECT_NE(error.find("must be <="), std::string::npos);
}

TEST(DioConfigTest, RejectsDiskWithoutPath)
{
    TempConfig  file("[[disk]]\nid = \"1\"\n");
    DioConfig   config;
    std::string error;

    EXPECT_FALSE(DioConfig::load_file(file.path().string(), config, error));
    EXPECT_NE(error.find("disk.path"), std::string::npos);
}

TEST(DioConfigTest, ReadsExplicitZoneCapacitiesAndRejectsInvalidLayouts)
{
    const std::string disk = "[[disk]]\nid = \"1\"\npath = \"\"\n";
    DioConfig         config;
    std::string       error;
    TempConfig        valid(disk + "zone_capacities = [4096, 8192]\n");
    ASSERT_TRUE(DioConfig::load_file(valid.path().string(), config, error)) << error;
    ASSERT_EQ(config.disks.at(0).zones.size(), 2U);
    const auto &second = config.disks.at(0).zones[1];
    EXPECT_EQ(second.zone_index, 1U);
    EXPECT_EQ(second.base_offset, 4096);
    EXPECT_EQ(second.capacity, 8192);
    for (const auto *invalid : {"[]", "[0]", "[-1]", "[1.5]", "[9223372036854775807, 1]", "[1]\nzone_capacity = 1"}) {
        TempConfig bad(disk + "zone_capacities = " + invalid + "\n");
        EXPECT_FALSE(DioConfig::load_file(bad.path().string(), config, error)) << invalid;
    }
}

TEST(DioConfigTest, LoadsTrackedTemplate)
{
    const auto path =
        std::filesystem::path(__FILE__).parent_path().parent_path() / "conf" / "crowdb_diskio_config.toml";
    DioConfig   config;
    std::string error;

    ASSERT_TRUE(DioConfig::load_file(path.string(), config, error)) << error;
    EXPECT_EQ(config.rpc_workers, 4U);
    EXPECT_TRUE(config.validate(error)) << error;
}

} // namespace crowdb::diskio
