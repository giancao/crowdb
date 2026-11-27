// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "dio_config.h"

#include <cstdio>
#include <cstdlib>
#include <string_view>

namespace crowdb::diskio
{

bool parse_dummy_disk_type(const std::string &s, DummyDiskType &out)
{
    if (s == "null") {
        out = DummyDiskType::Null;
    }
    else if (s == "mem") {
        out = DummyDiskType::Mem;
    }
    else {
        return false;
    }
    return true;
}

bool DioConfig::parse_args(int argc, char *argv[], DioConfig &out, std::string &err)
{
    const char *config_path = nullptr;
    const char *log_dir     = nullptr;
    for (int i = 1; i < argc; i++) {
        const std::string_view arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            std::printf("usage: crowdb-diskio --config <toml> [--log-dir <dir>]\n"
                        "  The file is the only source of configuration; "
                        "conf/crowdb_diskio_config.toml lists its keys.\n"
                        "  --log-dir names the directory of the metrics log.\n");
            std::exit(0);
        }
        const bool config = arg == "--config";
        if (!config && arg != "--log-dir") {
            err = "unknown argument: " + std::string(arg);
            return false;
        }
        auto &value = config ? config_path : log_dir;
        if (i + 1 >= argc) {
            err = std::string(arg) + " requires a path";
            return false;
        }
        if (value != nullptr) {
            err = std::string(arg) + " may be specified only once";
            return false;
        }
        value = argv[++i];
    }
    if (config_path == nullptr) {
        err = "--config <path> is required";
        return false;
    }
    if (!load_file(config_path, out, err)) {
        return false;
    }
    if (log_dir != nullptr) {
        out.metrics_log_dir = log_dir;
    }
    return true;
}

bool DioConfig::validate(std::string &err) const
{
    if (listen_port < 0 || listen_port > 65535) {
        err = "invalid listen port (must be 0-65535, 0 = OS-assigned)";
        return false;
    }
    if (thread_pool_size == 0) {
        err = "thread_pool_size must be > 0";
        return false;
    }
    if (rpc_workers == 0) {
        err = "rpc_workers must be > 0";
        return false;
    }
    if (sync_interval_ms == 0 || registration_ttl_ms <= sync_interval_ms) {
        err = "group0.registration_ttl_ms must exceed a positive group0.sync_interval_ms";
        return false;
    }
    if (sq_entries == 0) {
        err = "sq_entries must be > 0";
        return false;
    }
    if (max_write_request_age_ms == 0) {
        err = "max_write_request_age_ms must be > 0";
        return false;
    }
    if (max_write_request_age_ms > protocol::kMaxWriteRequestAgeMs ||
        max_clock_skew_ms > protocol::kMaxWriteClockSkewMs) {
        err = "write request age and clock skew must not exceed the shared recovery bounds";
        return false;
    }
    for (const auto &d : disks) {
        if (d.id.is_zero()) {
            err = "disk id is zero";
            return false;
        }
        if (d.zones.empty()) {
            err = "disk has no zones";
            return false;
        }
        // path can be empty (dummy disk)
    }
    return true;
}

} // namespace crowdb::diskio
