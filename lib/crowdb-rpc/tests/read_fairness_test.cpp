// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "crowdb-rpc/server/message.h"
#include "crowdb-rpc/transport/socket_transport.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <mutex>
#include <thread>
#include <vector>

namespace
{
// Reports a registered connection as readable while its socket holds input,
// in registration order. One-shot mode disarms it until arm_read().
class TestReadEngine final : public crowdb::rpc::SocketEngine
{
  public:
    explicit TestReadEngine(bool oneshot) : oneshot_(oneshot)
    {
    }

    int init() override
    {
        return 0;
    }

    void set_oneshot(bool on) override
    {
        oneshot_ = on;
    }

    [[nodiscard]] bool oneshot() const override
    {
        return oneshot_;
    }

    void add_listen_fd(int /*fd*/) override
    {
    }

    void add_connection(int read_fd, int /*write_fd*/, crowdb::rpc::Connection *connection) override
    {
        std::scoped_lock lock(mutex_);
        entries_.push_back({.fd = read_fd, .id = connection->id(), .armed = true, .rearmed = 0});
    }

    void remove_connection(int read_fd, int /*write_fd*/) override
    {
        std::scoped_lock lock(mutex_);
        std::erase_if(entries_, [&](const Entry &entry) { return entry.fd == read_fd; });
    }

    void arm_read(int read_fd, crowdb::rpc::Connection * /*conn*/) override
    {
        std::scoped_lock lock(mutex_);
        for (auto &entry : entries_) {
            if (entry.fd == read_fd) {
                entry.armed = true;
                ++entry.rearmed;
            }
        }
    }

    void arm_write(int /*write_fd*/, crowdb::rpc::Connection * /*conn*/) override
    {
    }

    void disarm_write(int /*write_fd*/, crowdb::rpc::Connection * /*conn*/) override
    {
    }

    void notify_worker() override
    {
    }

    void notify_stop() override
    {
        stopped_.store(true);
    }

    void set_timer(int /*timeout_ms*/) override
    {
    }

    void shutdown() override
    {
    }

    int wait(crowdb::rpc::EngineEvent *events, int max_events, int timeout_ms) override
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
        while (!stopped_.load()) {
            int count = 0;
            {
                std::scoped_lock lock(mutex_);
                for (auto &entry : entries_) {
                    pollfd probe{.fd = entry.fd, .events = POLLIN, .revents = 0};
                    if (count == max_events || !entry.armed || ::poll(&probe, 1, 0) <= 0) {
                        continue;
                    }
                    events[count++] = {.type          = crowdb::rpc::SocketEvent::Readable,
                                       .fd            = entry.fd,
                                       .conn          = nullptr,
                                       .connection_id = entry.id,
                                       .write_side    = false};
                    entry.armed     = !oneshot_;
                }
            }
            if (count != 0 || std::chrono::steady_clock::now() >= deadline) {
                return count;
            }
            std::this_thread::yield();
        }
        return 0;
    }

    uint64_t rearmed(int64_t id)
    {
        std::scoped_lock lock(mutex_);
        for (const auto &entry : entries_) {
            if (entry.id == id) {
                return entry.rearmed;
            }
        }
        return 0;
    }

  private:
    struct Entry
    {
        int      fd;
        int64_t  id;
        bool     armed;
        uint64_t rearmed;
    };

    bool               oneshot_;
    std::mutex         mutex_;
    std::vector<Entry> entries_;
    std::atomic<bool>  stopped_{false};
};

// The bytes one small request occupies on the wire.
std::vector<uint8_t> wire_frame(crowdb::rpc::BufferPool *pool)
{
    int pair[2]{};
    EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
    crowdb::rpc::Connection encoder(99, "encoder", pool);
    const uint8_t           payload[16]{};
    auto                   *data = pool->alloc(sizeof(payload));
    data->write(payload, sizeof(payload));
    auto *control = crowdb::rpc::build_ping_request(pool, 7, 1);
    EXPECT_TRUE(encoder.enqueue_send(crowdb::rpc::build_out_frame(7, 7, control, data)));
    EXPECT_TRUE(encoder.try_send(pair[0], nullptr));
    std::vector<uint8_t> bytes(4096);
    const auto           size = ::read(pair[1], bytes.data(), bytes.size());
    EXPECT_GT(size, 0);
    bytes.resize(size > 0 ? static_cast<size_t>(size) : 0);
    ::close(pair[0]);
    ::close(pair[1]);
    return bytes;
}

class SocketReadFairnessTest : public ::testing::TestWithParam<bool>
{
};

// One worker serves a connection whose peer never stops sending and a
// connection with a single request: the single request is still handled.
TEST_P(SocketReadFairnessTest, BusyConnectionDoesNotStarveItsNeighbor)
{
    int busy[2]{};
    int quiet[2]{};
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, busy), 0);
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM, 0, quiet), 0);
    for (int fd : {busy[0], quiet[0]}) {
        ASSERT_NE(::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL, 0) | O_NONBLOCK), -1);
    }
    crowdb::rpc::SocketTransport transport(1, 1);
    crowdb::rpc::TransportStats  stats;
    TestReadEngine               engine(GetParam());
    crowdb::rpc::Worker          worker(0, &engine, &stats, &transport);
    std::atomic<uint64_t>        busy_frames{0};
    std::atomic<uint64_t>        quiet_frames{0};
    const auto                   attach = [&](int fd, int64_t id, const char *name, std::atomic<uint64_t> &frames) {
        auto connection              = std::make_shared<crowdb::rpc::Connection>(id, name, transport.pool());
        connection->transport_handle = static_cast<uint64_t>(fd);
        connection->write_fd         = ::dup(fd);
        connection->set_on_frame([&frames](crowdb::rpc::Frame *frame, crowdb::rpc::Connection                   */*conn*/) {
            frames.fetch_add(1, std::memory_order_relaxed);
            delete frame;
        });
        transport.register_conn(connection);
        worker.add_connection(fd, connection->write_fd, connection);
        return connection;
    };
    // The busy connection is registered first, so its event comes first.
    const auto busy_connection  = attach(busy[0], 1, "busy", busy_frames);
    const auto quiet_connection = attach(quiet[0], 2, "quiet", quiet_frames);

    const auto           frame = wire_frame(transport.pool());
    std::vector<uint8_t> flood;
    while (flood.size() < 256 * 1024) {
        flood.insert(flood.end(), frame.begin(), frame.end());
    }
    ASSERT_EQ(::write(quiet[1], frame.data(), frame.size()), static_cast<ssize_t>(frame.size()));
    std::atomic<bool> stop{false};
    std::thread       sender([&] {
        while (!stop.load(std::memory_order_relaxed)) {
            size_t sent = 0;
            while (sent < flood.size()) {
                const auto size = ::send(busy[1], flood.data() + sent, flood.size() - sent, MSG_NOSIGNAL);
                if (size <= 0) {
                    return;
                }
                sent += static_cast<size_t>(size);
            }
        }
    });
    pollfd            filled{.fd = busy[0], .events = POLLIN, .revents = 0};
    ASSERT_EQ(::poll(&filled, 1, 1000), 1);

    worker.start();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while (quiet_frames.load(std::memory_order_relaxed) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    EXPECT_EQ(quiet_frames.load(std::memory_order_relaxed), 1U);
    EXPECT_GT(busy_frames.load(std::memory_order_relaxed), 0U);
    if (GetParam()) {
        // A drained connection returns to the engine, where any worker may serve it.
        while (engine.rearmed(quiet_connection->id()) == 0 && std::chrono::steady_clock::now() < deadline) {
            std::this_thread::yield();
        }
        EXPECT_GT(engine.rearmed(quiet_connection->id()), 0U);
    }

    stop.store(true, std::memory_order_relaxed);
    ::shutdown(busy[1], SHUT_RDWR);
    sender.join();
    worker.stop();
    ::close(busy[1]);
    ::close(quiet[1]);
}

INSTANTIATE_TEST_SUITE_P(LevelAndOneshot, SocketReadFairnessTest, ::testing::Bool());
} // namespace
