// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

#include "common/synchronized_write.h"
#include "crowdb-rpc/disk_write_layout.h"

#include <diskio_generated.h>
#include <flatbuffers/flatbuffers.h>
#include <gtest/gtest.h>
#include <msg_type_generated.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <deque>
#include <functional>
#include <memory>
#include <utility>
#include <vector>

namespace
{
namespace dproto = crowdb::diskio::proto;
namespace dio    = crowdb::diskio;
namespace rpc    = crowdb::rpc;

using DiskioSynchronizedWrite = crowdb::diskio::test::TestSynchronizedWrite;

flatbuffers::DetachedBuffer padded_request(uint32_t physical, const std::vector<dproto::FBWritePadding> &holes,
                                           uint64_t base = 0)
{
    flatbuffers::FlatBufferBuilder builder;
    crowdb::rpc::proto::FBInt128   disk(1, 2);
    const auto                     descriptors = builder.CreateVectorOfStructs(holes);
    const auto                     now =
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
            .count();
    builder.Finish(
        dproto::CreateFBDiskWriteRequest(builder, 41, 0, &disk, 0, base, physical, base, now, true, descriptors));
    return builder.Release();
}

TEST_F(DiskioSynchronizedWrite, ReceivesCompactObjectsIntoTheFinalAlignedDiskBuffer)
{
    for (uint32_t unit : {4096U, 32768U}) {
        const uint32_t       first   = unit - 100;
        const uint32_t       second  = (unit / 2) + 3;
        auto                 control = padded_request(2 * unit,
                                                      {
                                                          {first,         unit - first },
                                                          {unit + second, unit - second}
        },
                                                      4096);
        rpc::Header          header{.msg_type  = crowdb::rpc::proto::FBMsgType_EDiskWriteRequest,
                                    .msg_size  = static_cast<uint32_t>(control.size()),
                                    .data_size = first + second};
        std::vector<uint8_t> wire(rpc::HEADER_SIZE + control.size() + header.data_size);
        rpc::serialize_header(wire.data(), header);
        std::memcpy(wire.data() + rpc::HEADER_SIZE, control.data(), control.size());
        auto *body = wire.data() + rpc::HEADER_SIZE + control.size();
        for (uint32_t i = 0; i < header.data_size; ++i) {
            body[i] = static_cast<uint8_t>(1 + (i % 251));
        }
        std::vector<uint8_t> expected(2 * unit);
        std::copy_n(body, first, expected.begin());
        std::copy_n(body + first, second, expected.begin() + unit);

        // Registered receives keep the compact wire bytes in one private slot.
        std::vector<uint8_t> slot(2 * unit, 0xa5);
        std::copy_n(body, header.data_size, slot.begin());
        auto layout =
            rpc::disk_write_layout(header.msg_type, {control.data(), control.size()}, header.data_size, slot.size());
        ASSERT_EQ(layout.physical, slot.size());
        layout.expand(slot.data());
        EXPECT_EQ(slot, expected);

        rpc::FrameParser parser;
        parser.set_pool(&pool);
        rpc::Frame *frame = nullptr;
        for (size_t done = 0; done < wire.size();) {
            const auto next = parser.next_read_target();
            ASSERT_NE(next.ptr, nullptr);
            const auto take = std::min<size_t>({next.len, 193, wire.size() - done});
            ASSERT_GT(take, 0U);
            std::memcpy(next.ptr, wire.data() + done, take);
            frame = parser.advance(static_cast<uint32_t>(take));
            done += take;
        }
        ASSERT_NE(frame, nullptr);
        ASSERT_NE(frame->data_buf, nullptr);
        ASSERT_EQ(frame->data_buf->len, expected.size());
        EXPECT_EQ(frame->header.data_size, first + second);
        const auto *destination = frame->data_buf->payload_data();
        EXPECT_EQ(reinterpret_cast<uintptr_t>(destination) % 4096, 0U);
        EXPECT_TRUE(std::equal(expected.begin(), expected.end(), destination));
        disk->block                  = 4096;
        disk->find_zone(0)->capacity = 4096 + (2 * unit);
        const auto replies           = transport.replies.size();
        server.handle_write(frame, connection.get());
        ASSERT_EQ(engine.writes.size(), 1U);
        EXPECT_EQ(engine.reads, 0U);
        EXPECT_EQ(engine.writes.front().data, destination);
        EXPECT_EQ(engine.writes.front().size, 2 * unit);
        engine.write_done(static_cast<int>(2 * unit));
        ASSERT_EQ(engine.flushes.size(), 1U);
        EXPECT_EQ(transport.replies.size(), replies);
        engine.flush_done(0);
        EXPECT_TRUE(transport.reply(replies)->sync_completed());
    }
}

TEST_F(DiskioSynchronizedWrite, RejectsInvalidCompactLayoutBeforeIssuingIo)
{
    for (const std::vector<dproto::FBWritePadding> &holes : std::vector<std::vector<dproto::FBWritePadding>>{
             {{4090, 19}},
             {{8, 4088}, {4000, 96}},
             {{0, 4096}},
             {{4096, 4096}}
    }) {
        auto  control           = padded_request(4096, holes);
        auto *frame             = new rpc::Frame;
        frame->header.msg_type  = crowdb::rpc::proto::FBMsgType_EDiskWriteRequest;
        frame->header.data_size = 8;
        frame->control.assign(control.data(), control.data() + control.size());
        frame->data_buf      = pool.alloc(8);
        frame->data_buf->len = 8;
        const auto replies   = transport.replies.size();
        server.handle_write(frame, connection.get());
        ASSERT_EQ(transport.replies.size(), replies + 1);
        EXPECT_EQ(transport.reply(replies)->ret_code(), dproto::FBDiskIoRetCode_IoError);
        EXPECT_TRUE(engine.writes.empty());
    }
}

TEST_F(DiskioSynchronizedWrite, ReplyWaitsForBothWriteAndFlush)
{
    server.handle_write(request(true), connection.get());
    ASSERT_EQ(engine.writes.size(), 1);
    EXPECT_TRUE(engine.flushes.empty());
    EXPECT_TRUE(transport.replies.empty());
    engine.write_done(32);
    ASSERT_EQ(engine.flushes.size(), 1);
    EXPECT_TRUE(transport.replies.empty());
    EXPECT_EQ(released, 0);
    engine.flush_done(0);
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_Success);
    EXPECT_TRUE(transport.reply()->sync_completed());
    EXPECT_EQ(released, 1);
}

TEST_F(DiskioSynchronizedWrite, BufferedDummyWriteDoesNotFlush)
{
    server.handle_write(request(false), connection.get());
    engine.write_done(32);
    EXPECT_TRUE(engine.flushes.empty());
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_FALSE(transport.reply()->sync_completed());
    EXPECT_EQ(released, 1);
}

TEST_F(DiskioSynchronizedWrite, BufferedFileWriteWaitsForFsyncEvenWithDirectIo)
{
    disk->backing = dio::DiskType::File;
    disk->direct  = true;
    server.handle_write(request(false), connection.get());
    engine.write_done(32);
    EXPECT_TRUE(transport.replies.empty());
    ASSERT_EQ(engine.flushes.size(), 1);
    engine.flush_done(0);
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_Success);
    EXPECT_FALSE(transport.reply()->sync_completed());
}

TEST_F(DiskioSynchronizedWrite, BufferedFileWriteReportsFsyncFailure)
{
    disk->backing = dio::DiskType::File;
    server.handle_write(request(false), connection.get());
    engine.write_done(32);
    ASSERT_EQ(engine.flushes.size(), 1);
    engine.flush_done(-EIO);
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_FsyncFailed);
    EXPECT_FALSE(transport.reply()->sync_completed());
}

TEST_F(DiskioSynchronizedWrite, DirectBlockWriteConfirmsDurabilityWithoutFlush)
{
    disk->backing = dio::DiskType::Block;
    disk->direct  = true;
    server.handle_write(request(true), connection.get());
    EXPECT_TRUE(transport.replies.empty());
    engine.write_done(32);
    EXPECT_TRUE(engine.flushes.empty());
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_Success);
    EXPECT_TRUE(transport.reply()->sync_completed());
}

TEST_F(DiskioSynchronizedWrite, StandaloneFsyncOnDirectBlockConfirmsCompletedWrites)
{
    disk->backing = dio::DiskType::Block;
    disk->direct  = true;
    flatbuffers::FlatBufferBuilder builder;
    rpc::proto::FBInt128           identity(1, 2);
    builder.Finish(dproto::CreateFBDiskFsyncRequest(builder, 41, 0, &identity));
    auto *frame       = new rpc::Frame;
    frame->request_id = 41;
    frame->control.assign(builder.GetBufferPointer(), builder.GetBufferPointer() + builder.GetSize());
    server.handle_fsync(frame, connection.get());
    EXPECT_TRUE(engine.flushes.empty());
    ASSERT_EQ(transport.replies.size(), 1);
    const auto *reply = flatbuffers::GetRoot<dproto::FBDiskFsyncResponse>(transport.replies.front()->control->data);
    EXPECT_EQ(reply->id(), 41);
    EXPECT_EQ(reply->ret_code(), dproto::FBDiskIoRetCode_Success);
}

TEST_F(DiskioSynchronizedWrite, FailedWriteDoesNotFlushOrSucceed)
{
    server.handle_write(request(true), connection.get());
    engine.write_done(-EIO);
    EXPECT_TRUE(engine.flushes.empty());
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_IoError);
    EXPECT_FALSE(transport.reply()->sync_completed());
    EXPECT_EQ(released, 1);
}

TEST_F(DiskioSynchronizedWrite, PartialWriteDoesNotFlushOrSucceed)
{
    server.handle_write(request(true), connection.get());
    engine.write_done(31);
    EXPECT_TRUE(engine.flushes.empty());
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_PartialWrite);
    EXPECT_FALSE(transport.reply()->sync_completed());
}

TEST_F(DiskioSynchronizedWrite, FailedFlushReturnsDedicatedFailure)
{
    server.handle_write(request(true), connection.get());
    engine.write_done(32);
    engine.flush_done(-EIO);
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->ret_code(), dproto::FBDiskIoRetCode_FsyncFailed);
    EXPECT_FALSE(transport.reply()->sync_completed());
    EXPECT_EQ(released, 1);
}

TEST_F(DiskioSynchronizedWrite, FlushRetainsRemovedDiskConnectionAndPayload)
{
    std::weak_ptr<dio::Disk>       weak_disk       = disk;
    std::weak_ptr<rpc::Connection> weak_connection = connection;
    server.handle_write(request(true), connection.get());
    ASSERT_TRUE(disks->remove_disk(disk->id()));
    disk.reset();
    connection.reset();
    engine.write_done(32);
    EXPECT_FALSE(weak_disk.expired());
    EXPECT_FALSE(weak_connection.expired());
    EXPECT_EQ(released, 0);
    engine.flush_done(0);
    EXPECT_TRUE(weak_disk.expired());
    EXPECT_TRUE(weak_connection.expired());
    EXPECT_EQ(released, 1);
    EXPECT_EQ(transport.attempts, 1);
}

TEST_F(DiskioSynchronizedWrite, RejectedResponseStillReleasesOwners)
{
    transport.reject                               = true;
    std::weak_ptr<rpc::Connection> weak_connection = connection;
    server.handle_write(request(true), connection.get());
    connection.reset();
    engine.write_done(32);
    engine.flush_done(0);
    EXPECT_EQ(transport.attempts, 1);
    EXPECT_TRUE(transport.replies.empty());
    EXPECT_EQ(released, 1);
    EXPECT_TRUE(weak_connection.expired());
}

TEST_F(DiskioSynchronizedWrite, InvalidControlPayloadAndZoneAreRejectedBeforeIo)
{
    auto *malformed = request(true);
    malformed->control.erase(malformed->control.begin() + 3, malformed->control.end());
    server.handle_write(malformed, connection.get());
    auto *short_payload          = request(true);
    short_payload->data_buf->len = 16;
    server.handle_write(short_payload, connection.get());
    server.handle_write(request(true, 4090), connection.get());
    EXPECT_TRUE(engine.writes.empty());
    EXPECT_TRUE(engine.flushes.empty());
    ASSERT_EQ(transport.replies.size(), 3);
    for (size_t index = 0; index != 3; ++index) {
        EXPECT_EQ(transport.reply(index)->ret_code(), dproto::FBDiskIoRetCode_IoError);
        EXPECT_FALSE(transport.reply(index)->sync_completed());
    }
    EXPECT_EQ(released, 3);
}

TEST_F(DiskioSynchronizedWrite, SameStripWritesAndTheirFlushesRetainOrder)
{
    disk->block = 4096;
    server.handle_write(request(true, 0, 41), connection.get());
    server.handle_write(request(true, 32, 42), connection.get());
    ASSERT_EQ(engine.writes.size(), 1);
    engine.write_done(4096);
    ASSERT_EQ(engine.writes.size(), 1);
    EXPECT_TRUE(std::all_of(engine.writes.front().data, engine.writes.front().data + 64,
                            [](uint8_t value) { return value == 7; }));
    ASSERT_EQ(engine.flushes.size(), 1);
    EXPECT_TRUE(transport.replies.empty());
    engine.flush_done(0);
    ASSERT_EQ(transport.replies.size(), 1);
    EXPECT_EQ(transport.reply()->id(), 41);
    engine.write_done(4096);
    engine.flush_done(0);
    ASSERT_EQ(transport.replies.size(), 2);
    EXPECT_EQ(transport.reply(1)->id(), 42);
    EXPECT_TRUE(transport.reply()->sync_completed());
    EXPECT_TRUE(transport.reply(1)->sync_completed());
    EXPECT_EQ(released, 2);
}
} // namespace
