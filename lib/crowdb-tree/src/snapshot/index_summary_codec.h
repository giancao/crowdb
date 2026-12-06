// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once

#include "btree/index_summary.h"
#include "crowdb-tree/maptable/frame_page.h"

namespace crowdb::tree::snapshot
{
inline constexpr size_t kWideIndexSummaryRecordBytes = 40;

inline void encode_summary_counts(uint8_t *out, const IndexSummary &summary)
{
    frame_put_u64(out, 0, summary.exact ? summary.live_kv : 0);
    frame_put_u64(out, 8, summary.exact ? summary.live_key_bytes : 0);
    frame_put_u64(out, 16, summary.exact ? summary.live_value_bytes : 0);
}

inline bool decode_summary_counts(const uint8_t *in, uint64_t flags, IndexSummary *out)
{
    const auto kv     = frame_u64(in, 0);
    const auto keys   = frame_u64(in, 8);
    const auto values = frame_u64(in, 16);
    if (flags > 1 || (flags == 0 && (kv != 0 || keys != 0 || values != 0)) || keys > UINT64_MAX - values) {
        return false;
    }
    *out = {.live_kv = kv, .live_key_bytes = keys, .live_value_bytes = values, .exact = flags != 0};
    return true;
}

// The inline root summary uses a 32-bit presence field.
inline void encode_index_summary(uint8_t *out, uint32_t pid, const IndexSummary &summary)
{
    frame_put_u32(out, 0, pid);
    frame_put_u32(out, 4, summary.exact ? 1 : 0);
    encode_summary_counts(out + 8, summary);
}

inline bool decode_index_summary(const uint8_t *in, uint32_t *pid, IndexSummary *out)
{
    *pid = frame_u32(in, 0);
    return decode_summary_counts(in + 8, frame_u32(in, 4), out);
}

inline void encode_wide_index_summary(uint8_t *out, uint64_t pid, const IndexSummary &summary)
{
    frame_put_u64(out, 0, pid);
    frame_put_u64(out, 8, summary.exact ? 1 : 0);
    encode_summary_counts(out + 16, summary);
}

inline bool decode_wide_index_summary(const uint8_t *in, uint64_t *pid, IndexSummary *out)
{
    *pid = frame_u64(in, 0);
    return decode_summary_counts(in + 16, frame_u64(in, 8), out);
}
} // namespace crowdb::tree::snapshot
