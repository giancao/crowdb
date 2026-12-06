// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.

// CRC32C (Castagnoli, polynomial 0x1EDC6F41) used to checksum durable pages
// and the superblock so recovery can detect torn / corrupt writes.
// Delegates to ISA-L's crc32_iscsi which runtime-dispatches to the best
// SIMD implementation (SSE4.2+PCLMULQDQ, AVX, AVX2, AVX512 on x86; NEON
// on ARM). Same polynomial and reflected/seeded convention as the
// previous table-driven implementation — CRC values are identical.
#pragma once

#include <isa-l/crc.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>

namespace crowdb::common
{

[[nodiscard]] inline uint32_t crc32c_update(uint32_t crc, const uint8_t *data, size_t len)
{
    assert(len <= static_cast<size_t>(std::numeric_limits<int>::max()));
    return crc32_iscsi(const_cast<uint8_t *>(data), static_cast<int>(len), crc);
}

[[nodiscard]] inline uint32_t crc32c(const uint8_t *data, size_t len)
{
    return crc32c_update(0, data, len);
}

// CRC of A||B from crc(A), crc(B) and the length of B. The CRC here has no
// pre- or post-inversion, so appending B multiplies crc(A) by x^(8*len_b).
[[nodiscard]] inline uint32_t crc32c_combine(uint32_t crc_a, uint32_t crc_b, size_t len_b)
{
    constexpr auto times = [](const uint32_t *matrix, uint32_t vector) {
        uint32_t sum = 0;
        for (size_t bit = 0; vector != 0; vector >>= 1U, ++bit) {
            if ((vector & 1U) != 0) {
                sum ^= matrix[bit];
            }
        }
        return sum;
    };
    constexpr auto square = [times](uint32_t *out, const uint32_t *matrix) {
        for (size_t bit = 0; bit != 32; ++bit) {
            out[bit] = times(matrix, matrix[bit]);
        }
    };
    if (len_b == 0) {
        return crc_a;
    }
    uint32_t even[32];
    uint32_t odd[32];
    // Operator for one zero bit, then two and four.
    odd[0] = 0x82F63B78U;
    for (uint32_t bit = 1; bit != 32; ++bit) {
        odd[bit] = uint32_t{1} << (bit - 1);
    }
    square(even, odd);
    square(odd, even);
    do {
        square(even, odd);
        if ((len_b & 1U) != 0) {
            crc_a = times(even, crc_a);
        }
        len_b >>= 1U;
        if (len_b == 0) {
            break;
        }
        square(odd, even);
        if ((len_b & 1U) != 0) {
            crc_a = times(odd, crc_a);
        }
        len_b >>= 1U;
    } while (len_b != 0);
    return crc_a ^ crc_b;
}

} // namespace crowdb::common
