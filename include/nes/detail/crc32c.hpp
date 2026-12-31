#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

#if defined(__x86_64__) || defined(_M_X64)
#include <nmmintrin.h>
#endif

#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>
#endif

namespace nes::detail {

inline constexpr auto kCrc32cTable = []() constexpr {
    std::array<uint32_t, 256> table{};
    for (uint32_t i = 0; i < 256; ++i) {
        uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
            crc = (crc & 1U) != 0U ? ((crc >> 1U) ^ 0x82F6'3B78U) : (crc >> 1U);
        }
        table[i] = crc;
    }
    return table;
}();

[[nodiscard]] inline uint32_t crc32c_sw_append(
    uint32_t prev_crc,
    const void* data,
    std::size_t length) noexcept {
    if (data == nullptr || length == 0) {
        return prev_crc;
    }
    uint32_t crc = prev_crc ^ 0xFFFF'FFFFU;
    const auto* ptr = static_cast<const uint8_t*>(data);
    for (std::size_t i = 0; i < length; ++i) {
        crc = (crc >> 8U) ^ kCrc32cTable[(crc ^ ptr[i]) & 0xFFU];
    }
    return crc ^ 0xFFFF'FFFFU;
}

[[nodiscard]] inline uint32_t crc32c_sw(const void* data, std::size_t length) noexcept {
    return crc32c_sw_append(0U, data, length);
}

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))

__attribute__((target("sse4.2")))
[[nodiscard]] inline uint32_t crc32c_hw_x86_append(
    uint32_t prev_crc,
    const void* data,
    std::size_t length) noexcept {
    if (data == nullptr || length == 0) {
        return prev_crc;
    }
    uint64_t crc64 = static_cast<uint64_t>(prev_crc ^ 0xFFFF'FFFFU);
    const auto* ptr = static_cast<const uint8_t*>(data);

    while (length >= sizeof(uint64_t)) {
        uint64_t chunk = 0;
        std::memcpy(&chunk, ptr, sizeof(uint64_t));
        crc64 = _mm_crc32_u64(crc64, chunk);
        ptr += sizeof(uint64_t);
        length -= sizeof(uint64_t);
    }

    auto crc32 = static_cast<uint32_t>(crc64);
    if (length >= sizeof(uint32_t)) {
        uint32_t chunk = 0;
        std::memcpy(&chunk, ptr, sizeof(uint32_t));
        crc32 = _mm_crc32_u32(crc32, chunk);
        ptr += sizeof(uint32_t);
        length -= sizeof(uint32_t);
    }
    if (length >= sizeof(uint16_t)) {
        uint16_t chunk = 0;
        std::memcpy(&chunk, ptr, sizeof(uint16_t));
        crc32 = _mm_crc32_u16(crc32, chunk);
        ptr += sizeof(uint16_t);
        length -= sizeof(uint16_t);
    }
    if (length == 1U) {
        crc32 = _mm_crc32_u8(crc32, *ptr);
    }
    return crc32 ^ 0xFFFF'FFFFU;
}

[[nodiscard]] inline bool has_sse42() noexcept {
    static const bool supported = []() noexcept {
        __builtin_cpu_init();
        return __builtin_cpu_supports("sse4.2") != 0;
    }();
    return supported;
}

#endif

[[nodiscard]] inline uint32_t crc32c_append(
    uint32_t prev_crc,
    const void* data,
    std::size_t length) noexcept {
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
    if (has_sse42()) {
        return crc32c_hw_x86_append(prev_crc, data, length);
    }
    return crc32c_sw_append(prev_crc, data, length);
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
    if (data == nullptr || length == 0) {
        return prev_crc;
    }
    uint32_t crc = prev_crc ^ 0xFFFF'FFFFU;
    const auto* ptr = static_cast<const uint8_t*>(data);
    while (length >= sizeof(uint64_t)) {
        uint64_t chunk = 0;
        std::memcpy(&chunk, ptr, sizeof(uint64_t));
        crc = __crc32cd(crc, chunk);
        ptr += sizeof(uint64_t);
        length -= sizeof(uint64_t);
    }
    while (length > 0) {
        crc = __crc32cb(crc, *ptr);
        ++ptr;
        --length;
    }
    return crc ^ 0xFFFF'FFFFU;
#else
    return crc32c_sw_append(prev_crc, data, length);
#endif
}

[[nodiscard]] inline uint32_t crc32c_append(
    uint32_t prev_crc,
    std::span<const std::byte> bytes) noexcept {
    return crc32c_append(prev_crc, bytes.data(), bytes.size());
}

[[nodiscard]] inline uint32_t crc32c(const void* data, std::size_t length) noexcept {
    return crc32c_append(0U, data, length);
}

[[nodiscard]] inline uint32_t crc32c(std::span<const std::byte> bytes) noexcept {
    return crc32c_append(0U, bytes.data(), bytes.size());
}

} // namespace nes::detail
