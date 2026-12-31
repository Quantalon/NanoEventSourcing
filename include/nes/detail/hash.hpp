#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>

namespace nes::detail {

/**
 * Deterministic 64-bit rolling stream & state digest hasher.
 *
 * Processes 8-byte blocks with XXH64 primes and finalizes with SplitMix64/XXH64
 * avalanche mixing for fast, platform-consistent state & event stream digests.
 */
class RollingHasher64 {
public:
    static constexpr uint64_t kPrime1 = 0x9E37'79B1'85EB'CA87ULL;
    static constexpr uint64_t kPrime2 = 0xC2B2'AE3D'27D4'EB4FULL;
    static constexpr uint64_t kPrime3 = 0x1656'67B1'9E37'79F9ULL;
    static constexpr uint64_t kPrime4 = 0x85EB'CA77'C2B2'AE63ULL;
    static constexpr uint64_t kPrime5 = 0x27D4'EB2F'1656'67C5ULL;

    constexpr explicit RollingHasher64(uint64_t seed = 0) noexcept
        : state_(seed + kPrime5) {}

    void update_bytes(const void* data, std::size_t len) noexcept {
        if (data == nullptr || len == 0) {
            return;
        }
        total_len_ += len;
        const auto* ptr = static_cast<const uint8_t*>(data);

        while (len >= sizeof(uint64_t)) {
            uint64_t k = 0;
            std::memcpy(&k, ptr, sizeof(uint64_t));
            k *= kPrime2;
            k = std::rotl(k, 31);
            k *= kPrime1;
            state_ ^= k;
            state_ = std::rotl(state_, 27) * kPrime1 + kPrime4;
            ptr += sizeof(uint64_t);
            len -= sizeof(uint64_t);
        }

        while (len > 0) {
            state_ ^= static_cast<uint64_t>(*ptr) * kPrime5;
            state_ = std::rotl(state_, 11) * kPrime1;
            ++ptr;
            --len;
        }
    }

    void update_bytes(std::span<const std::byte> span) noexcept {
        update_bytes(span.data(), span.size());
    }

    template <typename T>
        requires (std::is_trivially_copyable_v<T> && std::has_unique_object_representations_v<T>)
    void update_value(const T& v) noexcept {
        update_bytes(&v, sizeof(T));
    }

    void update_u64(uint64_t v) noexcept { update_bytes(&v, sizeof(v)); }
    void update_i64(int64_t v) noexcept { update_bytes(&v, sizeof(v)); }
    void update_u32(uint32_t v) noexcept { update_bytes(&v, sizeof(v)); }

    [[nodiscard]] constexpr uint64_t digest() const noexcept {
        uint64_t h = state_ + total_len_;
        h ^= h >> 33U;
        h *= kPrime2;
        h ^= h >> 29U;
        h *= kPrime3;
        h ^= h >> 32U;
        return h;
    }

private:
    uint64_t state_{kPrime5};
    uint64_t total_len_{0};
};

[[nodiscard]] inline uint64_t hash64(const void* data, std::size_t len, uint64_t seed = 0) noexcept {
    RollingHasher64 h{seed};
    h.update_bytes(data, len);
    return h.digest();
}

[[nodiscard]] inline uint64_t hash64(std::span<const std::byte> bytes, uint64_t seed = 0) noexcept {
    return hash64(bytes.data(), bytes.size(), seed);
}

} // namespace nes::detail
