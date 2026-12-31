#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "nes/error.hpp"

namespace nes {

/**
 * Binary serializer for deterministic application & framework snapshots.
 */
class SnapshotWriter {
public:
    SnapshotWriter() = default;

    void reserve(std::size_t bytes) { buffer_.reserve(bytes); }

    [[nodiscard]] Result<void> write_bytes(const void* data, std::size_t len) {
        if (len == 0) {
            return {};
        }
        if (data == nullptr) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        const auto* ptr = static_cast<const std::byte*>(data);
        buffer_.insert(buffer_.end(), ptr, ptr + len);
        return {};
    }

    [[nodiscard]] Result<void> write_bytes(std::span<const std::byte> span) {
        return write_bytes(span.data(), span.size());
    }

    template <typename T>
        requires std::is_trivially_copyable_v<T>
    [[nodiscard]] Result<void> write_trivial(const T& value) {
        return write_bytes(&value, sizeof(T));
    }

    [[nodiscard]] Result<void> write_u8(uint8_t v) { return write_trivial(v); }
    [[nodiscard]] Result<void> write_u16(uint16_t v) { return write_trivial(v); }
    [[nodiscard]] Result<void> write_u32(uint32_t v) { return write_trivial(v); }
    [[nodiscard]] Result<void> write_u64(uint64_t v) { return write_trivial(v); }
    [[nodiscard]] Result<void> write_i64(int64_t v) { return write_trivial(v); }

    [[nodiscard]] Result<void> write_string(std::string_view sv) {
        if (auto r = write_u64(static_cast<uint64_t>(sv.size())); !r) {
            return r;
        }
        return write_bytes(sv.data(), sv.size());
    }

    [[nodiscard]] std::span<const std::byte> bytes() const noexcept { return buffer_; }
    [[nodiscard]] std::size_t size() const noexcept { return buffer_.size(); }
    void clear() noexcept { buffer_.clear(); }

private:
    std::vector<std::byte> buffer_{};
};

/**
 * Bounds-checked binary deserializer for deterministic snapshots.
 */
class SnapshotReader {
public:
    constexpr SnapshotReader() noexcept = default;
    explicit constexpr SnapshotReader(std::span<const std::byte> data) noexcept
        : data_(data) {}

    [[nodiscard]] Result<std::span<const std::byte>> read_bytes(std::size_t len) noexcept {
        if (offset_ + len > data_.size()) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        const auto slice = data_.subspan(offset_, len);
        offset_ += len;
        return slice;
    }

    [[nodiscard]] Result<void> read_into(void* dst, std::size_t len) noexcept {
        if (len == 0) {
            return {};
        }
        if (dst == nullptr) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        auto slice = read_bytes(len);
        if (!slice) {
            return std::unexpected(slice.error());
        }
        std::memcpy(dst, slice->data(), len);
        return {};
    }

    template <typename T>
        requires std::is_trivially_copyable_v<T>
    [[nodiscard]] Result<T> read_trivial() noexcept {
        T out{};
        if (auto r = read_into(&out, sizeof(T)); !r) {
            return std::unexpected(r.error());
        }
        return out;
    }

    [[nodiscard]] Result<uint8_t> read_u8() noexcept { return read_trivial<uint8_t>(); }
    [[nodiscard]] Result<uint16_t> read_u16() noexcept { return read_trivial<uint16_t>(); }
    [[nodiscard]] Result<uint32_t> read_u32() noexcept { return read_trivial<uint32_t>(); }
    [[nodiscard]] Result<uint64_t> read_u64() noexcept { return read_trivial<uint64_t>(); }
    [[nodiscard]] Result<int64_t> read_i64() noexcept { return read_trivial<int64_t>(); }

    [[nodiscard]] Result<std::string> read_string() {
        auto len = read_u64();
        if (!len) {
            return std::unexpected(len.error());
        }
        if (*len > remaining()) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        auto slice = read_bytes(static_cast<std::size_t>(*len));
        if (!slice) {
            return std::unexpected(slice.error());
        }
        return std::string{
            reinterpret_cast<const char*>(slice->data()),
            slice->size()};
    }

    [[nodiscard]] constexpr std::size_t remaining() const noexcept {
        return data_.size() - offset_;
    }

    [[nodiscard]] constexpr bool exhausted() const noexcept {
        return offset_ == data_.size();
    }

private:
    std::span<const std::byte> data_{};
    std::size_t offset_{0};
};

} // namespace nes
