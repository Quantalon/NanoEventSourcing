#pragma once

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>

#include "mmapq/types.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/error.hpp"
#include "nes/wire.hpp"

namespace nes {

/**
 * Zero-copy fast-path concept for fixed-layout C++ structs (e.g., orders, fills, risk commands).
 */
template <typename T>
concept TrivialPayload =
    std::is_trivially_copyable_v<std::remove_cvref_t<T>> &&
    requires {
        { std::remove_cvref_t<T>::kMsgType } -> std::convertible_to<uint32_t>;
        { std::remove_cvref_t<T>::kPayloadVersion } -> std::convertible_to<uint16_t>;
    };

/**
 * Extensible zero-allocation codec concept for custom wire formats (SBE, FlatBuffers, Protobuf).
 */
template <typename C, typename T>
concept PayloadCodec = requires(const T& value, std::span<std::byte> out, mmapq::PayloadView in) {
    { C::msg_type() } noexcept -> std::same_as<uint32_t>;
    { C::payload_version() } noexcept -> std::same_as<uint16_t>;
    { C::encoded_size(value) } noexcept -> std::same_as<Result<std::size_t>>;
    { C::encode_into(value, out) } noexcept -> std::same_as<Result<void>>;
    { C::decode(in, uint16_t{}) } -> std::same_as<Result<T>>;
};

/**
 * Built-in `PayloadCodec` adapter for any `TrivialPayload` type `T`.
 */
template <TrivialPayload T>
struct TrivialCodec {
    [[nodiscard]] static constexpr uint32_t msg_type() noexcept {
        return static_cast<uint32_t>(T::kMsgType);
    }

    [[nodiscard]] static constexpr uint16_t payload_version() noexcept {
        return static_cast<uint16_t>(T::kPayloadVersion);
    }

    [[nodiscard]] static constexpr Result<std::size_t> encoded_size(const T&) noexcept {
        return sizeof(T);
    }

    [[nodiscard]] static Result<void> encode_into(
        const T& value,
        std::span<std::byte> out) noexcept {
        if (out.size() < sizeof(T)) {
            return std::unexpected(Error{ErrorCode::BufferTooSmall});
        }
        std::memcpy(out.data(), &value, sizeof(T));
        return {};
    }

    [[nodiscard]] static Result<T> decode(
        mmapq::PayloadView in,
        uint16_t version = T::kPayloadVersion) noexcept {
        if (version != static_cast<uint16_t>(T::kPayloadVersion)) {
            return std::unexpected(Error{ErrorCode::UnsupportedVersion});
        }
        if (in.size() != sizeof(T)) {
            return std::unexpected(Error{ErrorCode::PayloadSizeMismatch});
        }
        T out;
        std::memcpy(&out, in.data(), sizeof(T));
        return out;
    }
};

/**
 * Zero-copy flyweight view codec (e.g., SBE / variable-length binary view).
 *
 * `ViewT` must provide:
 *   - `std::span<const std::byte> bytes() const noexcept`
 *   - `static Result<ViewT> wrap(std::span<const std::byte> bytes, uint16_t version) noexcept`
 */
template <typename ViewT, uint32_t MsgTypeId, uint16_t PayloadVer = 1>
struct FlyweightViewCodec {
    [[nodiscard]] static constexpr uint32_t msg_type() noexcept { return MsgTypeId; }
    [[nodiscard]] static constexpr uint16_t payload_version() noexcept { return PayloadVer; }

    [[nodiscard]] static Result<std::size_t> encoded_size(const ViewT& view) noexcept {
        return view.bytes().size();
    }

    [[nodiscard]] static Result<void> encode_into(
        const ViewT& view,
        std::span<std::byte> out) noexcept {
        const auto src = view.bytes();
        if (out.size() < src.size()) {
            return std::unexpected(Error{ErrorCode::BufferTooSmall});
        }
        if (!src.empty()) {
            std::memcpy(out.data(), src.data(), src.size());
        }
        return {};
    }

    [[nodiscard]] static Result<ViewT> decode(
        mmapq::PayloadView in,
        uint16_t version = PayloadVer) noexcept {
        return ViewT::wrap(in.bytes(), version);
    }
};

/**
 * Contiguous stack-allocated `CommandHeader + T` layout for zero-copy single-call appending
 * when `alignof(T) <= alignof(CommandHeader)`.
 */
template <TrivialPayload T>
    requires (alignof(T) <= alignof(CommandHeader))
struct alignas(8) FramedCommand {
    CommandHeader header{};
    T payload{};

    [[nodiscard]] static FramedCommand make(
        const T& msg,
        uint32_t source_id = 0,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0,
        bool enable_crc32c = true,
        uint8_t extra_flags = kCmdFlagNone) noexcept {
        FramedCommand fc{};
        fc.header.magic = kCommandMagic;
        fc.header.wire_version = kWireVersion;
        fc.header.flags = extra_flags;
        fc.header.msg_type = static_cast<uint32_t>(T::kMsgType);
        if (fc.header.msg_type >= kSystemMsgTypeMin) {
            fc.header.flags = static_cast<uint8_t>(fc.header.flags | kCmdFlagSystem);
        }
        fc.header.source_id = source_id;
        fc.header.source_seq = source_seq;
        fc.header.ingress_time_ns = ingress_time_ns;
        fc.payload = msg;
        if (enable_crc32c) {
            fc.header.flags = static_cast<uint8_t>(fc.header.flags | kCmdFlagHasCrc32c);
            fc.header.payload_crc32c = detail::crc32c(&fc.payload, sizeof(T));
        }
        return fc;
    }

    [[nodiscard]] std::span<const std::byte> as_bytes() const noexcept {
        // Use sizeof(CommandHeader) + sizeof(T) rather than sizeof(FramedCommand)
        // in case alignas(8) added trailing padding after T (e.g. 4-byte T).
        return std::span<const std::byte>{
            reinterpret_cast<const std::byte*>(this),
            sizeof(CommandHeader) + sizeof(T)};
    }
};

/**
 * Encodes a command header + raw payload bytes into a caller-supplied destination buffer.
 */
[[nodiscard]] inline Result<std::size_t> encode_raw_command_into(
    std::span<std::byte> out,
    uint32_t msg_type,
    std::span<const std::byte> payload_bytes,
    uint32_t source_id = 0,
    uint64_t source_seq = 0,
    uint64_t ingress_time_ns = 0,
    bool enable_crc32c = true,
    uint8_t extra_flags = kCmdFlagNone) noexcept {
    const std::size_t total = sizeof(CommandHeader) + payload_bytes.size();
    if (out.size() < total) {
        return std::unexpected(Error{ErrorCode::BufferTooSmall});
    }

    CommandHeader hdr{};
    hdr.magic = kCommandMagic;
    hdr.wire_version = kWireVersion;
    hdr.flags = extra_flags;
    hdr.msg_type = msg_type;
    if (msg_type >= kSystemMsgTypeMin) {
        hdr.flags = static_cast<uint8_t>(hdr.flags | kCmdFlagSystem);
    }
    hdr.source_id = source_id;
    hdr.source_seq = source_seq;
    hdr.ingress_time_ns = ingress_time_ns;

    if (enable_crc32c) {
        hdr.flags = static_cast<uint8_t>(hdr.flags | kCmdFlagHasCrc32c);
        hdr.payload_crc32c = detail::crc32c(payload_bytes);
    }

    std::memcpy(out.data(), &hdr, sizeof(CommandHeader));
    if (!payload_bytes.empty()) {
        std::memcpy(out.data() + sizeof(CommandHeader), payload_bytes.data(), payload_bytes.size());
    }
    return total;
}

template <TrivialPayload T>
[[nodiscard]] inline Result<T> decode_trivial(const CommandFrameView& frame) noexcept {
    if (frame.msg_type() != static_cast<uint32_t>(T::kMsgType)) {
        return std::unexpected(Error{ErrorCode::InvalidArgument});
    }
    return frame.read_unaligned<T>();
}

template <TrivialPayload T>
[[nodiscard]] inline Result<T> decode_trivial(const EventFrameView& frame) noexcept {
    if (frame.msg_type() != static_cast<uint32_t>(T::kMsgType)) {
        return std::unexpected(Error{ErrorCode::InvalidArgument});
    }
    return TrivialCodec<T>::decode(frame.payload_view(), frame.payload_version());
}

template <typename C, typename T>
    requires PayloadCodec<C, T>
[[nodiscard]] inline Result<T> decode_with_codec(const CommandFrameView& frame) {
    if (frame.msg_type() != C::msg_type()) {
        return std::unexpected(Error{ErrorCode::InvalidArgument});
    }
    return C::decode(frame.payload_view(), C::payload_version());
}

template <typename C, typename T>
    requires PayloadCodec<C, T>
[[nodiscard]] inline Result<T> decode_with_codec(const EventFrameView& frame) {
    if (frame.msg_type() != C::msg_type()) {
        return std::unexpected(Error{ErrorCode::InvalidArgument});
    }
    return C::decode(frame.payload_view(), frame.payload_version());
}

} // namespace nes
