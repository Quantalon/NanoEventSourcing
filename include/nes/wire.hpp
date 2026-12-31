#pragma once

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>

#include "mmapq/types.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/error.hpp"

namespace nes {

static_assert(
    std::endian::native == std::endian::little,
    "NanoEventSourcing requires a little-endian target architecture");

inline constexpr uint16_t kCommandMagic     = 0x434EU; // 'N','C' (LE)
inline constexpr uint16_t kEventMagic       = 0x454EU; // 'N','E' (LE)
inline constexpr uint8_t  kWireVersion      = 1U;
inline constexpr uint32_t kSystemMsgTypeMin = 0xFFFF'0000U;

enum CommandFlags : uint8_t {
    kCmdFlagNone      = 0U,
    kCmdFlagHasCrc32c = 1U << 0U,
    kCmdFlagSystem    = 1U << 1U,
};

struct alignas(8) CommandHeader {
    uint16_t magic{kCommandMagic};
    uint8_t  wire_version{kWireVersion};
    uint8_t  flags{kCmdFlagNone};
    uint32_t msg_type{0};
    uint32_t source_id{0};
    uint32_t payload_crc32c{0};
    uint64_t source_seq{0};
    uint64_t ingress_time_ns{0};

    friend constexpr bool operator==(const CommandHeader&, const CommandHeader&) noexcept = default;
};

static_assert(sizeof(CommandHeader) == 32, "CommandHeader must be exactly 32 bytes");
static_assert(alignof(CommandHeader) == 8, "CommandHeader must be 8-byte aligned");
static_assert(
    std::has_unique_object_representations_v<CommandHeader>,
    "CommandHeader must contain zero implicit padding bytes");

enum EventFlags : uint8_t {
    kEvtFlagNone       = 0U,
    kEvtFlagHasCrc32c  = 1U << 0U,
    kEvtFlagSystem     = 1U << 1U,
    kEvtFlagEndOfBatch = 1U << 2U,
};

struct alignas(8) EventHeader {
    uint16_t magic{kEventMagic};
    uint8_t  wire_version{kWireVersion};
    uint8_t  flags{kEvtFlagNone};
    uint32_t msg_type{0};
    int64_t  command_index{-1};
    uint32_t source_id{0};
    uint16_t event_index_in_batch{0};
    uint16_t payload_version{1};
    uint64_t source_seq{0};
    uint64_t event_time_ns{0};
    uint32_t payload_crc32c{0};
    uint32_t reserved{0};

    friend constexpr bool operator==(const EventHeader&, const EventHeader&) noexcept = default;
};

static_assert(sizeof(EventHeader) == 48, "EventHeader must be exactly 48 bytes");
static_assert(alignof(EventHeader) == 8, "EventHeader must be 8-byte aligned");
static_assert(
    std::has_unique_object_representations_v<EventHeader>,
    "EventHeader must contain zero implicit padding bytes");

/**
 * Borrowed zero-copy view of a framed Command inside `CommandQueue`.
 */
class CommandFrameView {
public:
    constexpr CommandFrameView() noexcept = default;

    [[nodiscard]] static Result<CommandFrameView> parse(
        mmapq::PayloadView raw,
        bool verify_crc = true) noexcept {
        if (raw.size() < sizeof(CommandHeader)) {
            return std::unexpected(Error{ErrorCode::FrameTooShort});
        }
        CommandHeader hdr{};
        std::memcpy(&hdr, raw.data(), sizeof(CommandHeader));
        if (hdr.magic != kCommandMagic) {
            return std::unexpected(Error{ErrorCode::InvalidMagic});
        }
        if (hdr.wire_version != kWireVersion) {
            return std::unexpected(Error{ErrorCode::UnsupportedVersion});
        }

        const std::span<const std::byte> body{
            raw.data() + sizeof(CommandHeader),
            raw.size() - sizeof(CommandHeader)};

        if (verify_crc && (hdr.flags & kCmdFlagHasCrc32c) != 0U) {
            const uint32_t computed = detail::crc32c(body);
            if (computed != hdr.payload_crc32c) {
                return std::unexpected(Error{ErrorCode::CrcMismatch});
            }
        }
        return CommandFrameView{hdr, body};
    }

    [[nodiscard]] constexpr const CommandHeader& header() const noexcept { return header_; }
    [[nodiscard]] constexpr std::span<const std::byte> payload() const noexcept { return payload_; }
    [[nodiscard]] mmapq::PayloadView payload_view() const noexcept {
        return mmapq::PayloadView{payload_};
    }

    [[nodiscard]] constexpr uint32_t msg_type() const noexcept { return header_.msg_type; }
    [[nodiscard]] constexpr uint32_t source_id() const noexcept { return header_.source_id; }
    [[nodiscard]] constexpr uint64_t source_seq() const noexcept { return header_.source_seq; }
    [[nodiscard]] constexpr uint64_t ingress_time_ns() const noexcept {
        return header_.ingress_time_ns;
    }
    [[nodiscard]] constexpr bool is_system() const noexcept {
        return (header_.flags & kCmdFlagSystem) != 0U || header_.msg_type >= kSystemMsgTypeMin;
    }
    [[nodiscard]] constexpr bool has_crc32c() const noexcept {
        return (header_.flags & kCmdFlagHasCrc32c) != 0U;
    }

    template <typename T>
        requires std::is_trivially_copyable_v<T>
    [[nodiscard]] Result<T> read_unaligned() const noexcept {
        if (payload_.size() != sizeof(T)) {
            return std::unexpected(Error{ErrorCode::PayloadSizeMismatch});
        }
        T out;
        std::memcpy(&out, payload_.data(), sizeof(T));
        return out;
    }

    /**
     * Zero-copy pointer access when payload size matches `sizeof(T)` AND the underlying
     * mapped address satisfies `alignof(T)` (otherwise returns `nullptr`).
     */
    template <typename T>
        requires std::is_trivially_copyable_v<T>
    [[nodiscard]] const T* try_as_aligned_ptr() const noexcept {
        if (payload_.size() != sizeof(T)) {
            return nullptr;
        }
        const auto addr = reinterpret_cast<std::uintptr_t>(payload_.data());
        if ((addr % alignof(T)) != 0U) {
            return nullptr;
        }
        return reinterpret_cast<const T*>(payload_.data());
    }

private:
    constexpr CommandFrameView(CommandHeader hdr, std::span<const std::byte> body) noexcept
        : header_(hdr), payload_(body) {}

    CommandHeader header_{};
    std::span<const std::byte> payload_{};
};

/**
 * Borrowed zero-copy view of a framed Event inside an `EventQueue` batch.
 */
class EventFrameView {
public:
    constexpr EventFrameView() noexcept = default;

    [[nodiscard]] static Result<EventFrameView> parse(
        mmapq::PayloadView raw,
        bool verify_crc = true) noexcept {
        if (raw.size() < sizeof(EventHeader)) {
            return std::unexpected(Error{ErrorCode::FrameTooShort});
        }
        EventHeader hdr{};
        std::memcpy(&hdr, raw.data(), sizeof(EventHeader));
        if (hdr.magic != kEventMagic) {
            return std::unexpected(Error{ErrorCode::InvalidMagic});
        }
        if (hdr.wire_version != kWireVersion) {
            return std::unexpected(Error{ErrorCode::UnsupportedVersion});
        }

        const std::span<const std::byte> body{
            raw.data() + sizeof(EventHeader),
            raw.size() - sizeof(EventHeader)};

        if (verify_crc && (hdr.flags & kEvtFlagHasCrc32c) != 0U) {
            const uint32_t computed = detail::crc32c(body);
            if (computed != hdr.payload_crc32c) {
                return std::unexpected(Error{ErrorCode::CrcMismatch});
            }
        }
        return EventFrameView{hdr, body};
    }

    [[nodiscard]] constexpr const EventHeader& header() const noexcept { return header_; }
    [[nodiscard]] constexpr std::span<const std::byte> payload() const noexcept { return payload_; }
    [[nodiscard]] mmapq::PayloadView payload_view() const noexcept {
        return mmapq::PayloadView{payload_};
    }

    [[nodiscard]] constexpr uint32_t msg_type() const noexcept { return header_.msg_type; }
    [[nodiscard]] constexpr int64_t command_index() const noexcept { return header_.command_index; }
    [[nodiscard]] constexpr uint32_t source_id() const noexcept { return header_.source_id; }
    [[nodiscard]] constexpr uint64_t source_seq() const noexcept { return header_.source_seq; }
    [[nodiscard]] constexpr uint16_t event_index_in_batch() const noexcept {
        return header_.event_index_in_batch;
    }
    [[nodiscard]] constexpr uint16_t payload_version() const noexcept {
        return header_.payload_version;
    }
    [[nodiscard]] constexpr uint64_t event_time_ns() const noexcept {
        return header_.event_time_ns;
    }
    [[nodiscard]] constexpr bool is_system() const noexcept {
        return (header_.flags & kEvtFlagSystem) != 0U || header_.msg_type >= kSystemMsgTypeMin;
    }
    [[nodiscard]] constexpr bool is_end_of_batch() const noexcept {
        return (header_.flags & kEvtFlagEndOfBatch) != 0U;
    }
    [[nodiscard]] constexpr bool has_crc32c() const noexcept {
        return (header_.flags & kEvtFlagHasCrc32c) != 0U;
    }

    template <typename T>
        requires std::is_trivially_copyable_v<T>
    [[nodiscard]] Result<T> read_unaligned() const noexcept {
        if (payload_.size() != sizeof(T)) {
            return std::unexpected(Error{ErrorCode::PayloadSizeMismatch});
        }
        T out;
        std::memcpy(&out, payload_.data(), sizeof(T));
        return out;
    }

    template <typename T>
        requires std::is_trivially_copyable_v<T>
    [[nodiscard]] const T* try_as_aligned_ptr() const noexcept {
        if (payload_.size() != sizeof(T)) {
            return nullptr;
        }
        const auto addr = reinterpret_cast<std::uintptr_t>(payload_.data());
        if ((addr % alignof(T)) != 0U) {
            return nullptr;
        }
        return reinterpret_cast<const T*>(payload_.data());
    }

private:
    constexpr EventFrameView(EventHeader hdr, std::span<const std::byte> body) noexcept
        : header_(hdr), payload_(body) {}

    EventHeader header_{};
    std::span<const std::byte> payload_{};
};

} // namespace nes
