#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <utility>
#include <vector>

#include "mmapq/appender.hpp"
#include "mmapq/queue.hpp"
#include "nes/codec.hpp"
#include "nes/config.hpp"
#include "nes/error.hpp"
#include "nes/system_messages.hpp"
#include "nes/wire.hpp"

namespace nes {

/**
 * Zero-allocation producer client for submitting commands to `CommandQueue`.
 *
 * Each gateway / adapter thread owns one `CommandSender` (one lock-free mmapq lane).
 * Uses `FramedCommand<T>` stack framing or a 4 KiB stack buffer (with a pre-reserved
 * scratch vector fallback for large variable-length payloads) so steady-state sends
 * perform zero heap allocations.
 */
class CommandSender {
public:
    static constexpr std::size_t kStackScratchBytes = 4096;

    CommandSender() noexcept = default;

    CommandSender(const CommandSender&) = delete;
    CommandSender& operator=(const CommandSender&) = delete;

    CommandSender(CommandSender&&) noexcept = default;
    CommandSender& operator=(CommandSender&&) noexcept = default;

    ~CommandSender() = default;

    [[nodiscard]] static Result<CommandSender> create(
        const WorkspaceConfig& cfg,
        uint32_t default_source_id = 0,
        std::optional<uint8_t> fixed_appender_id = std::nullopt) {
        std::error_code ec;
        std::filesystem::create_directories(cfg.directory(), ec);
        if (ec) {
            return std::unexpected(Error::from_errno(ec.value()));
        }

        auto q = mmapq::IndexedQueue::create(cfg.make_command_queue_config());
        if (!q) {
            return std::unexpected(Error::from_mmapq(q.error()));
        }

        auto app = fixed_appender_id.has_value()
                       ? q->create_appender_with_id(*fixed_appender_id)
                       : q->create_appender();
        if (!app) {
            return std::unexpected(Error::from_mmapq(app.error()));
        }

        return CommandSender{
            std::move(*q),
            std::move(*app),
            default_source_id,
            cfg.is_crc32c_enabled()};
    }

    template <TrivialPayload T>
    [[nodiscard]] Result<int64_t> send(
        const T& msg,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0) noexcept {
        return send_from_source(default_source_id_, msg, source_seq, ingress_time_ns);
    }

    template <TrivialPayload T>
    [[nodiscard]] Result<int64_t> send_from_source(
        uint32_t source_id,
        const T& msg,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0) noexcept {
        if constexpr (alignof(T) <= alignof(CommandHeader)) {
            const auto framed = FramedCommand<T>::make(
                msg,
                source_id,
                source_seq,
                ingress_time_ns,
                enable_crc32c_);
            const auto bytes = framed.as_bytes();
            auto idx = appender_.append(bytes.data(), bytes.size());
            if (!idx) {
                return std::unexpected(Error::from_mmapq(idx.error()));
            }
            return *idx;
        } else {
            const std::span<const std::byte> body{
                reinterpret_cast<const std::byte*>(&msg),
                sizeof(T)};
            return send_raw_from_source(
                source_id,
                static_cast<uint32_t>(T::kMsgType),
                body,
                source_seq,
                ingress_time_ns);
        }
    }

    template <typename C, typename T>
        requires PayloadCodec<C, T>
    [[nodiscard]] Result<int64_t> send_with_codec(
        const T& msg,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0) noexcept {
        return send_with_codec_from_source<C, T>(
            default_source_id_,
            msg,
            source_seq,
            ingress_time_ns);
    }

    template <typename C, typename T>
        requires PayloadCodec<C, T>
    [[nodiscard]] Result<int64_t> send_with_codec_from_source(
        uint32_t source_id,
        const T& msg,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0) noexcept {
        auto body_sz = C::encoded_size(msg);
        if (!body_sz) {
            return std::unexpected(body_sz.error());
        }
        const std::size_t total = sizeof(CommandHeader) + *body_sz;

        std::array<std::byte, kStackScratchBytes> stack_buf{};
        std::span<std::byte> target_buf{};
        if (total <= stack_buf.size()) {
            target_buf = std::span<std::byte>{stack_buf.data(), total};
        } else {
            if (scratch_buf_.size() < total) {
                scratch_buf_.resize(total);
            }
            target_buf = std::span<std::byte>{scratch_buf_.data(), total};
        }

        const auto body_out = target_buf.subspan(sizeof(CommandHeader), *body_sz);
        if (auto enc = C::encode_into(msg, body_out); !enc) {
            return std::unexpected(enc.error());
        }

        CommandHeader hdr{};
        hdr.magic = kCommandMagic;
        hdr.wire_version = kWireVersion;
        hdr.flags = C::msg_type() >= kSystemMsgTypeMin ? kCmdFlagSystem : kCmdFlagNone;
        hdr.msg_type = C::msg_type();
        hdr.source_id = source_id;
        hdr.source_seq = source_seq;
        hdr.ingress_time_ns = ingress_time_ns;
        if (enable_crc32c_) {
            hdr.flags = static_cast<uint8_t>(hdr.flags | kCmdFlagHasCrc32c);
            hdr.payload_crc32c = detail::crc32c(body_out);
        }
        std::memcpy(target_buf.data(), &hdr, sizeof(CommandHeader));

        auto idx = appender_.append(target_buf.data(), target_buf.size());
        if (!idx) {
            return std::unexpected(Error::from_mmapq(idx.error()));
        }
        return *idx;
    }

    [[nodiscard]] Result<int64_t> send_raw(
        uint32_t msg_type,
        std::span<const std::byte> payload,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0) noexcept {
        return send_raw_from_source(
            default_source_id_,
            msg_type,
            payload,
            source_seq,
            ingress_time_ns);
    }

    [[nodiscard]] Result<int64_t> send_raw_from_source(
        uint32_t source_id,
        uint32_t msg_type,
        std::span<const std::byte> payload,
        uint64_t source_seq = 0,
        uint64_t ingress_time_ns = 0) noexcept {
        const std::size_t total = sizeof(CommandHeader) + payload.size();
        std::array<std::byte, kStackScratchBytes> stack_buf{};
        std::span<std::byte> target_buf{};
        if (total <= stack_buf.size()) {
            target_buf = std::span<std::byte>{stack_buf.data(), total};
        } else {
            if (scratch_buf_.size() < total) {
                scratch_buf_.resize(total);
            }
            target_buf = std::span<std::byte>{scratch_buf_.data(), total};
        }

        auto encoded = encode_raw_command_into(
            target_buf,
            msg_type,
            payload,
            source_id,
            source_seq,
            ingress_time_ns,
            enable_crc32c_);
        if (!encoded) {
            return std::unexpected(encoded.error());
        }

        auto idx = appender_.append(target_buf.data(), *encoded);
        if (!idx) {
            return std::unexpected(Error::from_mmapq(idx.error()));
        }
        return *idx;
    }

    [[nodiscard]] Result<int64_t> send_advance_time(uint64_t target_time_ns) noexcept {
        const AdvanceTimeCmd cmd{target_time_ns};
        return send_from_source(0U, cmd, 0ULL, target_time_ns);
    }

    /**
     * Raw unframed append (primarily for chaos/corruption testing of malformed frames).
     */
    [[nodiscard]] Result<int64_t> append_unframed_bytes(
        std::span<const std::byte> raw_bytes) noexcept {
        auto idx = appender_.append(raw_bytes.data(), raw_bytes.size());
        if (!idx) {
            return std::unexpected(Error::from_mmapq(idx.error()));
        }
        return *idx;
    }

    [[nodiscard]] Result<uint8_t> appender_id() const noexcept {
        auto id = appender_.id();
        if (!id) {
            return std::unexpected(Error::from_mmapq(id.error()));
        }
        return *id;
    }

    [[nodiscard]] uint32_t default_source_id() const noexcept { return default_source_id_; }
    void set_default_source_id(uint32_t sid) noexcept { default_source_id_ = sid; }
    [[nodiscard]] bool is_open() const noexcept { return appender_.is_open(); }

    void close() noexcept {
        appender_.close();
        queue_.close();
    }

private:
    CommandSender(
        mmapq::IndexedQueue queue,
        mmapq::IndexedAppender appender,
        uint32_t default_source_id,
        bool enable_crc32c)
        : queue_(std::move(queue)),
          appender_(std::move(appender)),
          default_source_id_(default_source_id),
          enable_crc32c_(enable_crc32c) {
        scratch_buf_.reserve(65536);
    }

    mmapq::IndexedQueue queue_{};
    mmapq::IndexedAppender appender_{};
    uint32_t default_source_id_{0};
    bool enable_crc32c_{true};
    std::vector<std::byte> scratch_buf_{};
};

} // namespace nes
