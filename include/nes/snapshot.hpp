#pragma once

#include <algorithm>
#include <array>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <format>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "nes/application.hpp"
#include "nes/detail/atomic_file.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/detail/snapshot_stream.hpp"
#include "nes/emitter.hpp"
#include "nes/error.hpp"

namespace nes {

inline constexpr std::array<char, 8> kSnapshotFileMagic{
    {'N', 'E', 'S', 'S', 'N', 'A', 'P', '1'}};
inline constexpr uint32_t kSnapshotFormatVersion = 1U;

/**
 * 64-byte fixed binary header for `<dir>/snaps/snap_<N>.nes`.
 *
 * `next_batch_index == N` follows mmapq Archiving Rule 1: snapshot N holds every
 * committed event batch in `[0, N)`, so after loading `snap_<N>.nes` the consumer
 * resumes polling at batch index `N`.
 */
struct alignas(8) SnapshotFileHeader {
    std::array<char, 8> magic{kSnapshotFileMagic};
    uint32_t format_version{kSnapshotFormatVersion};
    uint32_t header_crc32c{0}; // CRC32C of bytes [16 .. 64)
    int64_t  next_batch_index{0};
    int64_t  last_command_index{-1};
    uint64_t logical_time_ns{0};
    uint64_t app_state_digest{0};
    uint32_t framework_blob_size{0};
    uint32_t body_crc32c{0};
    uint64_t app_blob_size{0};
};

static_assert(sizeof(SnapshotFileHeader) == 64, "SnapshotFileHeader must be 64 bytes");
static_assert(
    std::has_unique_object_representations_v<SnapshotFileHeader>,
    "SnapshotFileHeader must have no implicit padding");

struct SnapshotInfo {
    int64_t next_batch_index{0};
    std::filesystem::path path{};
    SnapshotFileHeader header{};
};

/**
 * Durable atomic snapshot repository managing `<dir>/snaps/snap_<N>.nes`.
 */
class SnapshotStore {
public:
    explicit SnapshotStore(std::filesystem::path snaps_dir)
        : snaps_dir_(std::move(snaps_dir)) {}

    [[nodiscard]] const std::filesystem::path& directory() const noexcept { return snaps_dir_; }

    [[nodiscard]] std::filesystem::path snapshot_path(int64_t next_batch_index) const {
        return snaps_dir_ / std::format("snap_{}.nes", next_batch_index);
    }

    [[nodiscard]] bool exists(int64_t next_batch_index) const noexcept {
        std::error_code ec;
        return std::filesystem::exists(snapshot_path(next_batch_index), ec);
    }

    template <EventSourcedApp App>
    [[nodiscard]] Result<std::filesystem::path> save(
        App& app,
        const detail::EngineState<App>& state,
        int64_t next_batch_index) const {
        if (next_batch_index < 0) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        SnapshotWriter fw_writer;
        if (auto r = fw_writer.write_u64(state.incarnation); !r) {
            return std::unexpected(r.error());
        }
        if (auto r = state.dedup.save_snapshot(fw_writer); !r) {
            return std::unexpected(r.error());
        }
        if (auto r = state.timers.save_snapshot(fw_writer); !r) {
            return std::unexpected(r.error());
        }

        SnapshotWriter app_writer;
        if (auto r = app.save_snapshot(state.app_state, app_writer); !r) {
            return std::unexpected(r.error());
        }

        const auto fw_bytes = fw_writer.bytes();
        const auto app_bytes = app_writer.bytes();
        if (fw_bytes.size() > std::numeric_limits<uint32_t>::max()) {
            return std::unexpected(Error{ErrorCode::OutOfMemory});
        }

        uint32_t body_crc = detail::crc32c_append(0U, fw_bytes);
        body_crc = detail::crc32c_append(body_crc, app_bytes);

        SnapshotFileHeader hdr{};
        hdr.magic = kSnapshotFileMagic;
        hdr.format_version = kSnapshotFormatVersion;
        hdr.next_batch_index = next_batch_index;
        hdr.last_command_index = state.last_command_index;
        hdr.logical_time_ns = state.clock.now_ns();
        hdr.app_state_digest = app.state_digest(state.app_state);
        hdr.framework_blob_size = static_cast<uint32_t>(fw_bytes.size());
        hdr.body_crc32c = body_crc;
        hdr.app_blob_size = app_bytes.size();
        hdr.header_crc32c = compute_header_crc(hdr);

        const auto target = snapshot_path(next_batch_index);
        auto file = detail::AtomicFileWriter::open(target);
        if (!file) {
            return std::unexpected(file.error());
        }
        if (auto r = file->write(&hdr, sizeof(hdr), false); !r) {
            return std::unexpected(r.error());
        }
        if (auto r = file->write(fw_bytes, false); !r) {
            return std::unexpected(r.error());
        }
        if (auto r = file->write(app_bytes, false); !r) {
            return std::unexpected(r.error());
        }
        if (auto r = file->commit(); !r) {
            return std::unexpected(r.error());
        }
        return target;
    }

    template <EventSourcedApp App>
    [[nodiscard]] Result<SnapshotFileHeader> load(
        App& app,
        detail::EngineState<App>& state,
        int64_t next_batch_index) const {
        if (next_batch_index == 0 && !exists(0)) {
            state.reset(app);
            SnapshotFileHeader genesis{};
            genesis.next_batch_index = 0;
            genesis.last_command_index = -1;
            genesis.app_state_digest = app.state_digest(state.app_state);
            return genesis;
        }

        const auto target = snapshot_path(next_batch_index);
        auto raw = detail::read_entire_file(target);
        if (!raw) {
            if (raw.error() == ErrorCode::FileNotFound) {
                return std::unexpected(Error{ErrorCode::SnapshotNotFound});
            }
            return std::unexpected(raw.error());
        }

        auto hdr = parse_and_verify_bytes(*raw, next_batch_index);
        if (!hdr) {
            return std::unexpected(hdr.error());
        }

        const std::size_t fw_offset = sizeof(SnapshotFileHeader);
        const std::size_t fw_len = static_cast<std::size_t>(hdr->framework_blob_size);
        const std::size_t app_offset = fw_offset + fw_len;
        const std::size_t app_len = static_cast<std::size_t>(hdr->app_blob_size);

        SnapshotReader fw_reader{std::span<const std::byte>{raw->data() + fw_offset, fw_len}};
        auto inc = fw_reader.read_u64();
        if (!inc) {
            return std::unexpected(inc.error());
        }

        detail::EngineState<App> loaded = state;
        loaded.reset(app);
        loaded.incarnation = *inc;
        loaded.clock.reset(hdr->logical_time_ns);
        loaded.last_command_index = hdr->last_command_index;
        loaded.next_batch_index = hdr->next_batch_index;

        if (auto r = loaded.dedup.load_snapshot(fw_reader); !r) {
            return std::unexpected(r.error());
        }
        if (auto r = loaded.timers.load_snapshot(fw_reader); !r) {
            return std::unexpected(r.error());
        }
        if (!fw_reader.exhausted()) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }

        SnapshotReader app_reader{std::span<const std::byte>{raw->data() + app_offset, app_len}};
        if (auto r = app.load_snapshot(loaded.app_state, app_reader); !r) {
            return std::unexpected(r.error());
        }
        if (!app_reader.exhausted()) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }

        const uint64_t actual_digest = app.state_digest(loaded.app_state);
        if (actual_digest != hdr->app_state_digest) {
            return std::unexpected(Error{ErrorCode::SnapshotDigestMismatch});
        }

        state = std::move(loaded);
        return *hdr;
    }

    /**
     * Loads only the application state section into a caller-supplied `SnapshotReader` callback
     * (used by stateful `OutputNode` rebasing onto a snapshot).
     */
    template <typename Fn>
    [[nodiscard]] Result<SnapshotFileHeader> inspect_app_section(
        int64_t next_batch_index,
        Fn&& fn) const {
        if (next_batch_index == 0 && !exists(0)) {
            SnapshotReader empty_reader{};
            if (auto r = fn(SnapshotFileHeader{}, empty_reader); !r) {
                return std::unexpected(r.error());
            }
            return SnapshotFileHeader{};
        }
        auto raw = detail::read_entire_file(snapshot_path(next_batch_index));
        if (!raw) {
            if (raw.error() == ErrorCode::FileNotFound) {
                return std::unexpected(Error{ErrorCode::SnapshotNotFound});
            }
            return std::unexpected(raw.error());
        }
        auto hdr = parse_and_verify_bytes(*raw, next_batch_index);
        if (!hdr) {
            return std::unexpected(hdr.error());
        }
        const std::size_t app_offset =
            sizeof(SnapshotFileHeader) + static_cast<std::size_t>(hdr->framework_blob_size);
        const std::size_t app_len = static_cast<std::size_t>(hdr->app_blob_size);
        SnapshotReader app_reader{std::span<const std::byte>{raw->data() + app_offset, app_len}};
        if (auto r = fn(*hdr, app_reader); !r) {
            return std::unexpected(r.error());
        }
        return *hdr;
    }

    [[nodiscard]] Result<SnapshotFileHeader> verify_snapshot_file(
        int64_t next_batch_index) const {
        auto raw = detail::read_entire_file(snapshot_path(next_batch_index));
        if (!raw) {
            if (raw.error() == ErrorCode::FileNotFound) {
                return std::unexpected(Error{ErrorCode::SnapshotNotFound});
            }
            return std::unexpected(raw.error());
        }
        return parse_and_verify_bytes(*raw, next_batch_index);
    }

    [[nodiscard]] Result<std::vector<SnapshotInfo>> list_snapshots() const {
        std::vector<SnapshotInfo> result;
        std::error_code ec;
        if (!std::filesystem::exists(snaps_dir_, ec)) {
            return result;
        }
        for (const auto& entry : std::filesystem::directory_iterator(snaps_dir_, ec)) {
            if (ec) {
                return std::unexpected(Error::from_errno(ec.value()));
            }
            if (!entry.is_regular_file(ec)) {
                continue;
            }
            const std::string fname = entry.path().filename().string();
            int64_t idx = -1;
            if (!parse_snapshot_filename(fname, idx)) {
                continue;
            }
            auto hdr = verify_snapshot_file(idx);
            if (hdr) {
                result.push_back(SnapshotInfo{idx, entry.path(), *hdr});
            }
        }
        std::sort(
            result.begin(),
            result.end(),
            [](const SnapshotInfo& a, const SnapshotInfo& b) noexcept {
                return a.next_batch_index < b.next_batch_index;
            });
        return result;
    }

    /**
     * Cleans up orphaned `.tmp.*` files and prunes snapshots older than `keep_count`
     * (never deleting a snapshot at or above `pinned_min_batch_index`).
     */
    [[nodiscard]] Result<std::size_t> gc(
        std::size_t keep_count = 2,
        int64_t pinned_min_batch_index = -1) const {
        std::error_code ec;
        if (!std::filesystem::exists(snaps_dir_, ec)) {
            return 0U;
        }

        std::size_t removed = 0;
        for (const auto& entry : std::filesystem::directory_iterator(snaps_dir_, ec)) {
            if (ec) {
                break;
            }
            const std::string fname = entry.path().filename().string();
            if (fname.find(".nes.tmp.") != std::string::npos) {
                if (std::filesystem::remove(entry.path(), ec)) {
                    ++removed;
                }
            }
        }

        auto snaps = list_snapshots();
        if (!snaps) {
            return std::unexpected(snaps.error());
        }
        const std::size_t retain = std::max<std::size_t>(1U, keep_count);
        if (snaps->size() <= retain) {
            return removed;
        }

        const std::size_t prune_limit = snaps->size() - retain;
        for (std::size_t i = 0; i < prune_limit; ++i) {
            const auto& info = (*snaps)[i];
            if (pinned_min_batch_index >= 0 && info.next_batch_index >= pinned_min_batch_index) {
                continue;
            }
            if (std::filesystem::remove(info.path, ec)) {
                ++removed;
            }
        }
        return removed;
    }

    [[nodiscard]] static bool parse_snapshot_filename(
        std::string_view fname,
        int64_t& out_index) noexcept {
        constexpr std::string_view kPrefix = "snap_";
        constexpr std::string_view kSuffix = ".nes";
        if (!fname.starts_with(kPrefix) || !fname.ends_with(kSuffix)) {
            return false;
        }
        if (fname.size() <= kPrefix.size() + kSuffix.size()) {
            return false;
        }
        const std::string_view digits =
            fname.substr(kPrefix.size(), fname.size() - kPrefix.size() - kSuffix.size());
        int64_t val = -1;
        const auto [ptr, ec] =
            std::from_chars(digits.data(), digits.data() + digits.size(), val);
        if (ec != std::errc{} || ptr != digits.data() + digits.size() || val < 0) {
            return false;
        }
        out_index = val;
        return true;
    }

private:
    [[nodiscard]] static uint32_t compute_header_crc(const SnapshotFileHeader& hdr) noexcept {
        constexpr std::size_t kCrcStartOffset = offsetof(SnapshotFileHeader, next_batch_index);
        const auto* base = reinterpret_cast<const uint8_t*>(&hdr);
        return detail::crc32c(base + kCrcStartOffset, sizeof(SnapshotFileHeader) - kCrcStartOffset);
    }

    [[nodiscard]] static Result<SnapshotFileHeader> parse_and_verify_bytes(
        std::span<const std::byte> raw,
        int64_t expected_next_batch_index) noexcept {
        if (raw.size() < sizeof(SnapshotFileHeader)) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        SnapshotFileHeader hdr{};
        std::memcpy(&hdr, raw.data(), sizeof(SnapshotFileHeader));
        if (hdr.magic != kSnapshotFileMagic) {
            return std::unexpected(Error{ErrorCode::InvalidMagic});
        }
        if (hdr.format_version != kSnapshotFormatVersion) {
            return std::unexpected(Error{ErrorCode::UnsupportedVersion});
        }
        if (compute_header_crc(hdr) != hdr.header_crc32c) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        if (expected_next_batch_index >= 0 && hdr.next_batch_index != expected_next_batch_index) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        const uint64_t total_expected =
            sizeof(SnapshotFileHeader) + hdr.framework_blob_size + hdr.app_blob_size;
        if (raw.size() != total_expected) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        const auto body = raw.subspan(sizeof(SnapshotFileHeader));
        if (detail::crc32c(body) != hdr.body_crc32c) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        return hdr;
    }

    std::filesystem::path snaps_dir_;
};

} // namespace nes
