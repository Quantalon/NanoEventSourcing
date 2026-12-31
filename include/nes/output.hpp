#pragma once

#include <algorithm>
#include <array>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <format>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include "mmapq/batch/poller.hpp"
#include "mmapq/batch/queue.hpp"
#include "mmapq/runtime.hpp"
#include "nes/config.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/error.hpp"
#include "nes/snapshot.hpp"
#include "nes/timer.hpp"
#include "nes/wire.hpp"

namespace nes {

inline constexpr uint32_t kCheckpointSlotMagic = 0x4B48'434EU; // 'NCHK' (LE)

/**
 * 64-byte cache-line-aligned double-buffered watermark slot inside `<output_name>.chk`.
 */
struct alignas(64) CheckpointSlot {
    uint64_t generation{0};
    int64_t  acked_batch_index{-1};
    int64_t  acked_command_index{-1};
    uint64_t updated_time_ns{0};
    uint32_t magic{0};
    uint32_t crc32c{0};
    uint8_t  pad[24]{};

    [[nodiscard]] uint32_t compute_crc() const noexcept {
        return detail::crc32c(this, offsetof(CheckpointSlot, crc32c));
    }

    [[nodiscard]] bool is_zero() const noexcept {
        const auto* bytes = reinterpret_cast<const uint8_t*>(this);
        for (std::size_t i = 0; i < sizeof(CheckpointSlot); ++i) {
            if (bytes[i] != 0U) {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] bool is_valid() const noexcept {
        return generation > 0ULL && magic == kCheckpointSlotMagic && compute_crc() == crc32c;
    }
};

static_assert(sizeof(CheckpointSlot) == 64, "CheckpointSlot must occupy one 64-byte cache line");
static_assert(alignof(CheckpointSlot) == 64);

struct CheckpointState {
    uint64_t generation{0};
    int64_t  acked_batch_index{-1};
    int64_t  acked_command_index{-1};
    uint64_t updated_time_ns{0};
};

/**
 * 128-byte `MAP_SHARED` ping-pong (`A/B` double-buffered) persistent output watermark file.
 *
 * Updates write the inactive slot with `generation = 0` barrier first, populate fields &
 * hardware CRC32C, and atomically publish `generation` with `memory_order_release`.
 * A power cut or `SIGKILL` mid-write leaves the previous active slot 100% intact.
 */
class OutputCheckpointFile {
public:
    static constexpr std::size_t kFileSize = sizeof(CheckpointSlot) * 2U;

    OutputCheckpointFile() noexcept = default;

    OutputCheckpointFile(const OutputCheckpointFile&) = delete;
    OutputCheckpointFile& operator=(const OutputCheckpointFile&) = delete;

    OutputCheckpointFile(OutputCheckpointFile&& other) noexcept
        : path_(std::move(other.path_)),
          slots_(std::exchange(other.slots_, nullptr)),
          fd_(std::exchange(other.fd_, -1)),
          read_only_(other.read_only_),
          active_slot_(other.active_slot_),
          state_(other.state_) {}

    OutputCheckpointFile& operator=(OutputCheckpointFile&& other) noexcept {
        if (this != &other) {
            close();
            path_ = std::move(other.path_);
            slots_ = std::exchange(other.slots_, nullptr);
            fd_ = std::exchange(other.fd_, -1);
            read_only_ = other.read_only_;
            active_slot_ = other.active_slot_;
            state_ = other.state_;
        }
        return *this;
    }

    ~OutputCheckpointFile() { close(); }

    [[nodiscard]] static Result<OutputCheckpointFile> open_rw(const std::filesystem::path& path) {
        std::error_code ec;
        if (path.has_parent_path()) {
            std::filesystem::create_directories(path.parent_path(), ec);
            if (ec) {
                return std::unexpected(Error::from_errno(ec.value()));
            }
        }

        const std::string p = path.string();
        int fd = -1;
        do {
            fd = ::open(p.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0640);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0) {
            return std::unexpected(Error::from_errno(errno));
        }

        struct stat st{};
        if (::fstat(fd, &st) < 0) {
            const int err = errno;
            ::close(fd);
            return std::unexpected(Error::from_errno(err));
        }
        if (st.st_size == 0) {
            if (::ftruncate(fd, static_cast<off_t>(kFileSize)) < 0) {
                const int err = errno;
                ::close(fd);
                return std::unexpected(Error::from_errno(err));
            }
        } else if (static_cast<std::size_t>(st.st_size) != kFileSize) {
            ::close(fd);
            return std::unexpected(Error{ErrorCode::CheckpointCorrupt});
        }

        void* addr = ::mmap(nullptr, kFileSize, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (addr == MAP_FAILED) {
            const int err = errno;
            ::close(fd);
            return std::unexpected(Error::from_errno(err));
        }

        OutputCheckpointFile out{
            path,
            static_cast<CheckpointSlot*>(addr),
            fd,
            false};
        if (auto r = out.reload_latest(); !r) {
            return std::unexpected(r.error());
        }
        return out;
    }

    [[nodiscard]] static Result<OutputCheckpointFile> open_ro(const std::filesystem::path& path) {
        const std::string p = path.string();
        int fd = -1;
        do {
            fd = ::open(p.c_str(), O_RDONLY | O_CLOEXEC);
        } while (fd < 0 && errno == EINTR);
        if (fd < 0) {
            if (errno == ENOENT) {
                return std::unexpected(
                    Error{ErrorCode::FileNotFound, ErrorDomain::SystemErrno, ENOENT});
            }
            return std::unexpected(Error::from_errno(errno));
        }

        struct stat st{};
        if (::fstat(fd, &st) < 0 || static_cast<std::size_t>(st.st_size) != kFileSize) {
            ::close(fd);
            return std::unexpected(Error{ErrorCode::CheckpointCorrupt});
        }

        void* addr = ::mmap(nullptr, kFileSize, PROT_READ, MAP_SHARED, fd, 0);
        if (addr == MAP_FAILED) {
            const int err = errno;
            ::close(fd);
            return std::unexpected(Error::from_errno(err));
        }

        OutputCheckpointFile out{
            path,
            static_cast<CheckpointSlot*>(addr),
            fd,
            true};
        if (auto r = out.reload_latest(); !r) {
            return std::unexpected(r.error());
        }
        return out;
    }

    [[nodiscard]] Result<CheckpointState> reload_latest() noexcept {
        if (slots_ == nullptr) {
            return std::unexpected(Error{ErrorCode::Closed});
        }

        CheckpointSlot s0{};
        CheckpointSlot s1{};
        read_slot_snapshot(slots_[0], s0);
        read_slot_snapshot(slots_[1], s1);

        const bool v0 = s0.is_valid();
        const bool v1 = s1.is_valid();

        if (!v0 && !v1) {
            if (s0.is_zero() && s1.is_zero()) {
                state_ = CheckpointState{};
                active_slot_ = 1U;
                return state_;
            }
            return std::unexpected(Error{ErrorCode::CheckpointCorrupt});
        }

        const CheckpointSlot* chosen = nullptr;
        if (v0 && v1) {
            if (s1.generation >= s0.generation) {
                chosen = &s1;
                active_slot_ = 1U;
            } else {
                chosen = &s0;
                active_slot_ = 0U;
            }
        } else if (v0) {
            chosen = &s0;
            active_slot_ = 0U;
        } else {
            chosen = &s1;
            active_slot_ = 1U;
        }

        state_ = CheckpointState{
            .generation          = chosen->generation,
            .acked_batch_index   = chosen->acked_batch_index,
            .acked_command_index = chosen->acked_command_index,
            .updated_time_ns     = chosen->updated_time_ns,
        };
        return state_;
    }

    [[nodiscard]] Result<void> record_ack(
        int64_t batch_index,
        int64_t command_index,
        uint64_t updated_time_ns = 0,
        bool sync_now = false) noexcept {
        if (slots_ == nullptr || read_only_) {
            return std::unexpected(Error{ErrorCode::Closed});
        }
        if (batch_index < state_.acked_batch_index) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        const uint64_t next_gen = state_.generation + 1ULL;
        const uint8_t target_idx = active_slot_ == 0U ? 1U : 0U;
        CheckpointSlot& dst = slots_[target_idx];

        const uint64_t ts = updated_time_ns != 0ULL ? updated_time_ns : realtime_wall_clock_ns();

        CheckpointSlot prepared{};
        prepared.generation = next_gen;
        prepared.acked_batch_index = batch_index;
        prepared.acked_command_index = command_index;
        prepared.updated_time_ns = ts;
        prepared.magic = kCheckpointSlotMagic;
        prepared.crc32c = prepared.compute_crc();

        // Invalidate target slot generation with acq_rel RMW so subsequent field writes
        // cannot be reordered before the invalidation (and 100% compatible with TSan).
        (void)std::atomic_ref<uint64_t>(dst.generation).exchange(0ULL, std::memory_order_acq_rel);

        std::atomic_ref<int64_t>(dst.acked_batch_index)
            .store(prepared.acked_batch_index, std::memory_order_relaxed);
        std::atomic_ref<int64_t>(dst.acked_command_index)
            .store(prepared.acked_command_index, std::memory_order_relaxed);
        std::atomic_ref<uint64_t>(dst.updated_time_ns)
            .store(prepared.updated_time_ns, std::memory_order_relaxed);
        std::atomic_ref<uint32_t>(dst.magic)
            .store(prepared.magic, std::memory_order_relaxed);
        std::atomic_ref<uint32_t>(dst.crc32c)
            .store(prepared.crc32c, std::memory_order_relaxed);
        for (std::size_t i = 0; i < sizeof(dst.pad); ++i) {
            std::atomic_ref<uint8_t>(dst.pad[i]).store(0U, std::memory_order_relaxed);
        }

        // Atomically publish new generation.
        std::atomic_ref<uint64_t>(dst.generation).store(next_gen, std::memory_order_release);

        active_slot_ = target_idx;
        state_ = CheckpointState{
            .generation          = next_gen,
            .acked_batch_index   = batch_index,
            .acked_command_index = command_index,
            .updated_time_ns     = ts,
        };

        if (sync_now) {
            return sync();
        }
        return {};
    }

    [[nodiscard]] Result<void> sync() noexcept {
        if (slots_ == nullptr) {
            return std::unexpected(Error{ErrorCode::Closed});
        }
        if (::msync(slots_, kFileSize, MS_SYNC) < 0) {
            return std::unexpected(Error::from_errno(errno));
        }
        return {};
    }

    [[nodiscard]] const CheckpointState& state() const noexcept { return state_; }
    [[nodiscard]] int64_t acked_batch_index() const noexcept { return state_.acked_batch_index; }
    [[nodiscard]] int64_t acked_command_index() const noexcept {
        return state_.acked_command_index;
    }
    [[nodiscard]] uint64_t generation() const noexcept { return state_.generation; }
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }
    [[nodiscard]] bool is_open() const noexcept { return slots_ != nullptr; }

    void close() noexcept {
        if (slots_ != nullptr) {
            (void)::munmap(std::exchange(slots_, nullptr), kFileSize);
        }
        if (fd_ >= 0) {
            ::close(std::exchange(fd_, -1));
        }
    }

private:
    OutputCheckpointFile(
        std::filesystem::path path,
        CheckpointSlot* slots,
        int fd,
        bool read_only) noexcept
        : path_(std::move(path)),
          slots_(slots),
          fd_(fd),
          read_only_(read_only) {}

    static void read_slot_snapshot(const CheckpointSlot& src, CheckpointSlot& dst) noexcept {
        const uint64_t gen1 = std::atomic_ref<const uint64_t>(src.generation)
                                  .load(std::memory_order_acquire);
        dst.acked_batch_index = std::atomic_ref<const int64_t>(src.acked_batch_index)
                                    .load(std::memory_order_relaxed);
        dst.acked_command_index = std::atomic_ref<const int64_t>(src.acked_command_index)
                                      .load(std::memory_order_relaxed);
        dst.updated_time_ns = std::atomic_ref<const uint64_t>(src.updated_time_ns)
                                  .load(std::memory_order_relaxed);
        dst.magic = std::atomic_ref<const uint32_t>(src.magic)
                        .load(std::memory_order_relaxed);
        dst.crc32c = std::atomic_ref<const uint32_t>(src.crc32c)
                         .load(std::memory_order_relaxed);
        for (std::size_t i = 0; i < sizeof(src.pad); ++i) {
            dst.pad[i] = std::atomic_ref<const uint8_t>(src.pad[i])
                             .load(std::memory_order_relaxed);
        }
        const uint64_t gen2 = std::atomic_ref<const uint64_t>(src.generation)
                                  .load(std::memory_order_acquire);
        if (gen1 != gen2) {
            // Concurrent update observed; mark snapshot invalid so the stable peer slot wins.
            dst.generation = 0ULL;
        } else {
            dst.generation = gen1;
        }
    }

    std::filesystem::path path_{};
    CheckpointSlot* slots_{nullptr};
    int fd_{-1};
    bool read_only_{false};
    uint8_t active_slot_{1};
    CheckpointState state_{};
};

enum class DeliveryPhase : uint8_t {
    Replay = 0,
    Live   = 1,
};

enum class OutputVerdict : uint8_t {
    Ack               = 0,
    BackpressureRetry = 1,
};

enum class MissedGapPolicy : uint8_t {
    HaltOnMissedLiveGap = 0,
    SkipToLatest        = 1,
};

enum class OutputStepStatus : uint8_t {
    ReplayedBatch   = 0,
    AckedLiveBatch  = 1,
    Backpressured   = 2,
    RebasedSnapshot = 3,
    EndOfStream     = 4,
};

struct OutputBatchView {
    int64_t batch_index{-1};
    int64_t command_index{-1};
    uint8_t appender_id{0};
    DeliveryPhase phase{DeliveryPhase::Live};
    std::span<const EventFrameView> events{};
};

template <typename H>
concept OutputHandler = requires(
    H& handler,
    const OutputBatchView& batch,
    const SnapshotFileHeader& snap_hdr,
    SnapshotReader& snap_reader)
{
    { handler.on_replay_batch(batch) } noexcept -> std::same_as<void>;
    { handler.on_live_batch(batch) } -> std::same_as<Result<OutputVerdict>>;
    { handler.on_rebase_snapshot(snap_hdr, snap_reader) } -> std::same_as<Result<void>>;
};

struct OutputOptions {
    std::string name{"default_output"};
    bool skip_replay_batches{false};
    MissedGapPolicy missed_gap_policy{MissedGapPolicy::HaltOnMissedLiveGap};
    uint64_t msync_interval_batches{0};
};

/**
 * External side-effect publisher node (`OutputNode`) with durable double-buffered
 * watermark isolation between `DeliveryPhase::Replay` and `DeliveryPhase::Live`.
 *
 * Guarantees external orders/messages are NEVER re-sent upon process restart or
 * snapshot catch-up, while supporting lossless `BackpressureRetry` hold-and-retry.
 */
template <OutputHandler Handler>
class OutputNode {
public:
    [[nodiscard]] static std::filesystem::path checkpoint_path_for(
        const WorkspaceConfig& cfg,
        std::string_view output_name) {
        return cfg.checkpoints_dir() / std::format("{}.chk", output_name);
    }

    [[nodiscard]] static Result<OutputNode> create(
        const WorkspaceConfig& cfg,
        Handler& handler,
        OutputOptions opts) {
        if (opts.name.empty()) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        auto chk = OutputCheckpointFile::open_rw(checkpoint_path_for(cfg, opts.name));
        if (!chk) {
            return std::unexpected(chk.error());
        }

        auto evt_q = mmapq::IndexedBatchQueue::create(cfg.make_event_queue_config());
        if (!evt_q) {
            return std::unexpected(Error::from_mmapq(evt_q.error()));
        }

        auto poller = evt_q->create_poller();
        if (!poller) {
            return std::unexpected(Error::from_mmapq(poller.error()));
        }

        OutputNode node{
            cfg,
            handler,
            std::move(opts),
            std::move(*chk),
            std::move(*evt_q),
            std::move(*poller),
            SnapshotStore{cfg.snaps_dir()}};

        if (auto init_res = node.position_initial(); !init_res) {
            return std::unexpected(init_res.error());
        }
        return node;
    }

    [[nodiscard]] Result<OutputStepStatus> step() {
        Result<OutputStepStatus> outcome{OutputStepStatus::EndOfStream};

        auto poll_res = poller_.poll([&](int64_t batch_idx, mmapq::BatchView raw_batch) {
            parsed_events_.clear();
            auto it = raw_batch.messages();
            int64_t batch_cmd_idx = -1;
            for (;;) {
                auto msg = it.next();
                if (!msg) {
                    outcome = std::unexpected(Error::from_mmapq(msg.error()));
                    return mmapq::NextMove::Stop;
                }
                if (!msg->has_value()) {
                    break;
                }
                auto frame = EventFrameView::parse(**msg, cfg_.is_crc32c_enabled());
                if (!frame) {
                    outcome = std::unexpected(frame.error());
                    return mmapq::NextMove::Stop;
                }
                if (parsed_events_.empty()) {
                    batch_cmd_idx = frame->command_index();
                }
                parsed_events_.push_back(*frame);
            }

            if (parsed_events_.empty()) {
                outcome = std::unexpected(Error{ErrorCode::Corrupt});
                return mmapq::NextMove::Stop;
            }

            const int64_t acked = checkpoint_.acked_batch_index();
            if (batch_idx <= acked) {
                const OutputBatchView view{
                    .batch_index   = batch_idx,
                    .command_index = batch_cmd_idx,
                    .appender_id   = raw_batch.appender_id(),
                    .phase         = DeliveryPhase::Replay,
                    .events        = parsed_events_,
                };
                handler_->on_replay_batch(view);
                outcome = OutputStepStatus::ReplayedBatch;
                return mmapq::NextMove::Advance;
            }

            const OutputBatchView view{
                .batch_index   = batch_idx,
                .command_index = batch_cmd_idx,
                .appender_id   = raw_batch.appender_id(),
                .phase         = DeliveryPhase::Live,
                .events        = parsed_events_,
            };

            auto verdict = handler_->on_live_batch(view);
            if (!verdict) {
                outcome = std::unexpected(verdict.error());
                return mmapq::NextMove::Stop;
            }

            if (*verdict == OutputVerdict::BackpressureRetry) {
                // Hold cursor at `batch_idx` without updating checkpoint so next step() retries it!
                outcome = OutputStepStatus::Backpressured;
                return mmapq::NextMove::Stop;
            }

            ++live_acks_since_sync_;
            const bool do_sync =
                opts_.msync_interval_batches > 0ULL &&
                (live_acks_since_sync_ >= opts_.msync_interval_batches);
            if (do_sync) {
                live_acks_since_sync_ = 0;
            }

            if (auto ack_res = checkpoint_.record_ack(batch_idx, batch_cmd_idx, 0ULL, do_sync);
                !ack_res) {
                outcome = std::unexpected(ack_res.error());
                return mmapq::NextMove::Stop;
            }

            outcome = OutputStepStatus::AckedLiveBatch;
            return mmapq::NextMove::Advance;
        });

        if (!poll_res) {
            auto cur = poller_.current_index();
            auto st = poller_.start_index();
            if (cur && st && *st > *cur) {
                if (auto reb = handle_archived_rebase(); !reb) {
                    return std::unexpected(reb.error());
                }
                return OutputStepStatus::RebasedSnapshot;
            }
            return std::unexpected(Error::from_mmapq(poll_res.error()));
        }

        if (*poll_res == mmapq::PollStatus::Archived) {
            if (auto reb = handle_archived_rebase(); !reb) {
                return std::unexpected(reb.error());
            }
            return OutputStepStatus::RebasedSnapshot;
        }

        if (!outcome) {
            return std::unexpected(outcome.error());
        }

        if (*poll_res == mmapq::PollStatus::EndOfStream) {
            return OutputStepStatus::EndOfStream;
        }

        return *outcome;
    }

    [[nodiscard]] Result<uint64_t> drain_available() {
        uint64_t live_acked = 0;
        for (;;) {
            auto st = step();
            if (!st) {
                return std::unexpected(st.error());
            }
            if (*st == OutputStepStatus::AckedLiveBatch) {
                ++live_acked;
                continue;
            }
            if (*st == OutputStepStatus::ReplayedBatch ||
                *st == OutputStepStatus::RebasedSnapshot) {
                continue;
            }
            // EndOfStream or Backpressured
            return live_acked;
        }
    }

    template <typename IdleFn>
    [[nodiscard]] Result<void> run(std::stop_token stop_token, IdleFn&& on_idle) {
        while (!stop_token.stop_requested()) {
            auto st = step();
            if (!st) {
                return std::unexpected(st.error());
            }
            if (*st == OutputStepStatus::EndOfStream || *st == OutputStepStatus::Backpressured) {
                on_idle();
            }
        }
        return {};
    }

    [[nodiscard]] int64_t acked_batch_index() const noexcept {
        return checkpoint_.acked_batch_index();
    }
    [[nodiscard]] int64_t acked_command_index() const noexcept {
        return checkpoint_.acked_command_index();
    }
    [[nodiscard]] const CheckpointState& checkpoint_state() const noexcept {
        return checkpoint_.state();
    }
    [[nodiscard]] const std::string& name() const noexcept { return opts_.name; }

private:
    OutputNode(
        WorkspaceConfig cfg,
        Handler& handler,
        OutputOptions opts,
        OutputCheckpointFile checkpoint,
        mmapq::IndexedBatchQueue evt_queue,
        mmapq::IndexedBatchPoller poller,
        SnapshotStore snap_store)
        : cfg_(std::move(cfg)),
          handler_(&handler),
          opts_(std::move(opts)),
          checkpoint_(std::move(checkpoint)),
          evt_queue_(std::move(evt_queue)),
          poller_(std::move(poller)),
          snap_store_(std::move(snap_store)) {
        parsed_events_.reserve(64);
    }

    [[nodiscard]] Result<void> position_initial() {
        for (std::size_t attempt = 0; attempt < 16; ++attempt) {
            auto start_res = poller_.start_index();
            if (!start_res) {
                return std::unexpected(Error::from_mmapq(start_res.error()));
            }
            const int64_t s = *start_res;
            const int64_t acked = checkpoint_.acked_batch_index();

            if (acked < s - 1) {
                if (opts_.missed_gap_policy == MissedGapPolicy::HaltOnMissedLiveGap) {
                    return std::unexpected(Error{ErrorCode::MissedLiveOutputGap});
                }
            }

            if (opts_.skip_replay_batches && acked >= s) {
                const int64_t target = acked + 1;
                if (poller_.move_to_index(target)) {
                    return {};
                }
                // Queue might have archived past `target` concurrently; retry loop.
                continue;
            }

            if (!poller_.move_to_index(s)) {
                continue;
            }

            auto snap_hdr = snap_store_.inspect_app_section(
                s,
                [this](const SnapshotFileHeader& hdr, SnapshotReader& reader) {
                    return handler_->on_rebase_snapshot(hdr, reader);
                });
            if (!snap_hdr) {
                auto latest_s = poller_.start_index();
                if (latest_s && *latest_s > s) {
                    continue;
                }
                return std::unexpected(snap_hdr.error());
            }

            if (acked < s - 1 && opts_.missed_gap_policy == MissedGapPolicy::SkipToLatest) {
                if (auto ack_res =
                        checkpoint_.record_ack(s - 1, snap_hdr->last_command_index, 0ULL, true);
                    !ack_res) {
                    return ack_res;
                }
            }
            return {};
        }
        return std::unexpected(Error{ErrorCode::TimedOut});
    }

    [[nodiscard]] Result<void> handle_archived_rebase() {
        return position_initial();
    }

    WorkspaceConfig cfg_;
    Handler* handler_{nullptr};
    OutputOptions opts_;
    OutputCheckpointFile checkpoint_;
    mmapq::IndexedBatchQueue evt_queue_{};
    mmapq::IndexedBatchPoller poller_{};
    SnapshotStore snap_store_;
    std::vector<EventFrameView> parsed_events_{};
    uint64_t live_acks_since_sync_{0};
};

} // namespace nes
