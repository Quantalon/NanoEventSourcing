#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <limits>
#include <optional>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "mmapq/archiver.hpp"
#include "mmapq/batch/archiver.hpp"
#include "mmapq/batch/poller.hpp"
#include "mmapq/batch/queue.hpp"
#include "mmapq/runtime.hpp"
#include "nes/application.hpp"
#include "nes/config.hpp"
#include "nes/detail/atomic_file.hpp"
#include "nes/detail/file_lock.hpp"
#include "nes/emitter.hpp"
#include "nes/error.hpp"
#include "nes/follower.hpp"
#include "nes/output.hpp"
#include "nes/snapshot.hpp"

namespace nes {

struct ArchiverOptions {
    int64_t snapshot_interval_batches{65536};
    std::size_t keep_snapshots{2};
    bool reclaim_disk_files{true};
    std::optional<std::filesystem::path> cold_archive_dir{};
    std::vector<std::string> pinned_output_names{};
    std::size_t startup_archivable_retries{50};
    std::chrono::milliseconds startup_retry_backoff{2};
};

struct ArchiveCycleReport {
    bool snapshot_saved{false};
    int64_t snapshot_batch_index{-1};
    bool event_queue_archived{false};
    int64_t archived_event_batch_index{-1};
    int64_t archived_command_index{-1};
    int reclaimed_event_files{0};
    int reclaimed_command_files{0};
    std::size_t gc_removed_snapshots{0};
};

/**
 * Single-instance coordinated Snapshotter & Dual-Queue Archiver (`SnapshotCoordinator`).
 *
 * Strictly enforces mmapq Chapter 6 Archiving Rules:
 * 1. Exclusively holds `<dir>/snapshotter.lock` (`O_CLOEXEC` + `flock`).
 * 2. Follows `EventQueue` deterministically; saves `snap_<N>.nes` atomically (`fsync` + `rename`)
 *    BEFORE ever calling `archive_up_to_index(N)`.
 * 3. Supports `pinned_output_names` consumer watermarks so critical external gateways (e.g. exchange
 *    order routers) are never undercut by archiving during brief disconnects.
 * 4. Safely copies marked files to optional `cold_archive_dir` using `link(2)` / `RENAME_NOREPLACE`
 *    (never silently overwriting existing archive copies) before `reclaim_files(marked)`.
 * 5. Synchronously archives & reclaims `CommandQueue` up to `snap_hdr.last_command_index + 1`.
 */
template <EventSourcedApp App>
class SnapshotCoordinator {
public:
    [[nodiscard]] static Result<SnapshotCoordinator> create(
        const WorkspaceConfig& cfg,
        App& app,
        ArchiverOptions opts = {}) {
        if (opts.snapshot_interval_batches <= 0) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        std::error_code ec;
        std::filesystem::create_directories(cfg.directory(), ec);
        if (ec) {
            return std::unexpected(Error::from_errno(ec.value()));
        }

        auto lock = detail::ExclusiveFileLock::try_acquire(
            cfg.snapshotter_lock_path(),
            ErrorCode::ArchiverBusy);
        if (!lock) {
            return std::unexpected(lock.error());
        }

        auto evt_q = mmapq::IndexedBatchQueue::create(cfg.make_event_queue_config());
        if (!evt_q) {
            return std::unexpected(Error::from_mmapq(evt_q.error()));
        }
        auto poller = evt_q->create_poller();
        if (!poller) {
            return std::unexpected(Error::from_mmapq(poller.error()));
        }

        auto evt_arch = mmapq::IndexedBatchArchiver::create(
            cfg.directory(),
            cfg.get_event_queue_name(),
            cfg.get_event_ring_size(),
            cfg.get_read_runtime());
        if (!evt_arch) {
            return std::unexpected(Error::from_mmapq(evt_arch.error()));
        }

        auto cmd_arch = mmapq::IndexedArchiver::create(
            cfg.directory(),
            cfg.get_command_queue_name(),
            cfg.get_command_ring_size(),
            cfg.get_read_runtime());
        if (!cmd_arch) {
            return std::unexpected(Error::from_mmapq(cmd_arch.error()));
        }

        SnapshotStore snap_store{cfg.snaps_dir()};
        (void)snap_store.gc(std::max<std::size_t>(opts.keep_snapshots, cfg.get_snapshot_keep_count()));

        detail::EngineState<App> state{cfg};
        state.reset(app);

        auto start_pos = detail::position_and_load_snapshot(app, state, *poller, snap_store);
        if (!start_pos) {
            return std::unexpected(start_pos.error());
        }

        return SnapshotCoordinator{
            cfg,
            app,
            std::move(opts),
            std::move(*lock),
            std::move(*evt_q),
            std::move(*poller),
            std::move(*evt_arch),
            std::move(*cmd_arch),
            std::move(snap_store),
            std::move(state),
            *start_pos};
    }

    /**
     * Advances event fold by one batch and automatically executes a snapshot + archive
     * cycle whenever `snapshot_interval_batches` batches have been folded since the last snapshot.
     */
    [[nodiscard]] Result<FollowerStepStatus> step(ArchiveCycleReport* out_report = nullptr) {
        if (out_report != nullptr) {
            *out_report = ArchiveCycleReport{};
        }
        auto st = detail::poll_event_batch_with_rebase(
            *app_,
            engine_state_,
            poller_,
            snap_store_,
            cfg_.is_crc32c_enabled());
        if (!st) {
            return std::unexpected(st.error());
        }

        if (*st == FollowerStepStatus::Advanced) {
            const int64_t current_n = engine_state_.next_batch_index;
            if (current_n - last_snapshot_batch_index_ >= opts_.snapshot_interval_batches) {
                auto rep = snapshot_and_archive_now();
                if (!rep) {
                    return std::unexpected(rep.error());
                }
                if (out_report != nullptr) {
                    *out_report = *rep;
                }
            }
        }
        return *st;
    }

    /**
     * Catches up to the end of `EventQueue`, triggering any scheduled periodic snapshots along the way.
     */
    [[nodiscard]] Result<uint64_t> catch_up() {
        uint64_t count = 0;
        for (;;) {
            auto st = step();
            if (!st) {
                return std::unexpected(st.error());
            }
            if (*st == FollowerStepStatus::Advanced) {
                ++count;
                continue;
            }
            if (*st == FollowerStepStatus::RebasedSnapshot) {
                continue;
            }
            return count;
        }
    }

    /**
     * Immediately writes durable `snap_<N>.nes` at `current_n = next_batch_index`,
     * archives `EventQueue` & `CommandQueue` (respecting any pinned output watermarks),
     * optionally backs up marked files to `cold_archive_dir`, reclaims unlinked queue files,
     * and garbage-collects superseded snapshots.
     */
    [[nodiscard]] Result<ArchiveCycleReport> snapshot_and_archive_now() {
        ArchiveCycleReport report{};
        const int64_t snap_n = engine_state_.next_batch_index;
        if (snap_n <= 0) {
            return report;
        }

        // 1. Save durable snapshot snap_<snap_n>.nes FIRST (Rule 2: Snapshot first, then archive).
        if (!snap_store_.exists(snap_n)) {
            auto snap_path = snap_store_.save(*app_, engine_state_, snap_n);
            if (!snap_path) {
                return std::unexpected(snap_path.error());
            }
            if (opts_.cold_archive_dir.has_value()) {
                const auto cold_snap =
                    *opts_.cold_archive_dir / "snaps" / snap_path->filename();
                if (auto cp = detail::hardlink_or_copy_noreplace(*snap_path, cold_snap); !cp) {
                    return std::unexpected(cp.error());
                }
            }
        }
        last_snapshot_batch_index_ = snap_n;
        report.snapshot_saved = true;
        report.snapshot_batch_index = snap_n;

        if (!cfg_.is_archivable()) {
            auto gc_cnt = snap_store_.gc(opts_.keep_snapshots);
            if (gc_cnt) {
                report.gc_removed_snapshots = *gc_cnt;
            }
            return report;
        }

        // 2. Verify EventQueue archiver readiness (CAND-60 bounded startup retry).
        auto evt_archivable = check_archivable_with_retry(evt_archiver_);
        if (!evt_archivable) {
            return std::unexpected(evt_archivable.error());
        }
        if (!*evt_archivable) {
            return report;
        }

        // 3. Apply optional consumer watermark gating (pinned_output_names).
        auto target_snap = resolve_safe_archive_snapshot(snap_n);
        if (!target_snap) {
            return std::unexpected(target_snap.error());
        }

        if (target_snap->has_value()) {
            const int64_t target_n = (*target_snap)->next_batch_index;
            const int64_t target_cmd = (*target_snap)->header.last_command_index;

            if (target_n > last_archived_event_index_) {
                if (auto ar = evt_archiver_.archive_up_to_index(target_n); !ar) {
                    return std::unexpected(Error::from_mmapq(ar.error()));
                }
                last_archived_event_index_ = target_n;
                report.event_queue_archived = true;
                report.archived_event_batch_index = target_n;

                if (opts_.reclaim_disk_files) {
                    auto rec_evt = backup_and_reclaim(
                        evt_archiver_,
                        cfg_.get_event_queue_name());
                    if (!rec_evt) {
                        return std::unexpected(rec_evt.error());
                    }
                    report.reclaimed_event_files = *rec_evt;
                }

                // 4. Coordinate CommandQueue archiving up to `target_cmd + 1`.
                if (target_cmd >= 0) {
                    auto cmd_archivable = cmd_archiver_.archivable();
                    if (cmd_archivable && *cmd_archivable) {
                        const int64_t cmd_bound = target_cmd + 1;
                        if (auto car = cmd_archiver_.archive_up_to_index(cmd_bound); !car) {
                            return std::unexpected(Error::from_mmapq(car.error()));
                        }
                        report.archived_command_index = cmd_bound;

                        if (opts_.reclaim_disk_files) {
                            auto rec_cmd = backup_and_reclaim(
                                cmd_archiver_,
                                cfg_.get_command_queue_name());
                            if (!rec_cmd) {
                                return std::unexpected(rec_cmd.error());
                            }
                            report.reclaimed_command_files = *rec_cmd;
                        }
                    }
                }
            }
        }

        // 5. Garbage-collect older snapshots while pinning >= last_archived_event_index_.
        auto gc_cnt = snap_store_.gc(opts_.keep_snapshots, last_archived_event_index_);
        if (!gc_cnt) {
            return std::unexpected(gc_cnt.error());
        }
        report.gc_removed_snapshots = *gc_cnt;
        return report;
    }

    template <typename IdleFn>
    [[nodiscard]] Result<void> run(std::stop_token stop_token, IdleFn&& on_idle) {
        while (!stop_token.stop_requested()) {
            auto st = step();
            if (!st) {
                return std::unexpected(st.error());
            }
            if (*st == FollowerStepStatus::EndOfStream) {
                on_idle();
            }
        }
        return {};
    }

    [[nodiscard]] int64_t next_batch_index() const noexcept {
        return engine_state_.next_batch_index;
    }
    [[nodiscard]] int64_t last_snapshot_batch_index() const noexcept {
        return last_snapshot_batch_index_;
    }
    [[nodiscard]] int64_t last_archived_event_index() const noexcept {
        return last_archived_event_index_;
    }
    [[nodiscard]] const typename App::State& state() const noexcept {
        return engine_state_.app_state;
    }

private:
    SnapshotCoordinator(
        WorkspaceConfig cfg,
        App& app,
        ArchiverOptions opts,
        detail::ExclusiveFileLock lock,
        mmapq::IndexedBatchQueue evt_queue,
        mmapq::IndexedBatchPoller poller,
        mmapq::IndexedBatchArchiver evt_archiver,
        mmapq::IndexedArchiver cmd_archiver,
        SnapshotStore snap_store,
        detail::EngineState<App> state,
        int64_t initial_batch_idx)
        : cfg_(std::move(cfg)),
          app_(&app),
          opts_(std::move(opts)),
          lock_(std::move(lock)),
          evt_queue_(std::move(evt_queue)),
          poller_(std::move(poller)),
          evt_archiver_(std::move(evt_archiver)),
          cmd_archiver_(std::move(cmd_archiver)),
          snap_store_(std::move(snap_store)),
          engine_state_(std::move(state)),
          last_snapshot_batch_index_(initial_batch_idx),
          last_archived_event_index_(initial_batch_idx) {}

    template <typename ArchiverT>
    [[nodiscard]] Result<bool> check_archivable_with_retry(ArchiverT& arch) {
        for (std::size_t i = 0; i <= opts_.startup_archivable_retries; ++i) {
            auto res = arch.archivable();
            if (res) {
                return *res;
            }
            const auto ec = res.error().code();
            if (ec == mmapq::ErrorCode::FileNotFound ||
                ec == mmapq::ErrorCode::NotReady ||
                ec == mmapq::ErrorCode::TimedOut) {
                if (i < opts_.startup_archivable_retries &&
                    opts_.startup_retry_backoff.count() > 0) {
                    std::this_thread::sleep_for(opts_.startup_retry_backoff);
                }
                continue;
            }
            return std::unexpected(Error::from_mmapq(res.error()));
        }
        return std::unexpected(Error{ErrorCode::NotReady});
    }

    [[nodiscard]] Result<std::optional<SnapshotInfo>> resolve_safe_archive_snapshot(
        int64_t candidate_n) const {
        int64_t max_allowed_n = candidate_n;
        for (const auto& out_name : opts_.pinned_output_names) {
            const auto chk_path = cfg_.checkpoints_dir() / (out_name + ".chk");
            auto chk = OutputCheckpointFile::open_ro(chk_path);
            if (!chk) {
                if (chk.error() == ErrorCode::FileNotFound) {
                    // Pinned output has not initialized its checkpoint yet; hold archiving at 0.
                    max_allowed_n = 0;
                    break;
                }
                return std::unexpected(chk.error());
            }
            // Output has acked up to `W`, so its next needed batch is `W + 1`.
            const int64_t out_next_needed = chk->acked_batch_index() + 1;
            max_allowed_n = std::min(max_allowed_n, out_next_needed);
        }

        if (max_allowed_n <= last_archived_event_index_) {
            return std::nullopt;
        }

        auto snaps = snap_store_.list_snapshots();
        if (!snaps) {
            return std::unexpected(snaps.error());
        }

        std::optional<SnapshotInfo> best{};
        for (const auto& info : *snaps) {
            if (info.next_batch_index <= max_allowed_n &&
                info.next_batch_index > last_archived_event_index_) {
                best = info;
            }
        }
        return best;
    }

    template <typename ArchiverT>
    [[nodiscard]] Result<int> backup_and_reclaim(
        ArchiverT& arch,
        std::string_view queue_subdir_name) {
        auto marked = arch.archivable_files();
        if (!marked) {
            return std::unexpected(Error::from_mmapq(marked.error()));
        }
        if (marked->empty()) {
            return 0;
        }

        if (opts_.cold_archive_dir.has_value()) {
            const auto dest_dir = *opts_.cold_archive_dir / queue_subdir_name;
            for (const auto& src_str : *marked) {
                const std::filesystem::path src_path{src_str};
                const auto dst_path = dest_dir / src_path.filename();
                if (auto cp = detail::hardlink_or_copy_noreplace(src_path, dst_path); !cp) {
                    return std::unexpected(cp.error());
                }
            }
        }

        auto unlinked = arch.reclaim_files(*marked);
        if (!unlinked) {
            return std::unexpected(Error::from_mmapq(unlinked.error()));
        }
        return *unlinked;
    }

    WorkspaceConfig cfg_;
    App* app_{nullptr};
    ArchiverOptions opts_;
    detail::ExclusiveFileLock lock_{};
    mmapq::IndexedBatchQueue evt_queue_{};
    mmapq::IndexedBatchPoller poller_{};
    mmapq::IndexedBatchArchiver evt_archiver_{};
    mmapq::IndexedArchiver cmd_archiver_{};
    SnapshotStore snap_store_;
    detail::EngineState<App> engine_state_{};
    int64_t last_snapshot_batch_index_{0};
    int64_t last_archived_event_index_{0};
};

} // namespace nes
