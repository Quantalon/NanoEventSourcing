#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <stop_token>
#include <thread>
#include <utility>

#include "mmapq/batch/appender.hpp"
#include "mmapq/batch/poller.hpp"
#include "mmapq/batch/queue.hpp"
#include "mmapq/poller.hpp"
#include "mmapq/queue.hpp"
#include "nes/application.hpp"
#include "nes/config.hpp"
#include "nes/detail/file_lock.hpp"
#include "nes/emitter.hpp"
#include "nes/error.hpp"
#include "nes/follower.hpp"
#include "nes/processor.hpp"
#include "nes/snapshot.hpp"
#include "nes/system_messages.hpp"

namespace nes {

/**
 * Hot-Standby replica node (`StandbyNode`) maintaining live folded in-memory state
 * from `EventQueue` and capable of sub-millisecond split-brain-free promotion to
 * `CommandProcessor<App>`.
 *
 * Promotion safety protocol:
 * 1. Probes `<dir>/leader.lock` via `flock(LOCK_EX | LOCK_NB)` (`O_CLOEXEC`).
 *    As long as the primary process exists in the kernel (even under `SIGSTOP`),
 *    `flock` returns `EWOULDBLOCK` and standby stays passive.
 * 2. Upon acquiring `flock`, double-checks `<dir>/leader.lease` `(pid, starttime)`
 *    against `/proc/<pid>/stat` to guard against manual lockfile deletion.
 * 3. Drains 100% of remaining committed batches from `EventQueue` into warm memory.
 * 4. Reclaims the dead leader's fixed `Appender ID`, cleans up any half-open batch
 *    without committing it, writes the new `leader.lease`, emits `SystemEvt::LeaderPromoted`,
 *    positions `CommandQueue` at `last_command_index + 1`, and transfers warm state
 *    directly into an active `CommandProcessor<App>`.
 */
template <EventSourcedApp App>
class StandbyNode {
public:
    [[nodiscard]] static Result<StandbyNode> create(const WorkspaceConfig& cfg, App& app) {
        std::error_code ec;
        std::filesystem::create_directories(cfg.directory(), ec);
        if (ec) {
            return std::unexpected(Error::from_errno(ec.value()));
        }

        auto evt_q = mmapq::IndexedBatchQueue::create(cfg.make_event_queue_config());
        if (!evt_q) {
            return std::unexpected(Error::from_mmapq(evt_q.error()));
        }
        auto poller = evt_q->create_poller();
        if (!poller) {
            return std::unexpected(Error::from_mmapq(poller.error()));
        }

        SnapshotStore snap_store{cfg.snaps_dir()};
        detail::EngineState<App> state{cfg};
        state.reset(app);

        if (auto pos = detail::position_and_load_snapshot(app, state, *poller, snap_store); !pos) {
            return std::unexpected(pos.error());
        }

        return StandbyNode{
            cfg,
            app,
            std::move(*evt_q),
            std::move(*poller),
            std::move(snap_store),
            std::move(state)};
    }

    [[nodiscard]] Result<FollowerStepStatus> sync_step() {
        if (promoted_) {
            return std::unexpected(Error{ErrorCode::Closed});
        }
        return detail::poll_event_batch_with_rebase(
            *app_,
            engine_state_,
            evt_poller_,
            snap_store_,
            cfg_.is_crc32c_enabled());
    }

    [[nodiscard]] Result<uint64_t> catch_up() {
        if (promoted_) {
            return std::unexpected(Error{ErrorCode::Closed});
        }
        return detail::catch_up_to_end(
            *app_,
            engine_state_,
            evt_poller_,
            snap_store_,
            cfg_.is_crc32c_enabled());
    }

    /**
     * Attempts non-blocking promotion to Active Leader.
     *
     * Returns:
     * - `Result<std::nullopt>` if current Leader is still alive (`LeaderLockBusy`);
     * - `Result<CommandProcessor<App>>` when promotion succeeds;
     * - `std::unexpected(Error)` if a fatal safety or I/O invariant fails.
     */
    [[nodiscard]] Result<std::optional<CommandProcessor<App>>> try_promote() {
        if (promoted_) {
            return std::unexpected(Error{ErrorCode::Closed});
        }

        // 1. Probe exclusive kernel leader lock
        auto lock = detail::ExclusiveFileLock::try_acquire(
            cfg_.leader_lock_path(),
            ErrorCode::LeaderLockBusy);
        if (!lock) {
            if (lock.error() == ErrorCode::LeaderLockBusy) {
                return std::nullopt;
            }
            return std::unexpected(lock.error());
        }

        // 2. Read prior lease & verify old PID is genuinely dead in /proc
        std::optional<LeaderLeaseRecord> prev_lease{};
        if (auto lease_res = read_leader_lease(cfg_.leader_lease_path()); lease_res) {
            prev_lease = *lease_res;
        }
        if (prev_lease.has_value()) {
            if (prev_lease->pid != static_cast<int64_t>(::getpid()) &&
                detail::is_proc_alive_with_starttime(
                    static_cast<pid_t>(prev_lease->pid),
                    prev_lease->starttime_ticks)) {
                return std::unexpected(Error{ErrorCode::LiveLeaderDetected});
            }
        }

        // 3. Drain 100% of remaining committed tail batches from EventQueue
        if (auto tail = detail::catch_up_to_end(
                *app_,
                engine_state_,
                evt_poller_,
                snap_store_,
                cfg_.is_crc32c_enabled());
            !tail) {
            return std::unexpected(tail.error());
        }

        // 4. Reclaim orphaned fixed leader appender ID & acquire batch appender
        auto evt_app = detail::acquire_leader_event_appender(cfg_, evt_queue_, prev_lease, true);
        if (!evt_app) {
            return std::unexpected(evt_app.error());
        }

        // 5. Advance incarnation & persist new leader.lease
        const uint64_t prev_inc =
            prev_lease.has_value()
                ? std::max(engine_state_.incarnation, prev_lease->incarnation)
                : engine_state_.incarnation;
        const uint64_t new_inc = prev_inc + 1ULL;
        engine_state_.incarnation = new_inc;

        auto lease = write_leader_lease(
            cfg_.leader_lease_path(),
            new_inc,
            engine_state_.last_command_index,
            cfg_.get_leader_appender_id());
        if (!lease) {
            return std::unexpected(lease.error());
        }

        // 6. Emit SystemEvt::LeaderPromoted transaction batch anchoring the epoch transition
        {
            auto promo_batch = evt_app->start_batch();
            if (!promo_batch) {
                return std::unexpected(Error::from_mmapq(promo_batch.error()));
            }
            bool mutated = false;
            EventEmitter<App> emitter{
                *app_,
                engine_state_,
                *promo_batch,
                engine_state_.next_batch_index,
                engine_state_.last_command_index, // preserves monotonic command_index invariant
                0U,
                0ULL,
                cfg_.is_crc32c_enabled(),
                mutated};
            const LeaderEpochInfo epoch_info{
                .incarnation            = new_inc,
                .resumed_from_cmd_index = engine_state_.last_command_index,
                .promoted_time_ns       = engine_state_.clock.now_ns(),
            };
            if (auto er = emitter.emit_system(epoch_info); !er) {
                return std::unexpected(er.error());
            }
            emitter.mark_end_of_batch();
            auto committed_bidx = promo_batch->commit();
            if (!committed_bidx) {
                return std::unexpected(Error::from_mmapq(committed_bidx.error()));
            }
            engine_state_.next_batch_index = *committed_bidx + 1;
        }

        // 7. Open CommandQueue poller positioned right after last committed command
        auto cmd_q = mmapq::IndexedQueue::create(cfg_.make_command_queue_config());
        if (!cmd_q) {
            return std::unexpected(Error::from_mmapq(cmd_q.error()));
        }
        auto cmd_poller = cmd_q->create_poller();
        if (!cmd_poller) {
            return std::unexpected(Error::from_mmapq(cmd_poller.error()));
        }
        if (auto pos_cmd = CommandProcessor<App>::position_command_poller(
                *cmd_poller,
                engine_state_.last_command_index + 1);
            !pos_cmd) {
            return std::unexpected(pos_cmd.error());
        }

        evt_poller_.close();
        promoted_ = true;

        return std::optional<CommandProcessor<App>>{CommandProcessor<App>{
            cfg_,
            *app_,
            std::move(*lock),
            *lease,
            std::move(*cmd_q),
            std::move(*cmd_poller),
            std::move(evt_queue_),
            std::move(*evt_app),
            std::move(snap_store_),
            std::move(engine_state_)}};
    }

    /**
     * Continuously follows `EventQueue` and probes leader lock every `probe_interval`
     * until either promoted to `CommandProcessor<App>` or `stop_token` is cancelled.
     */
    [[nodiscard]] Result<std::optional<CommandProcessor<App>>> follow_until_promoted(
        std::stop_token stop_token,
        std::chrono::nanoseconds probe_interval = std::chrono::milliseconds{1}) {
        auto next_probe = std::chrono::steady_clock::now();
        while (!stop_token.stop_requested()) {
            auto st = sync_step();
            if (!st) {
                return std::unexpected(st.error());
            }
            const auto now = std::chrono::steady_clock::now();
            if (now >= next_probe || *st == FollowerStepStatus::EndOfStream) {
                if (now >= next_probe) {
                    next_probe = now + probe_interval;
                    auto promoted = try_promote();
                    if (!promoted) {
                        return std::unexpected(promoted.error());
                    }
                    if (promoted->has_value()) {
                        return std::move(*promoted);
                    }
                }
                if (*st == FollowerStepStatus::EndOfStream) {
                    std::this_thread::sleep_for(std::chrono::microseconds{50});
                }
            }
        }
        return std::nullopt;
    }

    [[nodiscard]] const typename App::State& state() const noexcept {
        return engine_state_.app_state;
    }
    [[nodiscard]] uint64_t state_digest() const noexcept {
        return app_->state_digest(engine_state_.app_state);
    }
    [[nodiscard]] uint64_t full_digest() const noexcept {
        return engine_state_.full_digest(*app_);
    }
    [[nodiscard]] int64_t next_batch_index() const noexcept {
        return engine_state_.next_batch_index;
    }
    [[nodiscard]] int64_t last_command_index() const noexcept {
        return engine_state_.last_command_index;
    }
    [[nodiscard]] bool is_promoted() const noexcept { return promoted_; }

private:
    StandbyNode(
        WorkspaceConfig cfg,
        App& app,
        mmapq::IndexedBatchQueue evt_queue,
        mmapq::IndexedBatchPoller evt_poller,
        SnapshotStore snap_store,
        detail::EngineState<App> state)
        : cfg_(std::move(cfg)),
          app_(&app),
          evt_queue_(std::move(evt_queue)),
          evt_poller_(std::move(evt_poller)),
          snap_store_(std::move(snap_store)),
          engine_state_(std::move(state)) {}

    WorkspaceConfig cfg_;
    App* app_{nullptr};
    mmapq::IndexedBatchQueue evt_queue_{};
    mmapq::IndexedBatchPoller evt_poller_{};
    SnapshotStore snap_store_;
    detail::EngineState<App> engine_state_{};
    bool promoted_{false};
};

} // namespace nes
