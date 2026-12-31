#pragma once

#include <cstddef>
#include <cstdint>
#include <stop_token>
#include <utility>

#include "mmapq/batch/poller.hpp"
#include "mmapq/batch/queue.hpp"
#include "mmapq/runtime.hpp"
#include "nes/application.hpp"
#include "nes/config.hpp"
#include "nes/emitter.hpp"
#include "nes/error.hpp"
#include "nes/snapshot.hpp"

namespace nes {

enum class FollowerStepStatus : uint8_t {
    Advanced        = 0,
    EndOfStream     = 1,
    RebasedSnapshot = 2,
};

namespace detail {

/**
 * Implements mmapq Archiving Rule 3 ("Position, then load") and the `rebuild-poll`
 * concurrent archive undercut re-check on a caller-owned `IndexedBatchPoller` + `EngineState<App>`.
 */
template <EventSourcedApp App>
[[nodiscard]] inline Result<int64_t> position_and_load_snapshot(
    App& app,
    EngineState<App>& state,
    mmapq::IndexedBatchPoller& poller,
    const SnapshotStore& snap_store,
    std::size_t max_attempts = 16) {
    for (std::size_t attempt = 0; attempt < max_attempts; ++attempt) {
        auto start_idx = poller.start_index();
        if (!start_idx) {
            return std::unexpected(Error::from_mmapq(start_idx.error()));
        }
        const int64_t s = *start_idx;
        if (!poller.move_to_index(s)) {
            // Another concurrent archive moved start_index past s; retry immediately.
            continue;
        }
        auto snap_res = snap_store.load(app, state, s);
        if (!snap_res) {
            // Re-check whether start_index moved again while loading snap_<s>.nes
            // (for example, old snapshot GC'd right after a second archive jump).
            auto latest_start = poller.start_index();
            if (latest_start && *latest_start > s) {
                continue;
            }
            return std::unexpected(snap_res.error());
        }
        return s;
    }
    return std::unexpected(Error{ErrorCode::TimedOut});
}

template <EventSourcedApp App>
[[nodiscard]] inline Result<FollowerStepStatus> poll_event_batch_with_rebase(
    App& app,
    EngineState<App>& state,
    mmapq::IndexedBatchPoller& poller,
    const SnapshotStore& snap_store,
    bool verify_crc,
    std::size_t max_rebase_retries = 8) {
    for (std::size_t attempt = 0; attempt <= max_rebase_retries; ++attempt) {
        Result<void> fold_result{};
        auto poll_res = poller.poll([&](int64_t batch_idx, mmapq::BatchView view) noexcept {
            fold_result = state.apply_committed_batch(app, batch_idx, view, verify_crc);
            return fold_result.has_value() ? mmapq::NextMove::Advance : mmapq::NextMove::Stop;
        });

        if (!poll_res) {
            // Concurrent archive undercut re-check (`rebuild-poll` race protection):
            // If start_index moved past current_index during a mapping timeout, rebase onto snapshot!
            auto cur = poller.current_index();
            auto st = poller.start_index();
            if (cur && st && *st > *cur) {
                if (auto reb = position_and_load_snapshot(app, state, poller, snap_store); !reb) {
                    return std::unexpected(reb.error());
                }
                return FollowerStepStatus::RebasedSnapshot;
            }
            return std::unexpected(Error::from_mmapq(poll_res.error()));
        }

        if (!fold_result) {
            auto cur = poller.current_index();
            auto st = poller.start_index();
            if (cur && st && *st > *cur) {
                if (auto reb = position_and_load_snapshot(app, state, poller, snap_store); !reb) {
                    return std::unexpected(reb.error());
                }
                return FollowerStepStatus::RebasedSnapshot;
            }
            return std::unexpected(fold_result.error());
        }

        switch (*poll_res) {
            case mmapq::PollStatus::Advanced:
                return FollowerStepStatus::Advanced;

            case mmapq::PollStatus::Archived: {
                if (auto reb = position_and_load_snapshot(app, state, poller, snap_store); !reb) {
                    return std::unexpected(reb.error());
                }
                return FollowerStepStatus::RebasedSnapshot;
            }

            case mmapq::PollStatus::EndOfStream: {
                auto cur = poller.current_index();
                auto st = poller.start_index();
                if (cur && st && *st > *cur) {
                    if (auto reb = position_and_load_snapshot(app, state, poller, snap_store);
                        !reb) {
                        return std::unexpected(reb.error());
                    }
                    return FollowerStepStatus::RebasedSnapshot;
                }
                return FollowerStepStatus::EndOfStream;
            }

            case mmapq::PollStatus::Stopped:
            case mmapq::PollStatus::Retreated:
                return FollowerStepStatus::EndOfStream;
        }
    }
    return std::unexpected(Error{ErrorCode::TimedOut});
}

template <EventSourcedApp App>
[[nodiscard]] inline Result<uint64_t> catch_up_to_end(
    App& app,
    EngineState<App>& state,
    mmapq::IndexedBatchPoller& poller,
    const SnapshotStore& snap_store,
    bool verify_crc) {
    uint64_t applied_batches = 0;
    for (;;) {
        auto step = poll_event_batch_with_rebase(app, state, poller, snap_store, verify_crc);
        if (!step) {
            return std::unexpected(step.error());
        }
        if (*step == FollowerStepStatus::Advanced) {
            ++applied_batches;
            continue;
        }
        if (*step == FollowerStepStatus::RebasedSnapshot) {
            continue;
        }
        return applied_batches;
    }
}

} // namespace detail

/**
 * Real-time read replica / projection follower over `EventQueue`.
 *
 * Automatically positions onto the latest durable snapshot (`snap_<S>.nes`) on startup
 * and seamlessly rebases onto newer snapshots if `EventQueue` archives past its cursor.
 */
template <EventSourcedApp App>
class EventFollower {
public:
    [[nodiscard]] static Result<EventFollower> create(const WorkspaceConfig& cfg, App& app) {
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

        return EventFollower{
            cfg,
            app,
            std::move(*evt_q),
            std::move(*poller),
            std::move(snap_store),
            std::move(state)};
    }

    [[nodiscard]] Result<FollowerStepStatus> step() {
        return detail::poll_event_batch_with_rebase(
            *app_,
            engine_state_,
            poller_,
            snap_store_,
            cfg_.is_crc32c_enabled());
    }

    [[nodiscard]] Result<uint64_t> catch_up() {
        return detail::catch_up_to_end(
            *app_,
            engine_state_,
            poller_,
            snap_store_,
            cfg_.is_crc32c_enabled());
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

    [[nodiscard]] Result<void> run(std::stop_token stop_token) {
        return run(stop_token, []() noexcept { mmapq::spin_hint(); });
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
    [[nodiscard]] uint64_t logical_time_ns() const noexcept {
        return engine_state_.clock.now_ns();
    }
    [[nodiscard]] uint64_t incarnation() const noexcept {
        return engine_state_.incarnation;
    }
    [[nodiscard]] const TimerHeap& timers() const noexcept {
        return engine_state_.timers;
    }
    [[nodiscard]] const SourceSequenceTracker<>& dedup_tracker() const noexcept {
        return engine_state_.dedup;
    }

    [[nodiscard]] const detail::EngineState<App>& engine_state() const noexcept {
        return engine_state_;
    }

private:
    EventFollower(
        WorkspaceConfig cfg,
        App& app,
        mmapq::IndexedBatchQueue evt_queue,
        mmapq::IndexedBatchPoller poller,
        SnapshotStore snap_store,
        detail::EngineState<App> state)
        : cfg_(std::move(cfg)),
          app_(&app),
          evt_queue_(std::move(evt_queue)),
          poller_(std::move(poller)),
          snap_store_(std::move(snap_store)),
          engine_state_(std::move(state)) {}

    WorkspaceConfig cfg_;
    App* app_{nullptr};
    mmapq::IndexedBatchQueue evt_queue_{};
    mmapq::IndexedBatchPoller poller_{};
    SnapshotStore snap_store_;
    detail::EngineState<App> engine_state_{};
};

} // namespace nes
