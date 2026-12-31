#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <optional>
#include <stop_token>
#include <utility>

#include "mmapq/admin.hpp"
#include "mmapq/batch/appender.hpp"
#include "mmapq/batch/poller.hpp"
#include "mmapq/batch/queue.hpp"
#include "mmapq/poller.hpp"
#include "mmapq/queue.hpp"
#include "mmapq/runtime.hpp"
#include "nes/application.hpp"
#include "nes/config.hpp"
#include "nes/detail/atomic_file.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/detail/file_lock.hpp"
#include "nes/emitter.hpp"
#include "nes/error.hpp"
#include "nes/follower.hpp"
#include "nes/snapshot.hpp"
#include "nes/system_messages.hpp"
#include "nes/timer.hpp"
#include "nes/wire.hpp"

namespace nes {

/**
 * Persisted leader lease record (`<dir>/leader.lease`, 56 bytes) pairing with
 * the kernel-enforced `<dir>/leader.lock` (`O_CLOEXEC` + `flock`) to provide
 * dual-layer split-brain protection via `/proc/<pid>/stat` `starttime`.
 */
struct alignas(8) LeaderLeaseRecord {
    static constexpr uint32_t kMagic   = 0x534C'4C4EU; // 'NLLS'
    static constexpr uint32_t kVersion = 1U;

    uint32_t magic{kMagic};
    uint32_t version{kVersion};
    int64_t  pid{0};
    uint64_t starttime_ticks{0};
    uint64_t incarnation{1};
    uint64_t acquired_time_ns{0};
    int64_t  resumed_from_cmd_index{-1};
    uint8_t  appender_id{0};
    uint8_t  reserved_pad[3]{0, 0, 0};
    uint32_t crc32c{0};

    [[nodiscard]] uint32_t compute_crc() const noexcept {
        return detail::crc32c(this, offsetof(LeaderLeaseRecord, crc32c));
    }
};
static_assert(sizeof(LeaderLeaseRecord) == 56);
static_assert(std::has_unique_object_representations_v<LeaderLeaseRecord>);

[[nodiscard]] inline Result<std::optional<LeaderLeaseRecord>> read_leader_lease(
    const std::filesystem::path& lease_path) {
    auto raw = detail::read_entire_file(lease_path);
    if (!raw) {
        if (raw.error() == ErrorCode::FileNotFound) {
            return std::nullopt;
        }
        return std::unexpected(raw.error());
    }
    if (raw->size() != sizeof(LeaderLeaseRecord)) {
        return std::unexpected(Error{ErrorCode::Corrupt});
    }
    LeaderLeaseRecord rec{};
    std::memcpy(&rec, raw->data(), sizeof(LeaderLeaseRecord));
    if (rec.magic != LeaderLeaseRecord::kMagic || rec.version != LeaderLeaseRecord::kVersion) {
        return std::unexpected(Error{ErrorCode::Corrupt});
    }
    if (rec.compute_crc() != rec.crc32c) {
        return std::unexpected(Error{ErrorCode::CrcMismatch});
    }
    return rec;
}

[[nodiscard]] inline Result<LeaderLeaseRecord> write_leader_lease(
    const std::filesystem::path& lease_path,
    uint64_t incarnation,
    int64_t resumed_from_cmd_index,
    uint8_t appender_id) {
    auto proc_id = detail::current_proc_identity();
    if (!proc_id) {
        return std::unexpected(proc_id.error());
    }
    LeaderLeaseRecord rec{};
    rec.pid = static_cast<int64_t>(proc_id->pid);
    rec.starttime_ticks = proc_id->starttime_ticks;
    rec.incarnation = incarnation;
    rec.acquired_time_ns = realtime_wall_clock_ns();
    rec.resumed_from_cmd_index = resumed_from_cmd_index;
    rec.appender_id = appender_id;
    rec.crc32c = rec.compute_crc();

    if (auto w = detail::write_file_atomic(lease_path, &rec, sizeof(rec)); !w) {
        return std::unexpected(w.error());
    }
    return rec;
}

namespace detail {

/**
 * Safely acquires `EventQueue` `IndexedBatchAppender` with fixed `appender_id` ONLY AFTER
 * the caller holds `flock(leader.lock)` and has verified any prior `leader.lease` PID is dead.
 */
[[nodiscard]] inline Result<mmapq::IndexedBatchAppender> acquire_leader_event_appender(
    const WorkspaceConfig& cfg,
    mmapq::IndexedBatchQueue& evt_queue,
    const std::optional<LeaderLeaseRecord>& prev_lease,
    bool allow_dead_id_reclaim = true) {
    if (prev_lease.has_value()) {
        if (prev_lease->pid != static_cast<int64_t>(::getpid()) &&
            is_proc_alive_with_starttime(
                static_cast<pid_t>(prev_lease->pid),
                prev_lease->starttime_ticks)) {
            return std::unexpected(Error{ErrorCode::LiveLeaderDetected});
        }
    }

    const uint8_t target_id = cfg.get_leader_appender_id();
    auto app = evt_queue.create_appender_with_id(target_id);
    if (!app && app.error() == mmapq::ErrorCode::IdConflict && allow_dead_id_reclaim) {
        // Kernel flock + /proc starttime check above proved the previous leader process is dead.
        auto rel = mmapq::admin::release_dead_appender_id(
            cfg.directory(),
            cfg.get_event_queue_name(),
            target_id);
        if (!rel && !rel.error().bit_cleared) {
            return std::unexpected(Error::from_admin(rel.error().error));
        }
        app = evt_queue.create_appender_with_id(target_id);
    }
    if (!app) {
        return std::unexpected(Error::from_mmapq(app.error()));
    }

    // Clear any crash-orphaned open batch notification WITHOUT committing uncommitted data.
    (void)app->join_completed_open_batch();
    return std::move(*app);
}

} // namespace detail

enum class EngineHealth : uint8_t {
    Healthy      = 0,
    NeedsRebuild = 1,
};

enum class ProcessorStepStatus : uint8_t {
    ProcessedCommand = 0,
    Idle             = 1,
};

template <EventSourcedApp App>
class StandbyNode;

/**
 * Single-writer deterministic Event Sourcing execution engine (`Leader`).
 *
 * Enforces all five core invariants:
 * 1. 1-Command-to-1-Batch atomic causality (never commits empty batches; auto-emits system events).
 * 2. Pure event-fold state mutation (`const State&` passed to command & timer handlers).
 * 3. Dirty-batch self-healing (`EngineHealth::NeedsRebuild` + `recover_from_committed()`).
 * 4. Kernel-backed single-leader lock (`O_CLOEXEC` `flock` + `/proc` `starttime` verification).
 * 5. Events-first startup recovery followed by exact `CommandQueue` cursor positioning.
 */
template <EventSourcedApp App>
class CommandProcessor {
public:
    CommandProcessor(const CommandProcessor&) = delete;
    CommandProcessor& operator=(const CommandProcessor&) = delete;

    CommandProcessor(CommandProcessor&&) noexcept = default;
    CommandProcessor& operator=(CommandProcessor&& other) noexcept {
        if (this != &other) {
            close();
            cfg_ = std::move(other.cfg_);
            app_ = std::exchange(other.app_, nullptr);
            leader_lock_ = std::move(other.leader_lock_);
            lease_ = other.lease_;
            cmd_queue_ = std::move(other.cmd_queue_);
            cmd_poller_ = std::move(other.cmd_poller_);
            evt_queue_ = std::move(other.evt_queue_);
            evt_appender_ = std::move(other.evt_appender_);
            snap_store_ = std::move(other.snap_store_);
            engine_state_ = std::move(other.engine_state_);
            health_ = other.health_;
            processed_commands_ = other.processed_commands_;
        }
        return *this;
    }

    ~CommandProcessor() { close(); }

    void close() noexcept {
        if (leader_lock_.is_locked()) {
            evt_appender_.close();
            evt_queue_.close();
            cmd_poller_.close();
            cmd_queue_.close();
            if (leader_lock_.owner_pid() == ::getpid()) {
                std::error_code ec;
                std::filesystem::remove(cfg_.leader_lease_path(), ec);
            }
            leader_lock_.release();
        }
    }

    [[nodiscard]] static Result<CommandProcessor> create(
        const WorkspaceConfig& cfg,
        App& app,
        bool allow_dead_id_reclaim = true) {
        std::error_code ec;
        std::filesystem::create_directories(cfg.directory(), ec);
        if (ec) {
            return std::unexpected(Error::from_errno(ec.value()));
        }

        // 1. Acquire exclusive kernel leader lock (O_CLOEXEC + flock)
        auto lock = detail::ExclusiveFileLock::try_acquire(
            cfg.leader_lock_path(),
            ErrorCode::LeaderLockBusy);
        if (!lock) {
            return std::unexpected(lock.error());
        }

        std::optional<LeaderLeaseRecord> prev_lease{};
        if (auto lease_res = read_leader_lease(cfg.leader_lease_path()); lease_res) {
            prev_lease = *lease_res;
        }

        auto cmd_q = mmapq::IndexedQueue::create(cfg.make_command_queue_config());
        if (!cmd_q) {
            return std::unexpected(Error::from_mmapq(cmd_q.error()));
        }
        auto evt_q = mmapq::IndexedBatchQueue::create(cfg.make_event_queue_config());
        if (!evt_q) {
            return std::unexpected(Error::from_mmapq(evt_q.error()));
        }

        // 2. Events First: position onto latest snapshot & replay all committed event batches
        SnapshotStore snap_store{cfg.snaps_dir()};
        detail::EngineState<App> state{cfg};
        state.reset(app);

        {
            auto evt_poller = evt_q->create_poller();
            if (!evt_poller) {
                return std::unexpected(Error::from_mmapq(evt_poller.error()));
            }
            if (auto pos = detail::position_and_load_snapshot(app, state, *evt_poller, snap_store);
                !pos) {
                return std::unexpected(pos.error());
            }
            if (auto caught = detail::catch_up_to_end(
                    app,
                    state,
                    *evt_poller,
                    snap_store,
                    cfg.is_crc32c_enabled());
                !caught) {
                return std::unexpected(caught.error());
            }
        }

        // 3. Acquire EventQueue dedicated leader appender & write lease
        auto evt_app = detail::acquire_leader_event_appender(
            cfg,
            *evt_q,
            prev_lease,
            allow_dead_id_reclaim);
        if (!evt_app) {
            return std::unexpected(evt_app.error());
        }

        const uint64_t next_inc =
            prev_lease.has_value()
                ? std::max(state.incarnation, prev_lease->incarnation) + 1ULL
                : std::max<uint64_t>(1ULL, state.incarnation);
        state.incarnation = next_inc;

        auto lease = write_leader_lease(
            cfg.leader_lease_path(),
            next_inc,
            state.last_command_index,
            cfg.get_leader_appender_id());
        if (!lease) {
            return std::unexpected(lease.error());
        }

        // 4. Position CommandQueue cursor at `last_command_index + 1`
        auto cmd_poller = cmd_q->create_poller();
        if (!cmd_poller) {
            return std::unexpected(Error::from_mmapq(cmd_poller.error()));
        }
        if (auto pos_cmd = position_command_poller(*cmd_poller, state.last_command_index + 1);
            !pos_cmd) {
            return std::unexpected(pos_cmd.error());
        }

        return CommandProcessor{
            cfg,
            app,
            std::move(*lock),
            *lease,
            std::move(*cmd_q),
            std::move(*cmd_poller),
            std::move(*evt_q),
            std::move(*evt_app),
            std::move(snap_store),
            std::move(state)};
    }

    /**
     * Processes at most one command from `CommandQueue` and atomically publishes
     * exactly one corresponding batch to `EventQueue`.
     *
     * Refuses execution with `ErrorCode::EngineNeedsRebuild` if a previous batch failed
     * mid-flight after mutating in-memory state; call `recover_from_committed()` to heal.
     */
    [[nodiscard]] Result<ProcessorStepStatus> step() {
        if (health_ != EngineHealth::Healthy) {
            return std::unexpected(Error{ErrorCode::EngineNeedsRebuild});
        }

        Result<void> step_error{};
        auto poll_res = cmd_poller_.poll(
            [&](int64_t cmd_idx, uint8_t cmd_aid, mmapq::PayloadView raw_cmd) noexcept {
                step_error = process_single_raw_command(cmd_idx, cmd_aid, raw_cmd);
                return step_error.has_value() ? mmapq::NextMove::Advance : mmapq::NextMove::Stop;
            });

        if (!poll_res) {
            return std::unexpected(Error::from_mmapq(poll_res.error()));
        }
        if (!step_error) {
            return std::unexpected(step_error.error());
        }
        if (*poll_res == mmapq::PollStatus::Advanced) {
            ++processed_commands_;
            return ProcessorStepStatus::ProcessedCommand;
        }
        if (*poll_res == mmapq::PollStatus::Archived) {
            return std::unexpected(Error{ErrorCode::CommandLogTruncated});
        }
        return ProcessorStepStatus::Idle;
    }

    /**
     * Rebuilds all in-memory state (`App::State`, `DeterministicClock`, `SourceSequenceTracker`,
     * `TimerHeap`) strictly from the latest durable snapshot + committed `EventQueue` batches,
     * repositions `CommandQueue` poller, and restores `EngineHealth::Healthy`.
     */
    [[nodiscard]] Result<void> recover_from_committed() {
        auto evt_poller = evt_queue_.create_poller();
        if (!evt_poller) {
            return std::unexpected(Error::from_mmapq(evt_poller.error()));
        }

        detail::EngineState<App> clean_state{cfg_};
        clean_state.reset(*app_);

        if (auto pos =
                detail::position_and_load_snapshot(*app_, clean_state, *evt_poller, snap_store_);
            !pos) {
            return std::unexpected(pos.error());
        }
        if (auto caught = detail::catch_up_to_end(
                *app_,
                clean_state,
                *evt_poller,
                snap_store_,
                cfg_.is_crc32c_enabled());
            !caught) {
            return std::unexpected(caught.error());
        }

        clean_state.incarnation = std::max(clean_state.incarnation, lease_.incarnation);
        if (auto pos_cmd = position_command_poller(cmd_poller_, clean_state.last_command_index + 1);
            !pos_cmd) {
            return pos_cmd;
        }

        engine_state_ = std::move(clean_state);
        health_ = EngineHealth::Healthy;
        return {};
    }

    /**
     * Convenience run loop with optional idle hook (e.g., embedded `TimeDriver` pulse check
     * or `mmapq::spin_hint()`). Automatically invokes `recover_from_committed()` on
     * retryable mid-batch timeouts if `auto_heal_on_retryable_error` is true.
     */
    template <typename IdleFn>
    [[nodiscard]] Result<void> run(
        std::stop_token stop_token,
        IdleFn&& on_idle,
        bool auto_heal_on_retryable_error = true) {
        while (!stop_token.stop_requested()) {
            auto st = step();
            if (!st) {
                if (auto_heal_on_retryable_error &&
                    health_ == EngineHealth::NeedsRebuild &&
                    st.error().is_retryable()) {
                    if (auto healed = recover_from_committed(); !healed) {
                        return healed;
                    }
                    continue;
                }
                return std::unexpected(st.error());
            }
            if (*st == ProcessorStepStatus::Idle) {
                on_idle();
            }
        }
        return {};
    }

    [[nodiscard]] Result<void> run(std::stop_token stop_token) {
        return run(stop_token, []() noexcept { mmapq::spin_hint(); });
    }

    /**
     * Drives an embedded `TimeDriver` during idle periods using the processor's exact
     * next timer deadline.
     */
    [[nodiscard]] Result<bool> drive_time(TimeDriver& driver, uint64_t wall_clock_ns) noexcept {
        return driver.poll_once(wall_clock_ns, engine_state_.timers.next_deadline_ns());
    }

    [[nodiscard]] EngineHealth health() const noexcept { return health_; }
    [[nodiscard]] const typename App::State& state() const noexcept {
        return engine_state_.app_state;
    }
    [[nodiscard]] uint64_t state_digest() const noexcept {
        return app_->state_digest(engine_state_.app_state);
    }
    [[nodiscard]] uint64_t full_digest() const noexcept {
        return engine_state_.full_digest(*app_);
    }
    [[nodiscard]] int64_t last_command_index() const noexcept {
        return engine_state_.last_command_index;
    }
    [[nodiscard]] int64_t next_batch_index() const noexcept {
        return engine_state_.next_batch_index;
    }
    [[nodiscard]] uint64_t logical_time_ns() const noexcept {
        return engine_state_.clock.now_ns();
    }
    [[nodiscard]] uint64_t incarnation() const noexcept { return engine_state_.incarnation; }
    [[nodiscard]] uint64_t processed_commands() const noexcept { return processed_commands_; }
    [[nodiscard]] const LeaderLeaseRecord& lease() const noexcept { return lease_; }
    [[nodiscard]] const TimerHeap& timers() const noexcept { return engine_state_.timers; }
    [[nodiscard]] const SourceSequenceTracker<>& dedup_tracker() const noexcept {
        return engine_state_.dedup;
    }

private:
    friend class StandbyNode<App>;

    CommandProcessor(
        WorkspaceConfig cfg,
        App& app,
        detail::ExclusiveFileLock leader_lock,
        LeaderLeaseRecord lease,
        mmapq::IndexedQueue cmd_queue,
        mmapq::IndexedPoller cmd_poller,
        mmapq::IndexedBatchQueue evt_queue,
        mmapq::IndexedBatchAppender evt_appender,
        SnapshotStore snap_store,
        detail::EngineState<App> state)
        : cfg_(std::move(cfg)),
          app_(&app),
          leader_lock_(std::move(leader_lock)),
          lease_(lease),
          cmd_queue_(std::move(cmd_queue)),
          cmd_poller_(std::move(cmd_poller)),
          evt_queue_(std::move(evt_queue)),
          evt_appender_(std::move(evt_appender)),
          snap_store_(std::move(snap_store)),
          engine_state_(std::move(state)) {}

    [[nodiscard]] static Result<void> position_command_poller(
        mmapq::IndexedPoller& cmd_poller,
        int64_t next_cmd_idx) noexcept {
        if (cmd_poller.move_to_index(next_cmd_idx)) {
            return {};
        }
        auto start_idx = cmd_poller.start_index();
        if (start_idx && next_cmd_idx < *start_idx) {
            return std::unexpected(Error{ErrorCode::CommandLogTruncated});
        }
        return std::unexpected(Error{ErrorCode::CommandLogTruncated});
    }

    [[nodiscard]] Result<void> process_single_raw_command(
        int64_t cmd_idx,
        uint8_t cmd_aid,
        mmapq::PayloadView raw_cmd) noexcept {
        auto batch = evt_appender_.start_batch();
        if (!batch) {
            return std::unexpected(Error::from_mmapq(batch.error()));
        }

        bool batch_mutated_state = false;
        const int64_t target_batch_idx = engine_state_.next_batch_index;

        auto mark_dirty_on_failure = [&]() noexcept {
            if (batch_mutated_state) {
                health_ = EngineHealth::NeedsRebuild;
            }
        };

        // 1. Validate CommandHeader & optional CRC32C BEFORE trusting ingress_time_ns or seq.
        auto parsed_cmd = CommandFrameView::parse(raw_cmd, cfg_.is_crc32c_enabled());
        if (!parsed_cmd) {
            EventEmitter<App> malformed_emitter{
                *app_,
                engine_state_,
                *batch,
                target_batch_idx,
                cmd_idx,
                0U,
                0ULL,
                cfg_.is_crc32c_enabled(),
                batch_mutated_state};
            if (auto r = malformed_emitter.emit_system(
                    CommandMalformedPayload{static_cast<int32_t>(parsed_cmd.error().code())});
                !r) {
                mark_dirty_on_failure();
                return r;
            }
            return commit_prepared_batch(*batch, malformed_emitter, batch_mutated_state);
        }

        const CommandHeader& cmd_hdr = parsed_cmd->header();
        EventEmitter<App> emitter{
            *app_,
            engine_state_,
            *batch,
            target_batch_idx,
            cmd_idx,
            cmd_hdr.source_id,
            cmd_hdr.source_seq,
            cfg_.is_crc32c_enabled(),
            batch_mutated_state};

        // 2. Source sequence idempotency / gap check.
        auto seq_check = engine_state_.dedup.check(
            cmd_hdr.source_id,
            cmd_hdr.source_seq,
            cfg_.get_sequence_policy());
        if (!seq_check) {
            return std::unexpected(seq_check.error());
        }
        if (seq_check->verdict == SequenceVerdict::Duplicate) {
            if (auto r = emitter.emit_system(
                    CommandDeduplicatedPayload{seq_check->reference_seq});
                !r) {
                mark_dirty_on_failure();
                return r;
            }
            return commit_prepared_batch(*batch, emitter, batch_mutated_state);
        }
        if (seq_check->verdict == SequenceVerdict::Gap) {
            if (auto r = emitter.emit_system(
                    CommandSequenceGapPayload{seq_check->reference_seq});
                !r) {
                mark_dirty_on_failure();
                return r;
            }
            return commit_prepared_batch(*batch, emitter, batch_mutated_state);
        }

        // 3. Advance deterministic logical clock & fire expired timers up to logical now.
        uint64_t target_time_ns = cmd_hdr.ingress_time_ns;
        if (cmd_hdr.msg_type == SystemCmd::AdvanceTime) {
            auto adv = parsed_cmd->read_unaligned<AdvanceTimeCmd>();
            if (!adv) {
                if (auto r = emitter.emit_system(
                        CommandMalformedPayload{static_cast<int32_t>(adv.error().code())});
                    !r) {
                    mark_dirty_on_failure();
                    return r;
                }
                return commit_prepared_batch(*batch, emitter, batch_mutated_state);
            }
            target_time_ns = std::max(target_time_ns, adv->target_time_ns);
        }

        const uint64_t prev_clock_ns = engine_state_.clock.now_ns();
        const uint64_t command_decision_time_ns = std::max(prev_clock_ns, target_time_ns);
        if (command_decision_time_ns > prev_clock_ns) {
            batch_mutated_state = true;
        }

        if (auto tr =
                fire_due_timers(cmd_idx, prev_clock_ns, command_decision_time_ns, emitter);
            !tr) {
            mark_dirty_on_failure();
            return tr;
        }
        if (engine_state_.clock.now_ns() < command_decision_time_ns) {
            batch_mutated_state = true;
            engine_state_.clock.apply_event_time(command_decision_time_ns);
        }

        // 4. Execute command body (or finalize AdvanceTime system pulse).
        if (cmd_hdr.msg_type == SystemCmd::AdvanceTime) {
            if (emitter.emitted_count() == 0U ||
                emitter.last_emitted_time_ns() < command_decision_time_ns) {
                if (auto r = emitter.emit_system(CommandNoOpPayload{
                        static_cast<uint32_t>(NoOpReason::TimePulseNoExpiredTimers)});
                    !r) {
                    mark_dirty_on_failure();
                    return r;
                }
            }
            return commit_prepared_batch(*batch, emitter, batch_mutated_state);
        }

        if (parsed_cmd->is_system()) {
            if (auto r = emitter.emit_system(
                    CommandMalformedPayload{static_cast<int32_t>(ErrorCode::InvalidArgument)});
                !r) {
                mark_dirty_on_failure();
                return r;
            }
            return commit_prepared_batch(*batch, emitter, batch_mutated_state);
        }

        const CommandContext cmd_ctx{
            .command_index   = cmd_idx,
            .appender_id     = cmd_aid,
            .source_id       = cmd_hdr.source_id,
            .source_seq      = cmd_hdr.source_seq,
            .ingress_time_ns = cmd_hdr.ingress_time_ns,
            .logical_time_ns = engine_state_.clock.now_ns(),
        };

        const typename App::State& const_state = engine_state_.app_state;
        if (auto app_res = app_->process_command(const_state, cmd_ctx, *parsed_cmd, emitter);
            !app_res) {
            mark_dirty_on_failure();
            return app_res;
        }

        // 5. Enforce 1-Command-to-1-Batch non-empty batch & exact logical timestamp persistence.
        if (emitter.emitted_count() == 0U ||
            emitter.last_emitted_time_ns() < command_decision_time_ns) {
            if (auto r = emitter.emit_system(CommandNoOpPayload{
                    static_cast<uint32_t>(NoOpReason::HandlerEmittedNothing)});
                !r) {
                mark_dirty_on_failure();
                return r;
            }
        }

        return commit_prepared_batch(*batch, emitter, batch_mutated_state);
    }

    [[nodiscard]] Result<void> fire_due_timers(
        int64_t cmd_idx,
        uint64_t monotonic_floor_ns,
        uint64_t horizon_ns,
        EventEmitter<App>& emitter) noexcept {
        const std::size_t limit = cfg_.get_max_timers_per_command();
        for (std::size_t fired_cnt = 0; fired_cnt < limit; ++fired_cnt) {
            const TimerEntry* top = engine_state_.timers.peek_earliest();
            if (top == nullptr || top->deadline_ns > horizon_ns) {
                break;
            }

            // Copy entry before `emit_system(TimerFiredPayload)` pops/reschedules it in heap.
            const TimerEntry due_entry = *top;

            const uint64_t timer_fire_time_ns = std::max(monotonic_floor_ns, due_entry.deadline_ns);
            monotonic_floor_ns = timer_fire_time_ns;
            engine_state_.clock.apply_event_time(timer_fire_time_ns);

            const uint64_t next_deadline =
                due_entry.is_periodic() ? (due_entry.deadline_ns + due_entry.interval_ns) : 0ULL;

            if (auto r = emitter.emit_system(TimerFiredPayload{
                    .timer_id              = due_entry.timer_id,
                    .scheduled_deadline_ns = due_entry.deadline_ns,
                    .next_deadline_ns      = next_deadline,
                    .timer_type            = due_entry.timer_type,
                    .flags                 = due_entry.flags,
                });
                !r) {
                return r;
            }

            const TimerContext timer_ctx{
                .command_index   = cmd_idx,
                .logical_time_ns = timer_fire_time_ns,
            };
            const typename App::State& const_state = engine_state_.app_state;
            if (auto cb = app_->on_timer(const_state, timer_ctx, due_entry, emitter); !cb) {
                return cb;
            }
        }
        return {};
    }

    [[nodiscard]] Result<void> commit_prepared_batch(
        mmapq::BatchWriter& batch,
        EventEmitter<App>& emitter,
        bool batch_mutated_state) noexcept {
        if (emitter.emitted_count() == 0U) {
            if (batch_mutated_state) {
                health_ = EngineHealth::NeedsRebuild;
            }
            return std::unexpected(Error{ErrorCode::EmptyBatchForbidden});
        }

        emitter.mark_end_of_batch();
        auto committed_idx = batch.commit();
        if (!committed_idx) {
            if (batch_mutated_state) {
                health_ = EngineHealth::NeedsRebuild;
            }
            return std::unexpected(Error::from_mmapq(committed_idx.error()));
        }

        engine_state_.next_batch_index = *committed_idx + 1;
        return {};
    }

    WorkspaceConfig cfg_;
    App* app_{nullptr};
    detail::ExclusiveFileLock leader_lock_{};
    LeaderLeaseRecord lease_{};
    mmapq::IndexedQueue cmd_queue_{};
    mmapq::IndexedPoller cmd_poller_{};
    mmapq::IndexedBatchQueue evt_queue_{};
    mmapq::IndexedBatchAppender evt_appender_{};
    SnapshotStore snap_store_;
    detail::EngineState<App> engine_state_{};
    EngineHealth health_{EngineHealth::Healthy};
    uint64_t processed_commands_{0};
};

} // namespace nes
