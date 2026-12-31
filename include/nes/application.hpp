#pragma once

#include <concepts>
#include <cstdint>

#include "nes/detail/snapshot_stream.hpp"
#include "nes/error.hpp"
#include "nes/system_messages.hpp"
#include "nes/wire.hpp"

namespace nes {

template <typename App>
class EventEmitter;

struct CommandContext {
    int64_t  command_index{-1};
    uint8_t  appender_id{0};
    uint32_t source_id{0};
    uint64_t source_seq{0};
    uint64_t ingress_time_ns{0};
    uint64_t logical_time_ns{0};
};

struct TimerContext {
    int64_t  command_index{-1};
    uint64_t logical_time_ns{0};
};

struct EventContext {
    int64_t  batch_index{-1};
    int64_t  command_index{-1};
    uint16_t event_index_in_batch{0};
    uint16_t payload_version{1};
    uint32_t source_id{0};
    uint64_t source_seq{0};
    uint64_t event_time_ns{0};
};

/**
 * Compile-time C++23 static polymorphism contract for deterministic event-sourced applications.
 *
 * Enforces the fundamental Event Sourcing invariant:
 * - `process_command` and `on_timer` receive `const State&` (compile-time read-only!)
 * - `apply_event` is `noexcept` and is the ONLY entry point permitted to mutate `State&`.
 */
template <typename App>
concept EventSourcedApp = requires(
    App& app,
    const typename App::State& const_state,
    typename App::State& mut_state,
    const CommandContext& cmd_ctx,
    CommandFrameView cmd_frame,
    const TimerContext& timer_ctx,
    const TimerEntry& timer_entry,
    const EventContext& evt_ctx,
    EventFrameView evt_frame,
    EventEmitter<App>& emitter,
    SnapshotWriter& snap_writer,
    SnapshotReader& snap_reader)
{
    typename App::State;

    // 1. Pure deterministic fold: sole mutator of State (shared by Leader, Standby, Replay)
    { app.apply_event(mut_state, evt_ctx, evt_frame) } noexcept -> std::same_as<void>;

    // 2. Command decision: reads const State, emits 0..N events via emitter
    { app.process_command(const_state, cmd_ctx, cmd_frame, emitter) } -> std::same_as<Result<void>>;

    // 3. Deterministic timer callback: reads const State, emits 0..N events via emitter
    { app.on_timer(const_state, timer_ctx, timer_entry, emitter) } -> std::same_as<Result<void>>;

    // 4. Snapshot persistence & deterministic state digest
    { app.save_snapshot(const_state, snap_writer) } -> std::same_as<Result<void>>;
    { app.load_snapshot(mut_state, snap_reader) } -> std::same_as<Result<void>>;
    { app.reset_state(mut_state) } noexcept -> std::same_as<void>;
    { app.state_digest(const_state) } noexcept -> std::same_as<uint64_t>;
};

} // namespace nes
