#pragma once

#include <cstdint>
#include <type_traits>

namespace nes {

namespace SystemCmd {
inline constexpr uint32_t AdvanceTime = 0xFFFF'0001U;
} // namespace SystemCmd

namespace SystemEvt {
inline constexpr uint32_t CommandNoOp         = 0xFFFF'0101U;
inline constexpr uint32_t CommandDeduplicated = 0xFFFF'0102U;
inline constexpr uint32_t CommandSequenceGap  = 0xFFFF'0103U;
inline constexpr uint32_t CommandMalformed    = 0xFFFF'0104U;

inline constexpr uint32_t TimerScheduled      = 0xFFFF'0201U;
inline constexpr uint32_t TimerCancelled      = 0xFFFF'0202U;
inline constexpr uint32_t TimerFired          = 0xFFFF'0203U;

inline constexpr uint32_t LeaderPromoted      = 0xFFFF'0301U;
} // namespace SystemEvt

enum class NoOpReason : uint32_t {
    TimePulseNoExpiredTimers = 0,
    HandlerEmittedNothing    = 1,
};

enum TimerFlags : uint32_t {
    kTimerFlagOneShot  = 0U,
    kTimerFlagPeriodic = 1U << 0U,
};

struct alignas(8) AdvanceTimeCmd {
    static constexpr uint32_t kMsgType = SystemCmd::AdvanceTime;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t target_time_ns{0};
};
static_assert(sizeof(AdvanceTimeCmd) == 8);
static_assert(std::has_unique_object_representations_v<AdvanceTimeCmd>);

struct alignas(4) CommandNoOpPayload {
    static constexpr uint32_t kMsgType = SystemEvt::CommandNoOp;
    static constexpr uint16_t kPayloadVersion = 1;

    uint32_t reason{0};
};
static_assert(sizeof(CommandNoOpPayload) == 4);
static_assert(std::has_unique_object_representations_v<CommandNoOpPayload>);

struct alignas(8) CommandDeduplicatedPayload {
    static constexpr uint32_t kMsgType = SystemEvt::CommandDeduplicated;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t last_seen_seq{0};
};
static_assert(sizeof(CommandDeduplicatedPayload) == 8);
static_assert(std::has_unique_object_representations_v<CommandDeduplicatedPayload>);

struct alignas(8) CommandSequenceGapPayload {
    static constexpr uint32_t kMsgType = SystemEvt::CommandSequenceGap;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t expected_seq{0};
};
static_assert(sizeof(CommandSequenceGapPayload) == 8);
static_assert(std::has_unique_object_representations_v<CommandSequenceGapPayload>);

struct alignas(4) CommandMalformedPayload {
    static constexpr uint32_t kMsgType = SystemEvt::CommandMalformed;
    static constexpr uint16_t kPayloadVersion = 1;

    int32_t error_code{0};
};
static_assert(sizeof(CommandMalformedPayload) == 4);
static_assert(std::has_unique_object_representations_v<CommandMalformedPayload>);

/**
 * Deterministic timer entry specification (48 bytes, zero implicit padding).
 */
struct alignas(8) TimerEntry {
    static constexpr uint32_t kMsgType = SystemEvt::TimerScheduled;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};
    uint64_t deadline_ns{0};
    uint32_t timer_type{0};
    uint32_t flags{kTimerFlagOneShot};
    uint64_t interval_ns{0};
    uint64_t user_data_0{0};
    uint64_t user_data_1{0};

    [[nodiscard]] constexpr bool is_periodic() const noexcept {
        return (flags & kTimerFlagPeriodic) != 0U && interval_ns > 0U;
    }

    friend constexpr bool operator==(const TimerEntry&, const TimerEntry&) noexcept = default;
};
static_assert(sizeof(TimerEntry) == 48);
static_assert(std::has_unique_object_representations_v<TimerEntry>);

using TimerSpec = TimerEntry;

struct alignas(8) TimerCancelledPayload {
    static constexpr uint32_t kMsgType = SystemEvt::TimerCancelled;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};
};
static_assert(sizeof(TimerCancelledPayload) == 8);
static_assert(std::has_unique_object_representations_v<TimerCancelledPayload>);

struct alignas(8) TimerFiredPayload {
    static constexpr uint32_t kMsgType = SystemEvt::TimerFired;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};
    uint64_t scheduled_deadline_ns{0};
    uint64_t next_deadline_ns{0}; // 0 = removed (one-shot), >0 = rescheduled periodic deadline
    uint32_t timer_type{0};
    uint32_t flags{0};
};
static_assert(sizeof(TimerFiredPayload) == 32);
static_assert(std::has_unique_object_representations_v<TimerFiredPayload>);

struct alignas(8) LeaderEpochInfo {
    static constexpr uint32_t kMsgType = SystemEvt::LeaderPromoted;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t incarnation{0};
    int64_t  resumed_from_cmd_index{-1};
    uint64_t promoted_time_ns{0};
};
static_assert(sizeof(LeaderEpochInfo) == 24);
static_assert(std::has_unique_object_representations_v<LeaderEpochInfo>);

[[nodiscard]] constexpr bool is_rejected_command_system_event(uint32_t msg_type) noexcept {
    return msg_type == SystemEvt::CommandDeduplicated ||
           msg_type == SystemEvt::CommandSequenceGap ||
           msg_type == SystemEvt::CommandMalformed;
}

} // namespace nes
