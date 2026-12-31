#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <span>

#include "mmapq/batch/appender.hpp"
#include "mmapq/batch/iterator.hpp"
#include "nes/application.hpp"
#include "nes/clock.hpp"
#include "nes/codec.hpp"
#include "nes/config.hpp"
#include "nes/dedup.hpp"
#include "nes/detail/crc32c.hpp"
#include "nes/detail/hash.hpp"
#include "nes/error.hpp"
#include "nes/system_messages.hpp"
#include "nes/timer.hpp"
#include "nes/wire.hpp"

namespace nes {

namespace detail {

/**
 * Unified deterministic fold state combining framework subsystems
 * (`DeterministicClock`, `SourceSequenceTracker`, `TimerHeap`, causal cursors)
 * and user `App::State`.
 *
 * Shared across `CommandProcessor`, `EventEmitter`, `EventFollower`,
 * `SnapshotCoordinator`, `StandbyNode`, and `ReplayHarness` so every node
 * folds events through the exact same deterministic code path.
 */
template <typename App>
struct EngineState {
    typename App::State app_state{};
    DeterministicClock clock{};
    SourceSequenceTracker<> dedup{4096};
    TimerHeap timers{65536};
    int64_t last_command_index{-1};
    int64_t next_batch_index{0};
    uint64_t incarnation{1};

    explicit EngineState(const WorkspaceConfig& cfg)
        : dedup(cfg.get_sparse_source_capacity()),
          timers(cfg.get_max_timers_capacity()) {}

    EngineState() = default;

    void reset(App& app) noexcept {
        app.reset_state(app_state);
        clock.reset(0ULL);
        dedup.reset();
        timers.reset();
        last_command_index = -1;
        next_batch_index = 0;
        incarnation = 1;
    }

    [[nodiscard]] Result<void> apply_single_event(
        App& app,
        int64_t batch_index,
        const EventFrameView& frame) noexcept {
        const EventHeader& hdr = frame.header();
        clock.apply_event_time(hdr.event_time_ns);

        if (hdr.command_index >= 0 && hdr.command_index > last_command_index) {
            last_command_index = hdr.command_index;
        }

        if (!is_rejected_command_system_event(hdr.msg_type) &&
            hdr.msg_type != SystemEvt::LeaderPromoted) {
            if (hdr.source_id != 0U && hdr.source_seq != 0ULL) {
                if (auto r = dedup.apply_accepted(hdr.source_id, hdr.source_seq); !r) {
                    return r;
                }
            }
        }

        if (frame.is_system()) {
            switch (hdr.msg_type) {
                case SystemEvt::TimerScheduled: {
                    auto spec = frame.read_unaligned<TimerEntry>();
                    if (!spec) {
                        return std::unexpected(spec.error());
                    }
                    if (auto r = timers.apply_scheduled(*spec); !r) {
                        return r;
                    }
                    break;
                }
                case SystemEvt::TimerCancelled: {
                    auto cancelled = frame.read_unaligned<TimerCancelledPayload>();
                    if (!cancelled) {
                        return std::unexpected(cancelled.error());
                    }
                    (void)timers.apply_cancelled(cancelled->timer_id);
                    break;
                }
                case SystemEvt::TimerFired: {
                    auto fired = frame.read_unaligned<TimerFiredPayload>();
                    if (!fired) {
                        return std::unexpected(fired.error());
                    }
                    timers.apply_fired(*fired);
                    break;
                }
                case SystemEvt::LeaderPromoted: {
                    auto info = frame.read_unaligned<LeaderEpochInfo>();
                    if (!info) {
                        return std::unexpected(info.error());
                    }
                    incarnation = info->incarnation;
                    if (info->resumed_from_cmd_index > last_command_index) {
                        last_command_index = info->resumed_from_cmd_index;
                    }
                    break;
                }
                default:
                    break;
            }
            return {};
        }

        const EventContext evt_ctx{
            .batch_index          = batch_index,
            .command_index        = hdr.command_index,
            .event_index_in_batch = hdr.event_index_in_batch,
            .payload_version      = hdr.payload_version,
            .source_id            = hdr.source_id,
            .source_seq           = hdr.source_seq,
            .event_time_ns        = hdr.event_time_ns,
        };
        app.apply_event(app_state, evt_ctx, frame);
        return {};
    }

    [[nodiscard]] Result<void> apply_committed_batch(
        App& app,
        int64_t batch_index,
        mmapq::BatchView batch,
        bool verify_crc = true) noexcept {
        if (batch.message_count() <= 0) {
            return std::unexpected(Error{ErrorCode::Corrupt});
        }
        auto it = batch.messages();
        uint16_t expected_idx = 0;
        for (;;) {
            auto next_msg = it.next();
            if (!next_msg) {
                return std::unexpected(Error::from_mmapq(next_msg.error()));
            }
            if (!next_msg->has_value()) {
                break;
            }
            auto frame = EventFrameView::parse(**next_msg, verify_crc);
            if (!frame) {
                return std::unexpected(frame.error());
            }
            if (frame->event_index_in_batch() != expected_idx) {
                return std::unexpected(Error{ErrorCode::Corrupt});
            }
            if (auto r = apply_single_event(app, batch_index, *frame); !r) {
                return r;
            }
            ++expected_idx;
        }
        if (static_cast<int32_t>(expected_idx) != batch.message_count()) {
            return std::unexpected(Error{ErrorCode::Corrupt});
        }
        next_batch_index = batch_index + 1;
        return {};
    }

    [[nodiscard]] uint64_t full_digest(App& app) const noexcept {
        RollingHasher64 h{0x4E45'5346'554C'4C31ULL};
        h.update_u64(app.state_digest(app_state));
        h.update_u64(clock.now_ns());
        h.update_u64(dedup.digest());
        h.update_u64(timers.digest());
        h.update_i64(last_command_index);
        h.update_i64(next_batch_index);
        return h.digest();
    }
};

} // namespace detail

/**
 * Zero-allocation in-place event writer & synchronous state folder.
 *
 * Reserves space directly inside `mmapq::BatchWriter` shared memory via `append_reserved`,
 * serializes `EventHeader` + payload in place without intermediate copies, and immediately
 * folds the emitted event into `EngineState<App>` so multi-event commands observe intermediate
 * state updates through `const App::State&`.
 */
template <typename App>
class EventEmitter {
public:
    EventEmitter(
        App& app,
        detail::EngineState<App>& engine_state,
        mmapq::BatchWriter& batch_writer,
        int64_t batch_index,
        int64_t command_index,
        uint32_t source_id,
        uint64_t source_seq,
        bool enable_crc32c,
        bool& batch_mutated_state) noexcept
        : app_(app),
          engine_state_(engine_state),
          batch_writer_(batch_writer),
          batch_index_(batch_index),
          command_index_(command_index),
          source_id_(source_id),
          source_seq_(source_seq),
          enable_crc32c_(enable_crc32c),
          batch_mutated_state_(batch_mutated_state) {}

    EventEmitter(const EventEmitter&) = delete;
    EventEmitter& operator=(const EventEmitter&) = delete;

    template <TrivialPayload T>
    [[nodiscard]] Result<void> emit(const T& event_msg) noexcept {
        return emit_with_codec<TrivialCodec<T>, T>(event_msg);
    }

    template <typename C, typename T>
        requires PayloadCodec<C, T>
    [[nodiscard]] Result<void> emit_with_codec(const T& event_msg) noexcept {
        const uint32_t mtype = C::msg_type();
        if (mtype >= kSystemMsgTypeMin) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        return emit_internal<C, T>(event_msg, kEvtFlagNone);
    }

    [[nodiscard]] Result<void> emit_raw(
        uint32_t msg_type,
        uint16_t payload_version,
        std::span<const std::byte> payload_bytes) noexcept {
        if (msg_type >= kSystemMsgTypeMin) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        return emit_raw_internal(msg_type, payload_version, payload_bytes, kEvtFlagNone);
    }

    /**
     * Deterministically schedules or updates (upserts) a timer inside the current transaction batch.
     */
    [[nodiscard]] Result<void> schedule_timer(const TimerEntry& spec) noexcept {
        if (spec.timer_id == 0ULL) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        if (!engine_state_.timers.can_schedule(spec.timer_id)) {
            return std::unexpected(Error{ErrorCode::TimerTableFull});
        }
        return emit_system(spec);
    }

    [[nodiscard]] Result<void> schedule_one_shot(
        uint64_t timer_id,
        uint64_t deadline_ns,
        uint32_t timer_type,
        uint64_t user_data_0 = 0,
        uint64_t user_data_1 = 0) noexcept {
        return schedule_timer(TimerEntry{
            .timer_id    = timer_id,
            .deadline_ns = deadline_ns,
            .timer_type  = timer_type,
            .flags       = kTimerFlagOneShot,
            .interval_ns = 0ULL,
            .user_data_0 = user_data_0,
            .user_data_1 = user_data_1,
        });
    }

    [[nodiscard]] Result<void> schedule_periodic(
        uint64_t timer_id,
        uint64_t first_deadline_ns,
        uint64_t interval_ns,
        uint32_t timer_type,
        uint64_t user_data_0 = 0,
        uint64_t user_data_1 = 0) noexcept {
        if (interval_ns == 0ULL) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        return schedule_timer(TimerEntry{
            .timer_id    = timer_id,
            .deadline_ns = first_deadline_ns,
            .timer_type  = timer_type,
            .flags       = kTimerFlagPeriodic,
            .interval_ns = interval_ns,
            .user_data_0 = user_data_0,
            .user_data_1 = user_data_1,
        });
    }

    /**
     * Deterministically cancels an active timer inside the current transaction batch.
     */
    [[nodiscard]] Result<bool> cancel_timer(uint64_t timer_id) noexcept {
        if (!engine_state_.timers.contains(timer_id)) {
            return false;
        }
        if (auto r = emit_system(TimerCancelledPayload{timer_id}); !r) {
            return std::unexpected(r.error());
        }
        return true;
    }

    [[nodiscard]] uint16_t emitted_count() const noexcept { return emitted_count_; }
    [[nodiscard]] uint16_t domain_emitted_count() const noexcept { return domain_emitted_count_; }
    [[nodiscard]] uint64_t last_emitted_time_ns() const noexcept { return last_emitted_time_ns_; }
    [[nodiscard]] uint64_t logical_time_ns() const noexcept {
        return engine_state_.clock.now_ns();
    }

    template <TrivialPayload SysT>
    [[nodiscard]] Result<void> emit_system(const SysT& sys_msg) noexcept {
        return emit_internal<TrivialCodec<SysT>, SysT>(sys_msg, kEvtFlagSystem);
    }

    void mark_end_of_batch() noexcept {
        if (last_flags_byte_ != nullptr) {
            const auto cur = static_cast<uint8_t>(*last_flags_byte_);
            *last_flags_byte_ = static_cast<std::byte>(cur | kEvtFlagEndOfBatch);
        }
    }

private:
    template <typename C, typename T>
    [[nodiscard]] Result<void> emit_internal(const T& msg, uint8_t base_flags) noexcept {
        if (emitted_count_ == std::numeric_limits<uint16_t>::max()) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        auto body_sz = C::encoded_size(msg);
        if (!body_sz) {
            return std::unexpected(body_sz.error());
        }
        const std::size_t total = sizeof(EventHeader) + *body_sz;
        if (total > static_cast<std::size_t>(std::numeric_limits<int32_t>::max())) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        auto slot = batch_writer_.append_reserved(static_cast<int32_t>(total));
        if (!slot) {
            return std::unexpected(Error::from_mmapq(slot.error()));
        }

        const auto body_out = slot->buffer.subspan(sizeof(EventHeader), *body_sz);
        if (auto enc = C::encode_into(msg, body_out); !enc) {
            return std::unexpected(enc.error());
        }

        return finalize_and_fold_slot(
            slot->buffer,
            C::msg_type(),
            C::payload_version(),
            base_flags);
    }

    [[nodiscard]] Result<void> emit_raw_internal(
        uint32_t msg_type,
        uint16_t payload_version,
        std::span<const std::byte> payload_bytes,
        uint8_t base_flags) noexcept {
        if (emitted_count_ == std::numeric_limits<uint16_t>::max()) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        const std::size_t total = sizeof(EventHeader) + payload_bytes.size();
        if (total > static_cast<std::size_t>(std::numeric_limits<int32_t>::max())) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        auto slot = batch_writer_.append_reserved(static_cast<int32_t>(total));
        if (!slot) {
            return std::unexpected(Error::from_mmapq(slot.error()));
        }

        if (!payload_bytes.empty()) {
            std::memcpy(
                slot->buffer.data() + sizeof(EventHeader),
                payload_bytes.data(),
                payload_bytes.size());
        }

        return finalize_and_fold_slot(slot->buffer, msg_type, payload_version, base_flags);
    }

    [[nodiscard]] Result<void> finalize_and_fold_slot(
        std::span<std::byte> slot_buf,
        uint32_t msg_type,
        uint16_t payload_version,
        uint8_t base_flags) noexcept {
        const auto body_span = slot_buf.subspan(sizeof(EventHeader));
        uint8_t flags = base_flags;
        if (msg_type >= kSystemMsgTypeMin) {
            flags = static_cast<uint8_t>(flags | kEvtFlagSystem);
        }

        EventHeader hdr{};
        hdr.magic = kEventMagic;
        hdr.wire_version = kWireVersion;
        hdr.flags = flags;
        hdr.msg_type = msg_type;
        hdr.command_index = command_index_;
        hdr.source_id = source_id_;
        hdr.event_index_in_batch = emitted_count_;
        hdr.payload_version = payload_version;
        hdr.source_seq = source_seq_;
        hdr.event_time_ns = engine_state_.clock.now_ns();
        if (enable_crc32c_) {
            hdr.flags = static_cast<uint8_t>(hdr.flags | kEvtFlagHasCrc32c);
            hdr.payload_crc32c = detail::crc32c(body_span);
        }
        hdr.reserved = 0U;

        std::memcpy(slot_buf.data(), &hdr, sizeof(EventHeader));
        // Points directly into the active mapped payload region; remains valid until
        // the next append_reserved or batch commit/discard.
        last_flags_byte_ = slot_buf.data() + offsetof(EventHeader, flags);

        auto parsed = EventFrameView::parse(mmapq::PayloadView{slot_buf}, false);
        if (!parsed) {
            return std::unexpected(parsed.error());
        }

        batch_mutated_state_ = true;
        if (auto r = engine_state_.apply_single_event(app_, batch_index_, *parsed); !r) {
            return r;
        }

        last_emitted_time_ns_ = hdr.event_time_ns;
        ++emitted_count_;
        if ((flags & kEvtFlagSystem) == 0U) {
            ++domain_emitted_count_;
        }
        return {};
    }

    App& app_;
    detail::EngineState<App>& engine_state_;
    mmapq::BatchWriter& batch_writer_;
    int64_t batch_index_{-1};
    int64_t command_index_{-1};
    uint32_t source_id_{0};
    uint64_t source_seq_{0};
    bool enable_crc32c_{true};
    bool& batch_mutated_state_;
    uint16_t emitted_count_{0};
    uint16_t domain_emitted_count_{0};
    uint64_t last_emitted_time_ns_{0};
    std::byte* last_flags_byte_{nullptr};
};

} // namespace nes
