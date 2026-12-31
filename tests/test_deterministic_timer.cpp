#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

struct ScheduleCmd {
    static constexpr uint32_t kMsgType = 20;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};
    uint64_t deadline_ns{0};
    uint64_t interval_ns{0}; // 0 = one-shot, >0 = periodic
    uint64_t stop_after_fires{0};
};

struct CancelCmd {
    static constexpr uint32_t kMsgType = 21;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};
};

struct FiredEvt {
    static constexpr uint32_t kMsgType = 120;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t timer_id{0};
    uint64_t fired_at_ns{0};
};

struct TimerTestApp {
    struct State {
        std::vector<std::pair<uint64_t, uint64_t>> fired_log{};
        uint64_t fire_count_for(uint64_t tid) const noexcept {
            uint64_t c = 0;
            for (const auto& [id, _] : fired_log) {
                if (id == tid) ++c;
            }
            return c;
        }
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<FiredEvt>(frame)) {
            st.fired_log.emplace_back(e->timer_id, e->fired_at_ns);
        }
    }

    nes::Result<void> process_command(
        const State&,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<TimerTestApp>& emitter) {
        if (cmd.msg_type() == ScheduleCmd::kMsgType) {
            auto c = nes::decode_trivial<ScheduleCmd>(cmd);
            if (!c) return std::unexpected(c.error());
            if (c->interval_ns > 0ULL) {
                return emitter.schedule_periodic(
                    c->timer_id,
                    c->deadline_ns,
                    c->interval_ns,
                    /*timer_type=*/1,
                    c->stop_after_fires,
                    0);
            }
            return emitter.schedule_one_shot(
                c->timer_id,
                c->deadline_ns,
                /*timer_type=*/1,
                0,
                0);
        }
        if (cmd.msg_type() == CancelCmd::kMsgType) {
            auto c = nes::decode_trivial<CancelCmd>(cmd);
            if (!c) return std::unexpected(c.error());
            auto cancelled = emitter.cancel_timer(c->timer_id);
            if (!cancelled) return std::unexpected(cancelled.error());
            return {};
        }
        return {};
    }

    nes::Result<void> on_timer(
        const State& st,
        const nes::TimerContext& ctx,
        const nes::TimerEntry& entry,
        nes::EventEmitter<TimerTestApp>& emitter) {
        const uint64_t max_fires = entry.user_data_0;
        const uint64_t next_cnt = st.fire_count_for(entry.timer_id) + 1ULL;
        if (auto r = emitter.emit(FiredEvt{
                .timer_id    = entry.timer_id,
                .fired_at_ns = ctx.logical_time_ns,
            });
            !r) {
            return r;
        }
        if (max_fires > 0ULL && next_cnt >= max_fires) {
            auto c = emitter.cancel_timer(entry.timer_id);
            if (!c) return std::unexpected(c.error());
        }
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_u64(st.fired_log.size()); !r) return r;
        for (const auto& [tid, ts] : st.fired_log) {
            if (auto r = w.write_u64(tid); !r) return r;
            if (auto r = w.write_u64(ts); !r) return r;
        }
        return {};
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        st.fired_log.clear();
        auto n = r.read_u64();
        if (!n) return std::unexpected(n.error());
        for (uint64_t i = 0; i < *n; ++i) {
            auto tid = r.read_u64();
            auto ts = r.read_u64();
            if (!tid || !ts) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
            st.fired_log.emplace_back(*tid, *ts);
        }
        return {};
    }

    void reset_state(State& st) noexcept { st.fired_log.clear(); }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0x55AAULL};
        h.update_u64(st.fired_log.size());
        for (const auto& [tid, ts] : st.fired_log) {
            h.update_u64(tid);
            h.update_u64(ts);
        }
        return h.digest();
    }
};

TEST(DeterministicTimerTest, HeapTotalOrderUpsertCancelAndZeroTombstoneStress) {
    nes::TimerHeap heap{64};

    // Insert 500 timers across multiple waves of insert + cancel exceeding capacity 64
    // to verify Knuth backward-shift deletion never accumulates tombstones.
    for (uint64_t round = 0; round < 10; ++round) {
        for (uint64_t i = 1; i <= 50; ++i) {
            const uint64_t tid = round * 100 + i;
            ASSERT_TRUE(heap.apply_scheduled(nes::TimerEntry{
                .timer_id    = tid,
                .deadline_ns = 10'000ULL - i,
            }).has_value());
        }
        EXPECT_EQ(heap.size(), 50U);
        for (uint64_t i = 1; i <= 50; ++i) {
            EXPECT_TRUE(heap.apply_cancelled(round * 100 + i));
        }
        EXPECT_TRUE(heap.empty());
    }

    // Same-nanosecond deadline tie-breaking by `timer_id`
    ASSERT_TRUE(heap.apply_scheduled(nes::TimerEntry{.timer_id = 30, .deadline_ns = 5000}).has_value());
    ASSERT_TRUE(heap.apply_scheduled(nes::TimerEntry{.timer_id = 10, .deadline_ns = 5000}).has_value());
    ASSERT_TRUE(heap.apply_scheduled(nes::TimerEntry{.timer_id = 20, .deadline_ns = 5000}).has_value());
    // Upsert timer_id=30 to an even earlier deadline 4000
    ASSERT_TRUE(heap.apply_scheduled(nes::TimerEntry{.timer_id = 30, .deadline_ns = 4000}).has_value());

    ASSERT_NE(heap.peek_earliest(), nullptr);
    EXPECT_EQ(heap.peek_earliest()->timer_id, 30ULL);
    EXPECT_EQ(heap.peek_earliest()->deadline_ns, 4000ULL);
    EXPECT_TRUE(heap.apply_cancelled(30));

    EXPECT_EQ(heap.peek_earliest()->timer_id, 10ULL);
    EXPECT_TRUE(heap.apply_cancelled(10));
    EXPECT_EQ(heap.peek_earliest()->timer_id, 20ULL);
}

TEST(DeterministicTimerTest, SameNanosecondOrderPeriodicSelfCancelAndCrashReplay) {
    nes::test::TempWorkspace ws{"det_timer"};
    const auto cfg = ws.small_config();

    TimerTestApp app{};
    auto sender = nes::CommandSender::create(cfg, /*source_id=*/1).value();
    auto driver = nes::TimeDriver::create(cfg, std::chrono::milliseconds{10}).value();

    uint64_t expected_full_digest = 0;
    {
        auto proc = nes::CommandProcessor<TimerTestApp>::create(cfg, app).value();

        // Schedule three timers at exact same deadline t=5000 (inserted in reverse ID order 9, 3, 7)
        // plus timer 99 at t=5000 that we cancel before t=5000,
        // plus periodic timer 100 starting at t=6000 every 1000ns that self-cancels after 3 fires!
        ASSERT_TRUE(sender.send(ScheduleCmd{9, 5000, 0, 0}, 1, 1000).has_value());
        ASSERT_TRUE(sender.send(ScheduleCmd{3, 5000, 0, 0}, 2, 1000).has_value());
        ASSERT_TRUE(sender.send(ScheduleCmd{7, 5000, 0, 0}, 3, 1000).has_value());
        ASSERT_TRUE(sender.send(ScheduleCmd{99, 5000, 0, 0}, 4, 1000).has_value());
        ASSERT_TRUE(sender.send(CancelCmd{99}, 5, 2000).has_value());
        ASSERT_TRUE(sender.send(ScheduleCmd{100, 6000, 1000, 3}, 6, 2500).has_value());

        while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

        // TimeDriver idle check before deadline (wall=3000 < next_deadline=5000, < hb) -> no pulse!
        (void)driver.force_advance(3000).value();
        while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}
        EXPECT_FALSE(proc.drive_time(driver, 3500).value());

        // Advance to t=10000 -> fires (3@5000), (7@5000), (9@5000), and periodic (100@6000, 7000, 8000 then cancels!)
        ASSERT_TRUE(proc.drive_time(driver, 10000).value());
        while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

        const std::vector<std::pair<uint64_t, uint64_t>> expected{
            {3, 5000},
            {7, 5000},
            {9, 5000},
            {100, 6000},
            {100, 7000},
            {100, 8000},
        };
        EXPECT_EQ(proc.state().fired_log, expected);
        EXPECT_TRUE(proc.timers().empty());
        expected_full_digest = proc.full_digest();
    }

    // Restart a fresh CommandProcessor -> must rebuild identical state & empty timer heap from committed events!
    auto restarted = nes::CommandProcessor<TimerTestApp>::create(cfg, app).value();
    EXPECT_EQ(restarted.full_digest(), expected_full_digest);
    EXPECT_TRUE(restarted.timers().empty());

    auto ver = nes::LogVerifier::verify_workspace(cfg).value();
    EXPECT_TRUE(ver.ok);
}

} // namespace
