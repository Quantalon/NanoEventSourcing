#include <gtest/gtest.h>

#include <cstdint>
#include <vector>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

struct PingCmd {
    static constexpr uint32_t kMsgType = 10;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t value{0};
};

struct PongEvt {
    static constexpr uint32_t kMsgType = 110;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t value{0};
    uint64_t event_time_ns{0};
};

struct DedupTestApp {
    struct State {
        int64_t sum{0};
        uint64_t accepted_count{0};
        uint64_t last_time_ns{0};
    };

    void apply_event(State& st, const nes::EventContext& ctx, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<PongEvt>(frame)) {
            st.sum += e->value;
            ++st.accepted_count;
            st.last_time_ns = ctx.event_time_ns;
        }
    }

    nes::Result<void> process_command(
        const State&,
        const nes::CommandContext& ctx,
        nes::CommandFrameView cmd,
        nes::EventEmitter<DedupTestApp>& emitter) {
        auto c = nes::decode_trivial<PingCmd>(cmd);
        if (!c) return std::unexpected(c.error());
        return emitter.emit(PongEvt{
            .value         = c->value,
            .event_time_ns = ctx.logical_time_ns,
        });
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<DedupTestApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_i64(st.sum); !r) return r;
        if (auto r = w.write_u64(st.accepted_count); !r) return r;
        return w.write_u64(st.last_time_ns);
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        auto s = r.read_i64();
        auto c = r.read_u64();
        auto t = r.read_u64();
        if (!s || !c || !t) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        st.sum = *s;
        st.accepted_count = *c;
        st.last_time_ns = *t;
        return {};
    }

    void reset_state(State& st) noexcept { st = State{}; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{1};
        h.update_i64(st.sum);
        h.update_u64(st.accepted_count);
        h.update_u64(st.last_time_ns);
        return h.digest();
    }
};

TEST(DedupAndClockTest, DenseAndSparseSourceTrackerSnapshotRoundTrip) {
    nes::SourceSequenceTracker<64> tracker{128};

    // Dense source (id=5 < 64) & sparse source (id=5000 >= 64)
    ASSERT_EQ(
        tracker.check(5, 1, nes::SequencePolicy::MonotonicDedup)->verdict,
        nes::SequenceVerdict::Accept);
    ASSERT_TRUE(tracker.apply_accepted(5, 1).has_value());

    // Duplicate seq <= 1 rejected
    auto dup = tracker.check(5, 1, nes::SequencePolicy::MonotonicDedup);
    ASSERT_TRUE(dup.has_value());
    EXPECT_EQ(dup->verdict, nes::SequenceVerdict::Duplicate);
    EXPECT_EQ(dup->reference_seq, 1ULL);

    // Gap seq=10 allowed under MonotonicDedup
    ASSERT_EQ(
        tracker.check(5, 10, nes::SequencePolicy::MonotonicDedup)->verdict,
        nes::SequenceVerdict::Accept);
    ASSERT_TRUE(tracker.apply_accepted(5, 10).has_value());

    // Sparse source under StrictContiguous
    auto gap = tracker.check(5000, 2, nes::SequencePolicy::StrictContiguous);
    ASSERT_TRUE(gap.has_value());
    EXPECT_EQ(gap->verdict, nes::SequenceVerdict::Gap);
    EXPECT_EQ(gap->reference_seq, 1ULL);

    ASSERT_EQ(
        tracker.check(5000, 1, nes::SequencePolicy::StrictContiguous)->verdict,
        nes::SequenceVerdict::Accept);
    ASSERT_TRUE(tracker.apply_accepted(5000, 1).has_value());

    // Snapshot serialize & deserialize
    nes::SnapshotWriter sw;
    ASSERT_TRUE(tracker.save_snapshot(sw).has_value());

    nes::SourceSequenceTracker<64> restored{16};
    nes::SnapshotReader sr{sw.bytes()};
    ASSERT_TRUE(restored.load_snapshot(sr).has_value());
    EXPECT_TRUE(sr.exhausted());
    EXPECT_EQ(restored.last_sequence(5), 10ULL);
    EXPECT_EQ(restored.last_sequence(5000), 1ULL);
    EXPECT_EQ(restored.digest(), tracker.digest());
}

TEST(DedupAndClockTest, EndToEndStrictContiguousGapDedupAndMonotonicClock) {
    nes::test::TempWorkspace ws{"dedup_clock"};
    const auto cfg = ws.small_config().sequence_policy(nes::SequencePolicy::StrictContiguous);

    DedupTestApp app{};
    auto proc = nes::CommandProcessor<DedupTestApp>::create(cfg, app).value();
    auto gw1 = nes::CommandSender::create(cfg, /*source_id=*/1).value();
    auto gw_sparse = nes::CommandSender::create(cfg, /*source_id=*/2048).value();

    // 1. gw1 seq=1 @ t=5000 -> Accepted
    ASSERT_TRUE(gw1.send(PingCmd{100}, 1, 5000).has_value());
    // 2. gw1 seq=1 duplicate with higher timestamp t=99999 -> Deduplicated (must NOT jump clock!)
    ASSERT_TRUE(gw1.send(PingCmd{100}, 1, 99999).has_value());
    // 3. gw1 seq=3 (skipped seq=2!) -> CommandSequenceGap (last_seq stays 1)
    ASSERT_TRUE(gw1.send(PingCmd{300}, 3, 6000).has_value());
    // 4. gw_sparse seq=1 with lagging clock t=4000 (< 5000) -> Accepted, logical clock stays 5000!
    ASSERT_TRUE(gw_sparse.send(PingCmd{50}, 1, 4000).has_value());
    // 5. gw1 retransmits missing seq=2 @ t=5500 -> Accepted!
    ASSERT_TRUE(gw1.send(PingCmd{200}, 2, 5500).has_value());
    // 6. gw1 seq=3 @ t=6000 -> Now contiguous and Accepted!
    ASSERT_TRUE(gw1.send(PingCmd{300}, 3, 6000).has_value());

    while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    EXPECT_EQ(proc.state().accepted_count, 4ULL);
    EXPECT_EQ(proc.state().sum, 100 + 50 + 200 + 300);
    EXPECT_EQ(proc.logical_time_ns(), 6000ULL);
    EXPECT_EQ(proc.next_batch_index(), 6); // 1-Command-to-1-Batch: 6 commands -> 6 batches!

    // Follower folding EventQueue must reproduce identical state & dedup watermarks
    auto follower = nes::EventFollower<DedupTestApp>::create(cfg, app).value();
    ASSERT_EQ(follower.catch_up().value(), 6ULL);
    EXPECT_EQ(follower.full_digest(), proc.full_digest());
    EXPECT_EQ(follower.dedup_tracker().last_sequence(1), 3ULL);
    EXPECT_EQ(follower.dedup_tracker().last_sequence(2048), 1ULL);

    auto ver = nes::LogVerifier::verify_workspace(cfg).value();
    EXPECT_TRUE(ver.ok);
}

} // namespace
