#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

struct MultiStepMatchCmd {
    static constexpr uint32_t kMsgType = 30;
    static constexpr uint16_t kPayloadVersion = 1;

    int32_t steps{0};
    bool fail_after_first_emit{false};
};

struct NoOpCmd {
    static constexpr uint32_t kMsgType = 31;
    static constexpr uint16_t kPayloadVersion = 1;
    uint32_t tag{0};
};

struct StepAppliedEvt {
    static constexpr uint32_t kMsgType = 130;
    static constexpr uint16_t kPayloadVersion = 1;

    int64_t observed_before{0};
    int64_t new_balance{0};
};

struct RecoveryTestApp {
    bool allow_failure_injection{true};

    struct State {
        int64_t balance{0};
        uint64_t event_count{0};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<StepAppliedEvt>(frame)) {
            st.balance = e->new_balance;
            ++st.event_count;
        }
    }

    nes::Result<void> process_command(
        const State& st,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<RecoveryTestApp>& emitter) {
        if (cmd.msg_type() == MultiStepMatchCmd::kMsgType) {
            auto c = nes::decode_trivial<MultiStepMatchCmd>(cmd);
            if (!c) return std::unexpected(c.error());

            for (int32_t i = 0; i < c->steps; ++i) {
                // `st` is `const State&` yet reflects every prior `emitter.emit(...)` within this batch!
                const int64_t before = st.balance;
                if (auto r = emitter.emit(StepAppliedEvt{
                        .observed_before = before,
                        .new_balance     = before + 10,
                    });
                    !r) {
                    return r;
                }
                if (i == 0 && c->fail_after_first_emit && allow_failure_injection) {
                    return std::unexpected(nes::Error{nes::ErrorCode::TimedOut});
                }
            }
            return {};
        }
        if (cmd.msg_type() == NoOpCmd::kMsgType) {
            // Deliberately emit 0 domain events -> Processor must emit SystemEvt::CommandNoOp
            return {};
        }
        return {};
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<RecoveryTestApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_i64(st.balance); !r) return r;
        return w.write_u64(st.event_count);
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        auto b = r.read_i64();
        auto c = r.read_u64();
        if (!b || !c) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        st.balance = *b;
        st.event_count = *c;
        return {};
    }

    void reset_state(State& st) noexcept { st = State{}; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0x777ULL};
        h.update_i64(st.balance);
        h.update_u64(st.event_count);
        return h.digest();
    }
};

TEST(ProcessorAndRecoveryTest, MultiEventFoldCausalityMalformedAuditAndDirtyBatchSelfHealing) {
    nes::test::TempWorkspace ws{"proc_recovery"};
    const auto cfg = ws.small_config();

    RecoveryTestApp app{};
    auto sender = nes::CommandSender::create(cfg, /*source_id=*/1).value();

    {
        auto proc = nes::CommandProcessor<RecoveryTestApp>::create(cfg, app).value();

        // Duplicate leader in same workspace is immediately rejected with LeaderLockBusy!
        auto dup_leader = nes::CommandProcessor<RecoveryTestApp>::create(cfg, app);
        ASSERT_FALSE(dup_leader.has_value());
        EXPECT_EQ(dup_leader.error(), nes::ErrorCode::LeaderLockBusy);

        // Cmd 0: 3-step intra-batch dependent fold (balance: 0 -> 10 -> 20 -> 30)
        ASSERT_TRUE(sender.send(MultiStepMatchCmd{3, false}, 1, 1000).has_value());
        // Cmd 1: No-op command -> produces 1-event batch with SystemEvt::CommandNoOp
        ASSERT_TRUE(sender.send(NoOpCmd{42}, 2, 2000).has_value());
        // Cmd 2: Raw corrupted bytes -> produces 1-event batch with SystemEvt::CommandMalformed
        const std::array<std::byte, 12> garbage{std::byte{0xDE}, std::byte{0xAD}};
        ASSERT_TRUE(sender.append_unframed_bytes(garbage).has_value());
        // Cmd 3: Emits 1 event (mutating RAM balance to 40) then fails before commit!
        ASSERT_TRUE(sender.send(MultiStepMatchCmd{2, true}, 3, 3000).has_value());

        ASSERT_EQ(proc.step().value(), nes::ProcessorStepStatus::ProcessedCommand); // Cmd 0
        EXPECT_EQ(proc.state().balance, 30);
        EXPECT_EQ(proc.state().event_count, 3ULL);

        ASSERT_EQ(proc.step().value(), nes::ProcessorStepStatus::ProcessedCommand); // Cmd 1
        ASSERT_EQ(proc.step().value(), nes::ProcessorStepStatus::ProcessedCommand); // Cmd 2

        // Cmd 3 fails mid-batch after mutating state -> BatchWriter discards uncommitted batch,
        // and engine enters EngineHealth::NeedsRebuild!
        auto failed_step = proc.step();
        ASSERT_FALSE(failed_step.has_value());
        EXPECT_EQ(failed_step.error(), nes::ErrorCode::TimedOut);
        EXPECT_EQ(proc.health(), nes::EngineHealth::NeedsRebuild);

        // Calling step() before rebuilding is strictly refused with EngineNeedsRebuild!
        auto blocked_step = proc.step();
        ASSERT_FALSE(blocked_step.has_value());
        EXPECT_EQ(blocked_step.error(), nes::ErrorCode::EngineNeedsRebuild);

        // External follower confirms uncommitted batch 3 was NEVER published to EventQueue!
        auto follower = nes::EventFollower<RecoveryTestApp>::create(cfg, app).value();
        ASSERT_EQ(follower.catch_up().value(), 3ULL);
        EXPECT_EQ(follower.state().balance, 30);
        EXPECT_EQ(follower.last_command_index(), 2);

        // Clear failure injection, heal via recover_from_committed(), and re-process Cmd 3 cleanly!
        app.allow_failure_injection = false;
        ASSERT_TRUE(proc.recover_from_committed().has_value());
        EXPECT_EQ(proc.health(), nes::EngineHealth::Healthy);
        EXPECT_EQ(proc.state().balance, 30);
        EXPECT_EQ(proc.last_command_index(), 2);

        ASSERT_EQ(proc.step().value(), nes::ProcessorStepStatus::ProcessedCommand); // Cmd 3 succeeds!
        EXPECT_EQ(proc.state().balance, 50);
        EXPECT_EQ(proc.state().event_count, 5ULL);
        EXPECT_EQ(proc.last_command_index(), 3);
    }

    // Restart processor from scratch -> resumes at cmd 4 without re-applying cmds 0..3!
    auto restarted = nes::CommandProcessor<RecoveryTestApp>::create(cfg, app).value();
    EXPECT_EQ(restarted.state().balance, 50);
    EXPECT_EQ(restarted.last_command_index(), 3);
    EXPECT_EQ(restarted.step().value(), nes::ProcessorStepStatus::Idle);

    auto ver = nes::LogVerifier::verify_workspace(cfg).value();
    EXPECT_TRUE(ver.ok) << (ver.errors.empty() ? "" : ver.errors.front());
}

} // namespace
