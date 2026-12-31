#include <gtest/gtest.h>

#include <csignal>
#include <cstdint>
#include <sys/wait.h>
#include <unistd.h>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

struct FailoverCmd {
    static constexpr uint32_t kMsgType = 60;
    static constexpr uint16_t kPayloadVersion = 1;

    int64_t amount{0};
    bool    hang_mid_batch_for_sigkill{false};
};

struct FailoverEvt {
    static constexpr uint32_t kMsgType = 160;
    static constexpr uint16_t kPayloadVersion = 1;

    int64_t amount{0};
    int64_t running_total{0};
};

struct FailoverApp {
    int ready_pipe_write_fd{-1};

    struct State {
        int64_t total{0};
        uint64_t count{0};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<FailoverEvt>(frame)) {
            st.total = e->running_total;
            ++st.count;
        }
    }

    nes::Result<void> process_command(
        const State& st,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<FailoverApp>& emitter) {
        auto c = nes::decode_trivial<FailoverCmd>(cmd);
        if (!c) return std::unexpected(c.error());

        // Emit first event into BatchWriter (uncommitted in shared memory!)
        if (auto r = emitter.emit(FailoverEvt{
                .amount        = c->amount,
                .running_total = st.total + c->amount,
            });
            !r) {
            return r;
        }

        if (c->hang_mid_batch_for_sigkill && ready_pipe_write_fd >= 0) {
            // Notify parent that 10 committed batches + 1 uncommitted in-flight batch exist,
            // then block until parent sends SIGKILL!
            const char token = 'K';
            if (::write(ready_pipe_write_fd, &token, 1) != 1) {
                ::_exit(12);
            }
            ::close(ready_pipe_write_fd);
            ready_pipe_write_fd = -1;
            for (;;) {
                ::pause();
            }
        }
        return {};
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<FailoverApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_i64(st.total); !r) return r;
        return w.write_u64(st.count);
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        auto t = r.read_i64();
        auto c = r.read_u64();
        if (!t || !c) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        st.total = *t;
        st.count = *c;
        return {};
    }

    void reset_state(State& st) noexcept { st = State{}; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0xF0F0ULL};
        h.update_i64(st.total);
        h.update_u64(st.count);
        return h.digest();
    }
};

TEST(FailoverMultiprocessTest, SigkillMidBatchPrimaryAndZeroLossStandbyTakeover) {
    nes::test::TempWorkspace ws{"mp_failover_kill"};
    const auto cfg = ws.small_config();

    // Populate 20 commands up front; command #10 (0-based) triggers mid-batch hang in child!
    {
        auto sender = nes::CommandSender::create(cfg, /*source_id=*/7).value();
        for (int i = 0; i < 20; ++i) {
            ASSERT_TRUE(sender.send(
                FailoverCmd{
                    .amount                     = static_cast<int64_t>((i + 1) * 10),
                    .hang_mid_batch_for_sigkill = (i == 10),
                },
                static_cast<uint64_t>(i + 1),
                static_cast<uint64_t>((i + 1) * 1000)).has_value());
        }
    }

    int pipe_fds[2]{-1, -1};
    ASSERT_EQ(::pipe(pipe_fds), 0);

    const pid_t child_pid = ::fork();
    ASSERT_GE(child_pid, 0);

    if (child_pid == 0) {
        ::close(pipe_fds[0]);
        FailoverApp child_app{};
        child_app.ready_pipe_write_fd = pipe_fds[1];
        auto leader = nes::CommandProcessor<FailoverApp>::create(cfg, child_app);
        if (!leader) {
            ::_exit(10);
        }
        for (;;) {
            auto st = leader->step();
            if (!st || *st == nes::ProcessorStepStatus::Idle) {
                break;
            }
        }
        ::_exit(0);
    }

    ::close(pipe_fds[1]);
    char ready_byte = 0;
    ASSERT_EQ(::read(pipe_fds[0], &ready_byte, 1), 1);
    ::close(pipe_fds[0]);
    ASSERT_EQ(ready_byte, 'K');

    // Start Hot-Standby in parent while primary is still alive (stalled mid-command #10)
    FailoverApp parent_app{};
    auto standby = nes::StandbyNode<FailoverApp>::create(cfg, parent_app).value();
    ASSERT_EQ(standby.catch_up().value(), 10ULL); // Only batches 0..9 were committed!
    EXPECT_EQ(standby.last_command_index(), 9);

    // Must NOT promote while primary still holds flock!
    auto premature = standby.try_promote();
    ASSERT_TRUE(premature.has_value());
    EXPECT_FALSE(premature->has_value());

    // Kill primary abruptly with SIGKILL!
    ASSERT_EQ(::kill(child_pid, SIGKILL), 0);
    int wait_status = 0;
    ASSERT_EQ(::waitpid(child_pid, &wait_status, 0), child_pid);
    ASSERT_TRUE(WIFSIGNALED(wait_status));

    // Now Standby promotes: reclaims Appender ID 0, discards uncommitted command #10 batch,
    // emits LeaderPromoted (batch 10), and executes commands 10..19 cleanly (batches 11..20)!
    auto promoted_res = standby.try_promote();
    ASSERT_TRUE(promoted_res.has_value());
    ASSERT_TRUE(promoted_res->has_value());
    auto new_leader = std::move(**promoted_res);

    EXPECT_EQ(new_leader.incarnation(), 2ULL);
    EXPECT_EQ(new_leader.last_command_index(), 9);

    while (new_leader.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    // Expected sum of 10 + 20 + ... + 200 = 2100 across 20 commands, zero loss, zero duplicates!
    EXPECT_EQ(new_leader.state().count, 20ULL);
    EXPECT_EQ(new_leader.state().total, 2100);
    EXPECT_EQ(new_leader.last_command_index(), 19);
    EXPECT_EQ(new_leader.next_batch_index(), 21); // 20 commands + 1 LeaderPromoted batch

    // Independent full replay & workspace invariant verifier must agree 100%!
    auto replay = nes::ReplayHarness<FailoverApp>::replay_events(cfg, parent_app).value();
    EXPECT_EQ(replay.app_state_digest, new_leader.state_digest());
    EXPECT_EQ(replay.full_engine_digest, new_leader.full_digest());

    auto ver = nes::LogVerifier::verify_workspace(cfg).value();
    EXPECT_TRUE(ver.ok) << (ver.errors.empty() ? "" : ver.errors.front());
}

TEST(FailoverMultiprocessTest, SigstopPausedPrimaryNeverAllowsSplitBrainTakeover) {
    nes::test::TempWorkspace ws{"mp_failover_sigstop"};
    const auto cfg = ws.small_config();

    int ready_pipe[2]{-1, -1};
    int exit_pipe[2]{-1, -1};
    ASSERT_EQ(::pipe(ready_pipe), 0);
    ASSERT_EQ(::pipe(exit_pipe), 0);

    const pid_t child_pid = ::fork();
    ASSERT_GE(child_pid, 0);

    if (child_pid == 0) {
        ::close(ready_pipe[0]);
        ::close(exit_pipe[1]);
        FailoverApp app{};
        auto leader = nes::CommandProcessor<FailoverApp>::create(cfg, app);
        if (!leader) {
            ::_exit(11);
        }
        const char r = 'R';
        if (::write(ready_pipe[1], &r, 1) != 1) {
            ::_exit(12);
        }
        ::close(ready_pipe[1]);

        char done = 0;
        if (::read(exit_pipe[0], &done, 1) != 1) {
            ::_exit(13);
        }
        ::close(exit_pipe[0]);
        ::_exit(0);
    }

    ::close(ready_pipe[1]);
    ::close(exit_pipe[0]);
    char tok = 0;
    ASSERT_EQ(::read(ready_pipe[0], &tok, 1), 1);
    ::close(ready_pipe[0]);
    ASSERT_EQ(tok, 'R');

    // Freeze child with SIGSTOP (simulating severe VM/GC/page-fault stall where process is alive)
    ASSERT_EQ(::kill(child_pid, SIGSTOP), 0);
    int stopped_st = 0;
    ASSERT_EQ(::waitpid(child_pid, &stopped_st, WUNTRACED), child_pid);
    ASSERT_TRUE(WIFSTOPPED(stopped_st));

    // Standby MUST refuse to steal leadership while stopped child still holds kernel flock!
    FailoverApp standby_app{};
    auto standby = nes::StandbyNode<FailoverApp>::create(cfg, standby_app).value();
    auto attempt = standby.try_promote();
    ASSERT_TRUE(attempt.has_value());
    EXPECT_FALSE(attempt->has_value());

    // Resume child with SIGCONT and tell it to exit cleanly
    ASSERT_EQ(::kill(child_pid, SIGCONT), 0);
    const char quit = 'Q';
    ASSERT_EQ(::write(exit_pipe[1], &quit, 1), 1);
    ::close(exit_pipe[1]);

    int exit_st = 0;
    ASSERT_EQ(::waitpid(child_pid, &exit_st, 0), child_pid);
    ASSERT_TRUE(WIFEXITED(exit_st));
    EXPECT_EQ(WEXITSTATUS(exit_st), 0);

    // After genuine child exit, Standby promotes immediately!
    auto promoted = standby.try_promote();
    ASSERT_TRUE(promoted.has_value());
    EXPECT_TRUE(promoted->has_value());
}

} // namespace
