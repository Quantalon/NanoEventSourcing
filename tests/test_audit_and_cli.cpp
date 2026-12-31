#include <gtest/gtest.h>

#include <cstdlib>
#include <fcntl.h>
#include <filesystem>
#include <format>
#include <string>
#include <sys/wait.h>
#include <unistd.h>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

struct TradeCmd {
    static constexpr uint32_t kMsgType = 70;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t qty{0};
};

struct TradeScoredEvt {
    static constexpr uint32_t kMsgType = 170;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t score{0};
};

struct StrategyApp {
    int64_t fee_multiplier{1}; // V1 = 1, V2 = 2 for backtest regression diff testing

    struct State {
        int64_t total_score{0};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<TradeScoredEvt>(frame)) {
            st.total_score += e->score;
        }
    }

    nes::Result<void> process_command(
        const State&,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<StrategyApp>& emitter) {
        auto c = nes::decode_trivial<TradeCmd>(cmd);
        if (!c) return std::unexpected(c.error());
        return emitter.emit(TradeScoredEvt{c->qty * fee_multiplier});
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<StrategyApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        return w.write_i64(st.total_score);
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        auto s = r.read_i64();
        if (!s) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        st.total_score = *s;
        return {};
    }

    void reset_state(State& st) noexcept { st = State{}; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0xABCDULL};
        h.update_i64(st.total_score);
        return h.digest();
    }
};

#if defined(NES_CTL_BIN_PATH)
int run_cli(const std::string& args) {
    const std::string cmd = std::format("\"{}\" {} >/dev/null 2>&1", NES_CTL_BIN_PATH, args);
    const int rc = std::system(cmd.c_str());
    if (rc < 0 || !WIFEXITED(rc)) {
        return -1;
    }
    return WEXITSTATUS(rc);
}
#endif

TEST(AuditAndCliTest, CausalLookupO1AndPostPromotionBinarySearchPlusBacktestDiff) {
    nes::test::TempWorkspace ws{"audit_backtest"};
    const auto live_dir = ws.path() / "live";
    const auto cfg = nes::WorkspaceConfig{live_dir}.queue_geometry(32768, 4, 65536).archivable(true);

    StrategyApp app_v1{.fee_multiplier = 1};
    auto sender = nes::CommandSender::create(cfg, 1).value();

    // Leader 1 processes commands 0..4
    {
        auto leader1 = nes::CommandProcessor<StrategyApp>::create(cfg, app_v1).value();
        for (int i = 0; i < 5; ++i) {
            ASSERT_TRUE(sender.send(TradeCmd{(i + 1) * 10}, static_cast<uint64_t>(i + 1), 1000 + i).has_value());
        }
        while (leader1.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}
    }

    // Standby promotes -> inserts LeaderPromoted batch at batch_index=5 (shifting batch indices!)
    {
        auto standby = nes::StandbyNode<StrategyApp>::create(cfg, app_v1).value();
        (void)standby.catch_up().value();
        auto leader2 = std::move(*standby.try_promote().value());
        for (int i = 5; i < 10; ++i) {
            ASSERT_TRUE(sender.send(TradeCmd{(i + 1) * 10}, static_cast<uint64_t>(i + 1), 2000 + i).has_value());
        }
        while (leader2.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}
    }

    // Verify CausalLookup hits exact batch for EVERY command 0..9 before & after LeaderPromoted!
    {
        auto evt_reader =
            mmapq::IndexedBatchReader::create(live_dir, cfg.get_event_queue_name()).value();
        for (int64_t cmd_i = 0; cmd_i < 10; ++cmd_i) {
            auto batch = nes::CausalLookup::find_batch_by_command_index(evt_reader, cmd_i, true);
            ASSERT_TRUE(batch.has_value()) << "Failed at cmd_i=" << cmd_i;
            EXPECT_EQ(batch->command_index, cmd_i);
            EXPECT_FALSE(batch->is_leader_promotion_batch);
            const int64_t expected_batch_idx = (cmd_i < 5) ? cmd_i : (cmd_i + 1);
            EXPECT_EQ(batch->batch_index, expected_batch_idx);
        }
        auto missing = nes::CausalLookup::find_batch_by_command_index(evt_reader, 999, true);
        ASSERT_FALSE(missing.has_value());
        EXPECT_EQ(missing.error(), nes::ErrorCode::CausalTargetNotFound);
    }

    // Backtesting V1 against recorded traffic -> 100% identical!
    auto diff_same = nes::ReplayHarness<StrategyApp>::backtest_commands_and_diff(
        cfg,
        app_v1,
        ws.path() / "sb_v1").value();
    EXPECT_TRUE(diff_same.identical) << diff_same.diff_description;
    EXPECT_EQ(diff_same.commands_replayed, 10ULL);

    // Backtesting modified rule V2 (`fee_multiplier = 2`) -> detects exact divergence at cmd 0!
    StrategyApp app_v2{.fee_multiplier = 2};
    auto diff_v2 = nes::ReplayHarness<StrategyApp>::backtest_commands_and_diff(
        cfg,
        app_v2,
        ws.path() / "sb_v2").value();
    EXPECT_FALSE(diff_v2.identical);
    EXPECT_EQ(diff_v2.first_diff_batch_index, 0);

#if defined(NES_CTL_BIN_PATH)
    // Trace live commands & batches BEFORE archiving trims old history
    EXPECT_EQ(run_cli(std::format("status \"{}\"", live_dir.string())), 0);
    EXPECT_EQ(run_cli(std::format("trace \"{}\" --cmd 7", live_dir.string())), 0);
    EXPECT_EQ(run_cli(std::format("trace \"{}\" --batch 5", live_dir.string())), 0);
#endif

    // Save a snapshot (without reclaiming/archiving, or archiving up to 11) so export/import/verify covers snapshots too
    {
        auto coord = nes::SnapshotCoordinator<StrategyApp>::create(cfg, app_v1).value();
        (void)coord.catch_up().value();
        ASSERT_TRUE(coord.snapshot_and_archive_now().value().snapshot_saved);
    }

#if defined(NES_CTL_BIN_PATH)
    // Exercise nes-ctl status, verify, export, import, and release-leader!
    EXPECT_EQ(run_cli(std::format("status \"{}\"", live_dir.string())), 0);
    EXPECT_EQ(run_cli(std::format("verify \"{}\" --check-crc --check-snaps", live_dir.string())), 0);

    const auto backup_dir = ws.path() / "cli_backup";
    const auto restored_dir = ws.path() / "cli_restored";
    EXPECT_EQ(
        run_cli(std::format("export \"{}\" --out \"{}\"", live_dir.string(), backup_dir.string())),
        0);
    EXPECT_EQ(
        run_cli(
            std::format("import \"{}\" --dest \"{}\"", backup_dir.string(), restored_dir.string())),
        0);
    EXPECT_EQ(run_cli(std::format("verify \"{}\"", restored_dir.string())), 0);

    // While a live leader holds leader.lock, `nes-ctl release-leader --force` MUST refuse (rc == 2)!
    {
        auto live_leader = nes::CommandProcessor<StrategyApp>::create(cfg, app_v1).value();
        EXPECT_EQ(
            run_cli(std::format("release-leader \"{}\" --force", live_dir.string())),
            2);
    }
    // Once leader has exited, `nes-ctl release-leader --force` succeeds (rc == 0)!
    EXPECT_EQ(run_cli(std::format("release-leader \"{}\" --force", live_dir.string())), 0);
#endif

    // Corrupt a byte inside snap_11.nes and confirm LogVerifier catches SnapshotCorrupt!
    const auto snap_file = cfg.snaps_dir() / "snap_11.nes";
    ASSERT_TRUE(std::filesystem::exists(snap_file));
    {
        const int fd = ::open(snap_file.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        uint8_t b = 0;
        ASSERT_EQ(::pread(fd, &b, 1, 60), 1);
        b ^= 0xFFU;
        ASSERT_EQ(::pwrite(fd, &b, 1, 60), 1);
        ::close(fd);
    }
    auto bad_ver = nes::LogVerifier::verify_workspace(cfg).value();
    EXPECT_FALSE(bad_ver.ok);
#if defined(NES_CTL_BIN_PATH)
    EXPECT_EQ(run_cli(std::format("verify \"{}\"", live_dir.string())), 1);
#endif
}

} // namespace
