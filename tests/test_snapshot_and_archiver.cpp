#include <gtest/gtest.h>

#include <array>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <vector>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

// 4 KiB payload so 32 KiB max_file_size rolls multiple queue files quickly for reclamation testing!
struct BulkTradeCmd {
    static constexpr uint32_t kMsgType = 50;
    static constexpr uint16_t kPayloadVersion = 1;

    int64_t notional{0};
    std::array<uint8_t, 3800> blob{};
};

struct BulkTradeEvt {
    static constexpr uint32_t kMsgType = 150;
    static constexpr uint16_t kPayloadVersion = 1;

    int64_t cumulative_notional{0};
    std::array<uint8_t, 3800> blob{};
};

struct ArchiverTestApp {
    struct State {
        int64_t total_notional{0};
        uint64_t trade_count{0};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<BulkTradeEvt>(frame)) {
            st.total_notional = e->cumulative_notional;
            ++st.trade_count;
        }
    }

    nes::Result<void> process_command(
        const State& st,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<ArchiverTestApp>& emitter) {
        auto c = nes::decode_trivial<BulkTradeCmd>(cmd);
        if (!c) return std::unexpected(c.error());
        BulkTradeEvt ev{};
        ev.cumulative_notional = st.total_notional + c->notional;
        ev.blob = c->blob;
        return emitter.emit(ev);
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<ArchiverTestApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_i64(st.total_notional); !r) return r;
        return w.write_u64(st.trade_count);
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        auto n = r.read_i64();
        auto c = r.read_u64();
        if (!n || !c) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        st.total_notional = *n;
        st.trade_count = *c;
        return {};
    }

    void reset_state(State& st) noexcept { st = State{}; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0x9988ULL};
        h.update_i64(st.total_notional);
        h.update_u64(st.trade_count);
        return h.digest();
    }
};

struct SimpleAckOutput {
    void on_replay_batch(const nes::OutputBatchView&) noexcept {}
    nes::Result<nes::OutputVerdict> on_live_batch(const nes::OutputBatchView&) {
        return nes::OutputVerdict::Ack;
    }
    nes::Result<void> on_rebase_snapshot(const nes::SnapshotFileHeader&, nes::SnapshotReader&) {
        return {};
    }
};

TEST(SnapshotAndArchiverTest, DualQueueReclamationColdBackupOutputPinAndSlowFollowerRebase) {
    nes::test::TempWorkspace ws{"snap_archiver"};
    const auto cold_dir = ws.path() / "cold_backup";

    // Small 32 KiB region & 32 KiB max_file_size so 40 x ~4 KiB messages roll ~5 files per queue!
    const auto cfg = nes::WorkspaceConfig{ws.path() / "live"}
                         .queue_geometry(32768, 4, 32768)
                         .archivable(true);

    ArchiverTestApp app{};
    auto proc = nes::CommandProcessor<ArchiverTestApp>::create(cfg, app).value();
    auto sender = nes::CommandSender::create(cfg, 1).value();

    // Start a slow follower positioned at batch 0 BEFORE archiving happens!
    auto slow_follower = nes::EventFollower<ArchiverTestApp>::create(cfg, app).value();
    ASSERT_EQ(slow_follower.step().value(), nes::FollowerStepStatus::EndOfStream);

    // Start a pinned output that initially only ACKs batches 0..9!
    SimpleAckOutput pin_handler{};
    auto pinned_out = nes::OutputNode<SimpleAckOutput>::create(
        cfg,
        pin_handler,
        nes::OutputOptions{.name = "critical_ems"}).value();

    for (int i = 1; i <= 40; ++i) {
        BulkTradeCmd cmd{};
        cmd.notional = i * 100;
        cmd.blob.fill(static_cast<uint8_t>(i));
        ASSERT_TRUE(sender.send(cmd, static_cast<uint64_t>(i), static_cast<uint64_t>(i * 1000)).has_value());
    }
    while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    // Advance pinned_out ONLY to batch 9 (10 batches)
    for (int i = 0; i < 10; ++i) {
        ASSERT_EQ(pinned_out.step().value(), nes::OutputStepStatus::AckedLiveBatch);
    }
    EXPECT_EQ(pinned_out.acked_batch_index(), 9);

    // Start SnapshotCoordinator with interval=10, keep_snapshots=2, pinned to "critical_ems"
    auto coord = nes::SnapshotCoordinator<ArchiverTestApp>::create(
        cfg,
        app,
        nes::ArchiverOptions{
            .snapshot_interval_batches = 10,
            .keep_snapshots            = 2,
            .reclaim_disk_files        = true,
            .cold_archive_dir          = cold_dir,
            .pinned_output_names       = {"critical_ems"},
        }).value();

    // Duplicate archiver must fail with ArchiverBusy!
    auto dup_coord = nes::SnapshotCoordinator<ArchiverTestApp>::create(cfg, app);
    ASSERT_FALSE(dup_coord.has_value());
    EXPECT_EQ(dup_coord.error(), nes::ErrorCode::ArchiverBusy);

    // Coordinator catches up all 40 batches (saving snap_10, snap_20, snap_30, snap_40),
    // BUT because critical_ems only acked batch 9 (next needed = 10), archiving MUST stop at 10!
    ASSERT_EQ(coord.catch_up().value(), 40ULL);
    EXPECT_EQ(coord.last_snapshot_batch_index(), 40);
    EXPECT_EQ(coord.last_archived_event_index(), 10);

    // Now let critical_ems drain all remaining batches up to 39, then archive again!
    ASSERT_EQ(pinned_out.drain_available().value(), 30ULL);
    EXPECT_EQ(pinned_out.acked_batch_index(), 39);

    auto rep = coord.snapshot_and_archive_now().value();
    EXPECT_TRUE(rep.event_queue_archived);
    EXPECT_EQ(rep.archived_event_batch_index, 40);
    EXPECT_EQ(rep.archived_command_index, 40);
    EXPECT_GT(rep.reclaimed_event_files, 0);
    EXPECT_GT(rep.reclaimed_command_files, 0);

    // Cold backup directory contains archived queue files & snapshots
    EXPECT_TRUE(std::filesystem::exists(cold_dir / "snaps" / "snap_40.nes"));
    EXPECT_TRUE(std::filesystem::exists(cold_dir / cfg.get_event_queue_name()));
    EXPECT_TRUE(std::filesystem::exists(cold_dir / cfg.get_command_queue_name()));

    // Snapshot GC kept at most 2 latest snapshots in live snaps/
    nes::SnapshotStore snap_store{cfg.snaps_dir()};
    auto remaining_snaps = snap_store.list_snapshots().value();
    EXPECT_LE(remaining_snaps.size(), 2U);
    EXPECT_EQ(remaining_snaps.back().next_batch_index, 40);

    // Slow follower (still sitting at archived batch 0!) now polls:
    // MUST automatically detect PollStatus::Archived, load snap_40.nes, and match Leader digest 100%!
    auto slow_step = slow_follower.step();
    ASSERT_TRUE(slow_step.has_value());
    EXPECT_EQ(*slow_step, nes::FollowerStepStatus::RebasedSnapshot);
    EXPECT_EQ(slow_follower.next_batch_index(), 40);
    EXPECT_EQ(slow_follower.state_digest(), proc.state_digest());
    EXPECT_EQ(slow_follower.full_digest(), proc.full_digest());

    // Add 5 more live trades (41..45) and verify slow_follower seamlessly tracks new deltas too!
    for (int i = 41; i <= 45; ++i) {
        BulkTradeCmd cmd{};
        cmd.notional = i * 100;
        ASSERT_TRUE(sender.send(cmd, static_cast<uint64_t>(i), static_cast<uint64_t>(i * 1000)).has_value());
    }
    while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    ASSERT_EQ(slow_follower.catch_up().value(), 5ULL);
    EXPECT_EQ(slow_follower.full_digest(), proc.full_digest());

    auto ver = nes::LogVerifier::verify_workspace(cfg).value();
    EXPECT_TRUE(ver.ok) << (ver.errors.empty() ? "" : ver.errors.front());
}

} // namespace
