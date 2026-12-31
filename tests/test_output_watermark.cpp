#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <map>
#include <unistd.h>
#include <vector>

#include "nes/nes.hpp"
#include "test_helper.hpp"

namespace {

struct RouteOrderCmd {
    static constexpr uint32_t kMsgType = 40;
    static constexpr uint16_t kPayloadVersion = 1;
    uint64_t order_id{0};
    uint64_t cl_ord_id{0};
};

struct OrderCreatedEvt {
    static constexpr uint32_t kMsgType = 140;
    static constexpr uint16_t kPayloadVersion = 1;
    uint64_t order_id{0};
    uint64_t cl_ord_id{0};
};

struct RouterApp {
    struct State {
        std::map<uint64_t, uint64_t> order_to_cl{};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<OrderCreatedEvt>(frame)) {
            st.order_to_cl[e->order_id] = e->cl_ord_id;
        }
    }

    nes::Result<void> process_command(
        const State&,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<RouterApp>& emitter) {
        auto c = nes::decode_trivial<RouteOrderCmd>(cmd);
        if (!c) return std::unexpected(c.error());
        return emitter.emit(OrderCreatedEvt{c->order_id, c->cl_ord_id});
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<RouterApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_u64(st.order_to_cl.size()); !r) return r;
        for (const auto& [oid, cl] : st.order_to_cl) {
            if (auto r = w.write_u64(oid); !r) return r;
            if (auto r = w.write_u64(cl); !r) return r;
        }
        return {};
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        st.order_to_cl.clear();
        auto n = r.read_u64();
        if (!n) return std::unexpected(n.error());
        for (uint64_t i = 0; i < *n; ++i) {
            auto oid = r.read_u64();
            auto cl = r.read_u64();
            if (!oid || !cl) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
            st.order_to_cl[*oid] = *cl;
        }
        return {};
    }

    void reset_state(State& st) noexcept { st.order_to_cl.clear(); }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0x444ULL};
        for (const auto& [oid, cl] : st.order_to_cl) {
            h.update_u64(oid);
            h.update_u64(cl);
        }
        return h.digest();
    }
};

struct MockExchangeGatewayHandler {
    bool backpressure{false};
    uint64_t replay_callbacks{0};
    std::map<uint64_t, uint64_t> local_routing_map{};
    std::vector<uint64_t> live_sent_orders{};

    void on_replay_batch(const nes::OutputBatchView& batch) noexcept {
        ++replay_callbacks;
        for (const auto& f : batch.events) {
            if (auto e = nes::decode_trivial<OrderCreatedEvt>(f)) {
                local_routing_map[e->order_id] = e->cl_ord_id;
            }
        }
    }

    nes::Result<nes::OutputVerdict> on_live_batch(const nes::OutputBatchView& batch) {
        if (backpressure) {
            return nes::OutputVerdict::BackpressureRetry;
        }
        for (const auto& f : batch.events) {
            if (auto e = nes::decode_trivial<OrderCreatedEvt>(f)) {
                local_routing_map[e->order_id] = e->cl_ord_id;
                live_sent_orders.push_back(e->order_id);
            }
        }
        return nes::OutputVerdict::Ack;
    }

    nes::Result<void> on_rebase_snapshot(
        const nes::SnapshotFileHeader&,
        nes::SnapshotReader& reader) {
        local_routing_map.clear();
        if (reader.exhausted()) {
            return {};
        }
        auto n = reader.read_u64();
        if (!n) return std::unexpected(n.error());
        for (uint64_t i = 0; i < *n; ++i) {
            auto oid = reader.read_u64();
            auto cl = reader.read_u64();
            if (!oid || !cl) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
            local_routing_map[*oid] = *cl;
        }
        return {};
    }
};

TEST(OutputWatermarkTest, DoubleBufferedCheckpointSurvivesTornSlotCorruption) {
    nes::test::TempWorkspace ws{"chk_slots"};
    const auto chk_path = ws.path() / "router.chk";

    {
        auto chk = nes::OutputCheckpointFile::open_rw(chk_path).value();
        EXPECT_EQ(chk.acked_batch_index(), -1);
        ASSERT_TRUE(chk.record_ack(10, 10, 1000, true).has_value()); // writes slot 0 (gen 1)
        ASSERT_TRUE(chk.record_ack(25, 25, 2000, true).has_value()); // writes slot 1 (gen 2)
    }

    // Corrupt slot 1 (bytes 64..127) simulating power loss mid-write of gen 2 ->
    // open_ro MUST automatically fall back to intact slot 0 (batch=10, gen=1)!
    {
        const int fd = ::open(chk_path.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        const uint64_t garbage = 0xDEAD'BEEF'CAFE'BABEULL;
        ASSERT_EQ(::pwrite(fd, &garbage, sizeof(garbage), 64 + 8), static_cast<ssize_t>(sizeof(garbage)));
        ::close(fd);
    }

    {
        auto ro = nes::OutputCheckpointFile::open_ro(chk_path);
        ASSERT_TRUE(ro.has_value());
        EXPECT_EQ(ro->acked_batch_index(), 10);
        EXPECT_EQ(ro->generation(), 1ULL);
    }

    // Corrupt slot 0 as well -> now BOTH slots are corrupt -> returns CheckpointCorrupt!
    {
        const int fd = ::open(chk_path.c_str(), O_RDWR);
        ASSERT_GE(fd, 0);
        const uint64_t garbage = 0xBAD0'BAD0'BAD0'BAD0ULL;
        ASSERT_EQ(::pwrite(fd, &garbage, sizeof(garbage), 8), static_cast<ssize_t>(sizeof(garbage)));
        ::close(fd);
    }
    auto both_bad = nes::OutputCheckpointFile::open_ro(chk_path);
    ASSERT_FALSE(both_bad.has_value());
    EXPECT_EQ(both_bad.error(), nes::ErrorCode::CheckpointCorrupt);
}

TEST(OutputWatermarkTest, ReplayVsLiveIsolationBackpressureRetryAndArchiveGapPolicies) {
    nes::test::TempWorkspace ws{"output_node"};
    const auto cfg = ws.small_config(true);

    RouterApp app{};
    auto proc = nes::CommandProcessor<RouterApp>::create(cfg, app).value();
    auto sender = nes::CommandSender::create(cfg, 1).value();

    for (uint64_t i = 1; i <= 5; ++i) {
        ASSERT_TRUE(sender.send(RouteOrderCmd{100 + i, 9000 + i}, i, i * 1000).has_value());
    }
    while (proc.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    // 1. Run stateful OutputNode up to batch 2, then simulate TCP backpressure on batch 3!
    {
        MockExchangeGatewayHandler h{};
        auto out = nes::OutputNode<MockExchangeGatewayHandler>::create(
            cfg,
            h,
            nes::OutputOptions{.name = "ems_gw", .skip_replay_batches = false}).value();

        EXPECT_EQ(out.step().value(), nes::OutputStepStatus::AckedLiveBatch); // batch 0 (order 101)
        EXPECT_EQ(out.step().value(), nes::OutputStepStatus::AckedLiveBatch); // batch 1 (order 102)
        EXPECT_EQ(out.step().value(), nes::OutputStepStatus::AckedLiveBatch); // batch 2 (order 103)

        h.backpressure = true;
        EXPECT_EQ(out.step().value(), nes::OutputStepStatus::Backpressured);  // batch 3 held!
        EXPECT_EQ(out.step().value(), nes::OutputStepStatus::Backpressured);  // still held at batch 3!
        EXPECT_EQ(out.acked_batch_index(), 2);
        EXPECT_EQ(h.live_sent_orders, (std::vector<uint64_t>{101, 102, 103}));
    }

    // 2. Restart stateful OutputNode: batches 0..2 MUST execute ONLY `on_replay_batch`
    //    (rebuilding local_routing_map with ZERO external duplicate sends!), while batches 3..4
    //    execute `on_live_batch`!
    {
        MockExchangeGatewayHandler h2{};
        auto out2 = nes::OutputNode<MockExchangeGatewayHandler>::create(
            cfg,
            h2,
            nes::OutputOptions{.name = "ems_gw", .skip_replay_batches = false}).value();

        ASSERT_EQ(out2.drain_available().value(), 2ULL);
        EXPECT_EQ(h2.replay_callbacks, 3ULL);
        EXPECT_EQ(h2.live_sent_orders, (std::vector<uint64_t>{104, 105})); // Zero duplicates of 101..103!
        EXPECT_EQ(h2.local_routing_map.size(), 5U);
        EXPECT_EQ(out2.acked_batch_index(), 4);
    }

    // 3. Stateless OutputNode (`skip_replay_batches = true`) jumps straight past acked watermark!
    ASSERT_TRUE(sender.send(RouteOrderCmd{106, 9006}, 6, 6000).has_value());
    ASSERT_EQ(proc.step().value(), nes::ProcessorStepStatus::ProcessedCommand);
    {
        MockExchangeGatewayHandler h3{};
        auto out3 = nes::OutputNode<MockExchangeGatewayHandler>::create(
            cfg,
            h3,
            nes::OutputOptions{.name = "ems_gw", .skip_replay_batches = true}).value();
        ASSERT_EQ(out3.drain_available().value(), 1ULL);
        EXPECT_EQ(h3.replay_callbacks, 0ULL);
        EXPECT_EQ(h3.live_sent_orders, (std::vector<uint64_t>{106}));
    }

    // 4. Missed live gap policy: create a second output `lagging_gw` acked only at batch 0,
    //    then snapshot & archive up to batch 6!
    {
        MockExchangeGatewayHandler lag_h{};
        auto lag_out = nes::OutputNode<MockExchangeGatewayHandler>::create(
            cfg,
            lag_h,
            nes::OutputOptions{.name = "lagging_gw"}).value();
        EXPECT_EQ(lag_out.step().value(), nes::OutputStepStatus::AckedLiveBatch); // acked = 0
    }

    auto arch = nes::SnapshotCoordinator<RouterApp>::create(cfg, app).value();
    (void)arch.catch_up().value();
    ASSERT_TRUE(arch.snapshot_and_archive_now().value().event_queue_archived);

    // HaltOnMissedLiveGap refuses startup when archived start_index (6) > acked (0) + 1
    {
        MockExchangeGatewayHandler lag_h2{};
        auto halted = nes::OutputNode<MockExchangeGatewayHandler>::create(
            cfg,
            lag_h2,
            nes::OutputOptions{
                .name              = "lagging_gw",
                .missed_gap_policy = nes::MissedGapPolicy::HaltOnMissedLiveGap,
            });
        ASSERT_FALSE(halted.has_value());
        EXPECT_EQ(halted.error(), nes::ErrorCode::MissedLiveOutputGap);
    }

    // SkipToLatest rebases onto snap_6.nes and resumes cleanly
    {
        MockExchangeGatewayHandler lag_h3{};
        auto skipped = nes::OutputNode<MockExchangeGatewayHandler>::create(
            cfg,
            lag_h3,
            nes::OutputOptions{
                .name              = "lagging_gw",
                .missed_gap_policy = nes::MissedGapPolicy::SkipToLatest,
            });
        ASSERT_TRUE(skipped.has_value());
        EXPECT_EQ(skipped->acked_batch_index(), 5);
        EXPECT_EQ(lag_h3.local_routing_map.size(), 6U);
    }
}

} // namespace
