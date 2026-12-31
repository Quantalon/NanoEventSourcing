#include <algorithm>
#include <cstdint>
#include <filesystem>
#include <format>
#include <map>
#include <print>
#include <vector>

#include <unistd.h>

#include "nes/nes.hpp"

namespace {

// ── Securities Trading Middle-Office Commands ──────────────────────────────
enum class Side : uint8_t {
    Buy  = 1,
    Sell = 2,
};

struct AllocateAccountCmd {
    static constexpr uint32_t kMsgType = 10;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t account_id{0};
    int64_t  cash_cents{0};
    uint32_t symbol_id{0};
    int64_t  position_qty{0};
};

struct PlaceOrderCmd {
    static constexpr uint32_t kMsgType = 11;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t client_order_id{0};
    uint64_t account_id{0};
    uint32_t symbol_id{0};
    uint8_t  side{static_cast<uint8_t>(Side::Buy)};
    uint8_t  pad[3]{};
    int64_t  price_cents{0};
    int64_t  qty{0};
    uint64_t gtd_expire_ns{0}; // >0 schedules deterministic GTD expiration timer
};

struct ExecutionFillCmd {
    static constexpr uint32_t kMsgType = 12;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t order_id{0};
    int64_t  fill_price_cents{0};
    int64_t  fill_qty{0};
};

// ── Domain Events ──────────────────────────────────────────────────────────
struct AccountAllocatedEvt {
    static constexpr uint32_t kMsgType = 110;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t account_id{0};
    int64_t  cash_cents{0};
    uint32_t symbol_id{0};
    uint32_t pad{0};
    int64_t  position_qty{0};
};

struct OrderAcceptedEvt {
    static constexpr uint32_t kMsgType = 111;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t order_id{0};
    uint64_t client_order_id{0};
    uint64_t account_id{0};
    uint32_t symbol_id{0};
    uint8_t  side{0};
    uint8_t  pad[3]{};
    int64_t  price_cents{0};
    int64_t  qty{0};
    int64_t  frozen_cash_cents{0};
    int64_t  frozen_position_qty{0};
};

struct OrderRejectedEvt {
    static constexpr uint32_t kMsgType = 112;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t client_order_id{0};
    uint64_t account_id{0};
    uint32_t reject_code{0};
    uint32_t pad{0};
};

struct OrderFilledEvt {
    static constexpr uint32_t kMsgType = 113;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t order_id{0};
    int64_t  fill_price_cents{0};
    int64_t  fill_qty{0};
    int64_t  released_frozen_cash_cents{0};
};

struct OrderExpiredEvt {
    static constexpr uint32_t kMsgType = 114;
    static constexpr uint16_t kPayloadVersion = 1;

    uint64_t order_id{0};
    int64_t  canceled_qty{0};
    int64_t  unfrozen_cash_cents{0};
    int64_t  unfrozen_position_qty{0};
};

// ── Middle-Office Deterministic Application ────────────────────────────────
class TradingMiddleOfficeApp {
public:
    static constexpr uint32_t kTimerTypeGtdExpire = 1U;
    static constexpr uint64_t kGtdTimerDomain = 1ULL << 48U;

    struct Account {
        int64_t available_cash{0};
        int64_t frozen_cash{0};
        std::map<uint32_t, int64_t> available_pos{};
        std::map<uint32_t, int64_t> frozen_pos{};
    };

    struct LiveOrder {
        uint64_t order_id{0};
        uint64_t client_order_id{0};
        uint64_t account_id{0};
        uint32_t symbol_id{0};
        Side     side{Side::Buy};
        int64_t  price_cents{0};
        int64_t  open_qty{0};
        bool     has_gtd_timer{false};
    };

    struct State {
        uint64_t next_order_id{10001};
        uint64_t rejected_orders{0};
        std::map<uint64_t, Account> accounts{};
        std::map<uint64_t, LiveOrder> live_orders{};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        switch (frame.msg_type()) {
            case AccountAllocatedEvt::kMsgType: {
                if (auto e = nes::decode_trivial<AccountAllocatedEvt>(frame)) {
                    auto& acc = st.accounts[e->account_id];
                    acc.available_cash += e->cash_cents;
                    if (e->symbol_id != 0U) {
                        acc.available_pos[e->symbol_id] += e->position_qty;
                    }
                }
                break;
            }
            case OrderAcceptedEvt::kMsgType: {
                if (auto e = nes::decode_trivial<OrderAcceptedEvt>(frame)) {
                    st.next_order_id = std::max<uint64_t>(st.next_order_id, e->order_id + 1U);
                    auto& acc = st.accounts[e->account_id];
                    acc.available_cash -= e->frozen_cash_cents;
                    acc.frozen_cash += e->frozen_cash_cents;
                    if (e->frozen_position_qty > 0) {
                        acc.available_pos[e->symbol_id] -= e->frozen_position_qty;
                        acc.frozen_pos[e->symbol_id] += e->frozen_position_qty;
                    }
                    st.live_orders[e->order_id] = LiveOrder{
                        .order_id        = e->order_id,
                        .client_order_id = e->client_order_id,
                        .account_id      = e->account_id,
                        .symbol_id       = e->symbol_id,
                        .side            = static_cast<Side>(e->side),
                        .price_cents     = e->price_cents,
                        .open_qty        = e->qty,
                    };
                }
                break;
            }
            case OrderRejectedEvt::kMsgType: {
                ++st.rejected_orders;
                break;
            }
            case OrderFilledEvt::kMsgType: {
                if (auto e = nes::decode_trivial<OrderFilledEvt>(frame)) {
                    auto it = st.live_orders.find(e->order_id);
                    if (it == st.live_orders.end()) {
                        return;
                    }
                    auto& ord = it->second;
                    auto& acc = st.accounts[ord.account_id];
                    const int64_t exec_notional = e->fill_price_cents * e->fill_qty;
                    if (ord.side == Side::Buy) {
                        acc.frozen_cash -= e->released_frozen_cash_cents;
                        // Refund price improvement if filled below limit price
                        acc.available_cash += (e->released_frozen_cash_cents - exec_notional);
                        acc.available_pos[ord.symbol_id] += e->fill_qty;
                    } else {
                        acc.frozen_pos[ord.symbol_id] -= e->fill_qty;
                        acc.available_cash += exec_notional;
                    }
                    ord.open_qty -= e->fill_qty;
                    if (ord.open_qty <= 0) {
                        st.live_orders.erase(it);
                    }
                }
                break;
            }
            case OrderExpiredEvt::kMsgType: {
                if (auto e = nes::decode_trivial<OrderExpiredEvt>(frame)) {
                    auto it = st.live_orders.find(e->order_id);
                    if (it == st.live_orders.end()) {
                        return;
                    }
                    auto& acc = st.accounts[it->second.account_id];
                    acc.frozen_cash -= e->unfrozen_cash_cents;
                    acc.available_cash += e->unfrozen_cash_cents;
                    if (e->unfrozen_position_qty > 0) {
                        acc.frozen_pos[it->second.symbol_id] -= e->unfrozen_position_qty;
                        acc.available_pos[it->second.symbol_id] += e->unfrozen_position_qty;
                    }
                    st.live_orders.erase(it);
                }
                break;
            }
            default:
                break;
        }
    }

    nes::Result<void> process_command(
        const State& st,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<TradingMiddleOfficeApp>& emitter) {
        switch (cmd.msg_type()) {
            case AllocateAccountCmd::kMsgType: {
                auto c = nes::decode_trivial<AllocateAccountCmd>(cmd);
                if (!c) return std::unexpected(c.error());
                return emitter.emit(AccountAllocatedEvt{
                    .account_id   = c->account_id,
                    .cash_cents   = c->cash_cents,
                    .symbol_id    = c->symbol_id,
                    .position_qty = c->position_qty,
                });
            }
            case PlaceOrderCmd::kMsgType: {
                auto c = nes::decode_trivial<PlaceOrderCmd>(cmd);
                if (!c) return std::unexpected(c.error());
                auto acc_it = st.accounts.find(c->account_id);
                if (acc_it == st.accounts.end() || c->qty <= 0 || c->price_cents <= 0) {
                    return emitter.emit(OrderRejectedEvt{
                        .client_order_id = c->client_order_id,
                        .account_id      = c->account_id,
                        .reject_code     = 1,
                    });
                }

                const auto& acc = acc_it->second;
                const auto side = static_cast<Side>(c->side);
                int64_t freeze_cash = 0;
                int64_t freeze_pos = 0;

                if (side == Side::Buy) {
                    freeze_cash = c->price_cents * c->qty;
                    if (acc.available_cash < freeze_cash) {
                        return emitter.emit(OrderRejectedEvt{
                            .client_order_id = c->client_order_id,
                            .account_id      = c->account_id,
                            .reject_code     = 2, // Insufficient funds
                        });
                    }
                } else {
                    freeze_pos = c->qty;
                    auto pos_it = acc.available_pos.find(c->symbol_id);
                    const int64_t avail_qty = pos_it != acc.available_pos.end() ? pos_it->second : 0;
                    if (avail_qty < freeze_pos) {
                        return emitter.emit(OrderRejectedEvt{
                            .client_order_id = c->client_order_id,
                            .account_id      = c->account_id,
                            .reject_code     = 3, // Insufficient position
                        });
                    }
                }

                const uint64_t assigned_id = st.next_order_id;
                if (auto r = emitter.emit(OrderAcceptedEvt{
                        .order_id            = assigned_id,
                        .client_order_id     = c->client_order_id,
                        .account_id          = c->account_id,
                        .symbol_id           = c->symbol_id,
                        .side                = c->side,
                        .price_cents         = c->price_cents,
                        .qty                 = c->qty,
                        .frozen_cash_cents   = freeze_cash,
                        .frozen_position_qty = freeze_pos,
                    });
                    !r) {
                    return r;
                }

                if (c->gtd_expire_ns > 0ULL) {
                    return emitter.schedule_one_shot(
                        kGtdTimerDomain | assigned_id,
                        c->gtd_expire_ns,
                        kTimerTypeGtdExpire,
                        assigned_id,
                        c->account_id);
                }
                return {};
            }
            case ExecutionFillCmd::kMsgType: {
                auto c = nes::decode_trivial<ExecutionFillCmd>(cmd);
                if (!c) return std::unexpected(c.error());
                auto it = st.live_orders.find(c->order_id);
                if (it == st.live_orders.end() || c->fill_qty <= 0 ||
                    c->fill_qty > it->second.open_qty) {
                    return {};
                }
                const auto& ord = it->second;
                const int64_t release_cash =
                    ord.side == Side::Buy ? (ord.price_cents * c->fill_qty) : 0;
                const bool will_close = (c->fill_qty == ord.open_qty);
                if (auto r = emitter.emit(OrderFilledEvt{
                        .order_id                   = ord.order_id,
                        .fill_price_cents           = c->fill_price_cents,
                        .fill_qty                   = c->fill_qty,
                        .released_frozen_cash_cents = release_cash,
                    });
                    !r) {
                    return r;
                }
                if (will_close) {
                    (void)emitter.cancel_timer(kGtdTimerDomain | ord.order_id);
                }
                return {};
            }
            default:
                return {};
        }
    }

    nes::Result<void> on_timer(
        const State& st,
        const nes::TimerContext&,
        const nes::TimerEntry& timer,
        nes::EventEmitter<TradingMiddleOfficeApp>& emitter) {
        if (timer.timer_type == kTimerTypeGtdExpire) {
            const uint64_t order_id = timer.user_data_0;
            auto it = st.live_orders.find(order_id);
            if (it == st.live_orders.end()) {
                return {};
            }
            const auto& ord = it->second;
            const int64_t unfreeze_cash =
                ord.side == Side::Buy ? (ord.price_cents * ord.open_qty) : 0;
            const int64_t unfreeze_pos = ord.side == Side::Sell ? ord.open_qty : 0;
            return emitter.emit(OrderExpiredEvt{
                .order_id              = ord.order_id,
                .canceled_qty          = ord.open_qty,
                .unfrozen_cash_cents   = unfreeze_cash,
                .unfrozen_position_qty = unfreeze_pos,
            });
        }
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        if (auto r = w.write_u64(st.next_order_id); !r) return r;
        if (auto r = w.write_u64(st.rejected_orders); !r) return r;
        if (auto r = w.write_u64(st.accounts.size()); !r) return r;
        for (const auto& [aid, acc] : st.accounts) {
            if (auto r = w.write_u64(aid); !r) return r;
            if (auto r = w.write_i64(acc.available_cash); !r) return r;
            if (auto r = w.write_i64(acc.frozen_cash); !r) return r;
            if (auto r = w.write_u64(acc.available_pos.size()); !r) return r;
            for (const auto& [sym, qty] : acc.available_pos) {
                if (auto r = w.write_u32(sym); !r) return r;
                if (auto r = w.write_i64(qty); !r) return r;
            }
            if (auto r = w.write_u64(acc.frozen_pos.size()); !r) return r;
            for (const auto& [sym, qty] : acc.frozen_pos) {
                if (auto r = w.write_u32(sym); !r) return r;
                if (auto r = w.write_i64(qty); !r) return r;
            }
        }
        if (auto r = w.write_u64(st.live_orders.size()); !r) return r;
        for (const auto& [oid, ord] : st.live_orders) {
            if (auto r = w.write_u64(oid); !r) return r;
            if (auto r = w.write_trivial(ord); !r) return r;
        }
        return {};
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) {
        reset_state(st);
        auto next_id = r.read_u64();
        auto rej = r.read_u64();
        auto acc_cnt = r.read_u64();
        if (!next_id || !rej || !acc_cnt) {
            return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        }
        st.next_order_id = *next_id;
        st.rejected_orders = *rej;
        for (uint64_t i = 0; i < *acc_cnt; ++i) {
            auto aid = r.read_u64();
            auto avail_c = r.read_i64();
            auto froz_c = r.read_i64();
            auto ap_cnt = r.read_u64();
            if (!aid || !avail_c || !froz_c || !ap_cnt) {
                return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
            }
            Account acc{};
            acc.available_cash = *avail_c;
            acc.frozen_cash = *froz_c;
            for (uint64_t j = 0; j < *ap_cnt; ++j) {
                auto sym = r.read_u32();
                auto qty = r.read_i64();
                if (!sym || !qty) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
                acc.available_pos[*sym] = *qty;
            }
            auto fp_cnt = r.read_u64();
            if (!fp_cnt) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
            for (uint64_t j = 0; j < *fp_cnt; ++j) {
                auto sym = r.read_u32();
                auto qty = r.read_i64();
                if (!sym || !qty) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
                acc.frozen_pos[*sym] = *qty;
            }
            st.accounts[*aid] = std::move(acc);
        }
        auto ord_cnt = r.read_u64();
        if (!ord_cnt) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        for (uint64_t i = 0; i < *ord_cnt; ++i) {
            auto oid = r.read_u64();
            auto ord = r.read_trivial<LiveOrder>();
            if (!oid || !ord) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
            st.live_orders[*oid] = *ord;
        }
        return {};
    }

    void reset_state(State& st) noexcept { st = State{}; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{0x4F4D'534D'4944'3031ULL};
        h.update_u64(st.next_order_id);
        h.update_u64(st.rejected_orders);
        for (const auto& [aid, acc] : st.accounts) {
            h.update_u64(aid);
            h.update_i64(acc.available_cash);
            h.update_i64(acc.frozen_cash);
            for (const auto& [sym, qty] : acc.available_pos) {
                h.update_u32(sym);
                h.update_i64(qty);
            }
            for (const auto& [sym, qty] : acc.frozen_pos) {
                h.update_u32(sym);
                h.update_i64(qty);
            }
        }
        for (const auto& [oid, ord] : st.live_orders) {
            h.update_u64(oid);
            h.update_u64(ord.client_order_id);
            h.update_i64(ord.open_qty);
        }
        return h.digest();
    }
};

static_assert(nes::EventSourcedApp<TradingMiddleOfficeApp>);

// ── Exchange Order Router Output Handler (Watermark-Protected External I/O) ─
struct ExchangeRouterOutput {
    std::vector<uint64_t> externally_routed_orders{};
    std::vector<uint64_t> externally_routed_cancels{};

    void on_replay_batch(const nes::OutputBatchView&) noexcept {
        // Replay never emits network orders to the exchange!
    }

    nes::Result<nes::OutputVerdict> on_live_batch(const nes::OutputBatchView& batch) {
        for (const auto& frame : batch.events) {
            if (frame.msg_type() == OrderAcceptedEvt::kMsgType) {
                if (auto e = nes::decode_trivial<OrderAcceptedEvt>(frame)) {
                    externally_routed_orders.push_back(e->order_id);
                }
            } else if (frame.msg_type() == OrderExpiredEvt::kMsgType) {
                if (auto e = nes::decode_trivial<OrderExpiredEvt>(frame)) {
                    externally_routed_cancels.push_back(e->order_id);
                }
            }
        }
        return nes::OutputVerdict::Ack;
    }

    nes::Result<void> on_rebase_snapshot(const nes::SnapshotFileHeader&, nes::SnapshotReader&) {
        return {};
    }
};

static_assert(nes::OutputHandler<ExchangeRouterOutput>);

} // namespace

int main() {
    const auto dir =
        std::filesystem::temp_directory_path() /
        std::format("nes_trading_demo_{}", static_cast<long>(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);

    const auto cfg = nes::WorkspaceConfig{dir}
                         .queue_geometry(65536, 4, 262144)
                         .archivable(true);

    TradingMiddleOfficeApp app{};
    auto gateway_1 = nes::CommandSender::create(cfg, /*source_id=*/101).value();
    auto exec_gw = nes::CommandSender::create(cfg, /*source_id=*/202).value();
    auto time_driver = nes::TimeDriver::create(cfg).value();

    // Start Primary Leader & Hot-Standby Follower
    auto standby = nes::StandbyNode<TradingMiddleOfficeApp>::create(cfg, app).value();

    {
        auto primary = nes::CommandProcessor<TradingMiddleOfficeApp>::create(cfg, app).value();

        // 1. Allocate 1,000,000.00 RMB cash and 1,000 shares of 600519 to Account #888
        (void)gateway_1.send(
            AllocateAccountCmd{.account_id = 888, .cash_cents = 100'000'000, .symbol_id = 600519, .position_qty = 1000},
            /*seq=*/1,
            /*t=*/1'000).value();

        // 2. Buy 200 shares @ 1500.00 RMB (GTD expires at t=10_000)
        const PlaceOrderCmd buy_ord{
            .client_order_id = 9001,
            .account_id      = 888,
            .symbol_id       = 600519,
            .side            = static_cast<uint8_t>(Side::Buy),
            .price_cents     = 150'000,
            .qty             = 200,
            .gtd_expire_ns   = 10'000,
        };
        (void)gateway_1.send(buy_ord, /*seq=*/2, /*t=*/2'000).value();

        // 3. Simulate FIX gateway disconnect & duplicate retransmission of seq=2 -> auto deduplicated!
        (void)gateway_1.send(buy_ord, /*seq=*/2, /*t=*/2'050).value();

        // 4. Partial fill of 100 shares @ 1495.00 RMB (5.00 RMB price improvement refunded!)
        (void)exec_gw.send(
            ExecutionFillCmd{.order_id = 10001, .fill_price_cents = 149'500, .fill_qty = 100},
            /*seq=*/1,
            /*t=*/5'000).value();

        while (primary.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

        // Standby stays warm in real time; while primary holds leader.lock, try_promote() is nullopt
        (void)standby.catch_up().value();
        if (standby.try_promote().value().has_value()) {
            std::println(stderr, "Unexpected promotion while primary alive");
            return 1;
        }
        // `primary` exits scope -> simulates primary shutdown / failover handoff!
    }

    // 5. Hot-Standby detects leader lock release and promotes seamlessly to Active Leader!
    auto promoted_opt = standby.try_promote().value();
    auto new_leader = std::move(*promoted_opt);

    // 6. Exchange Router Output drains first half, then restarts -> zero duplicate order routing!
    ExchangeRouterOutput router_run1{};
    {
        auto out_node = nes::OutputNode<ExchangeRouterOutput>::create(
            cfg,
            router_run1,
            nes::OutputOptions{.name = "exchange_router"}).value();
        (void)out_node.drain_available().value();
    }

    // 7. Advance deterministic clock past t=10_000 -> remaining 100 open shares GTD-expire!
    (void)time_driver.force_advance(12'000).value();
    while (new_leader.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    // Restarted Exchange Router Output only delivers the new live OrderExpired cancel!
    ExchangeRouterOutput router_run2{};
    {
        auto out_node = nes::OutputNode<ExchangeRouterOutput>::create(
            cfg,
            router_run2,
            nes::OutputOptions{.name = "exchange_router"}).value();
        (void)out_node.drain_available().value();
    }

    // 8. Take durable snapshot & archive dual queues, then verify full workspace integrity!
    auto archiver = nes::SnapshotCoordinator<TradingMiddleOfficeApp>::create(
        cfg,
        app,
        nes::ArchiverOptions{
            .snapshot_interval_batches = 2,
            .pinned_output_names       = {"exchange_router"},
        }).value();
    (void)archiver.catch_up().value();
    auto arch_rep = archiver.snapshot_and_archive_now().value();

    auto verify = nes::LogVerifier::verify_workspace(cfg).value();
    const auto& acc = new_leader.state().accounts.at(888);

    std::println("=== Securities Trading Middle-Office Summary ===");
    std::println("Promoted Leader Incarnation : {}", new_leader.incarnation());
    std::println("Account #888 Available Cash : {:.2f} RMB (Frozen: {:.2f})",
                 static_cast<double>(acc.available_cash) / 100.0,
                 static_cast<double>(acc.frozen_cash) / 100.0);
    std::println("Account #888 600519 Shares  : {} (Live Orders Remaining: {})",
                 acc.available_pos.at(600519),
                 new_leader.state().live_orders.size());
    std::println("Router Run1 Orders Sent     : {} | Run2 Duplicate Orders: {}, New Cancels: {}",
                 router_run1.externally_routed_orders.size(),
                 router_run2.externally_routed_orders.size(),
                 router_run2.externally_routed_cancels.size());
    std::println("Snapshot Saved              : snap_{}.nes (Archived Event Batch: {})",
                 arch_rep.snapshot_batch_index,
                 archiver.last_archived_event_index());
    std::println("Workspace Verification      : {}", verify.ok ? "PASSED" : "FAILED");

    std::filesystem::remove_all(dir, ec);
    return verify.ok ? 0 : 1;
}
