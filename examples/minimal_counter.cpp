#include <cstdint>
#include <filesystem>
#include <format>
#include <print>

#include <unistd.h>

#include "nes/nes.hpp"

namespace {

struct AddCmd {
    static constexpr uint32_t kMsgType = 1;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t delta{0};
};

struct ValueAddedEvt {
    static constexpr uint32_t kMsgType = 101;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t delta{0};
    int64_t new_total{0};
};

struct CounterApp {
    struct State {
        int64_t total{0};
        uint64_t updates{0};
    };

    void apply_event(State& state, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto ev = nes::decode_trivial<ValueAddedEvt>(frame)) {
            state.total = ev->new_total;
            ++state.updates;
        }
    }

    nes::Result<void> process_command(
        const State& state,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<CounterApp>& emitter) {
        if (cmd.msg_type() == AddCmd::kMsgType) {
            auto add = nes::decode_trivial<AddCmd>(cmd);
            if (!add) {
                return std::unexpected(add.error());
            }
            return emitter.emit(ValueAddedEvt{
                .delta     = add->delta,
                .new_total = state.total + add->delta,
            });
        }
        return {};
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<CounterApp>&) {
        return {};
    }

    nes::Result<void> save_snapshot(const State& state, nes::SnapshotWriter& w) {
        if (auto r = w.write_i64(state.total); !r) return r;
        return w.write_u64(state.updates);
    }

    nes::Result<void> load_snapshot(State& state, nes::SnapshotReader& r) {
        auto tot = r.read_i64();
        auto upd = r.read_u64();
        if (!tot || !upd) return std::unexpected(nes::Error{nes::ErrorCode::SnapshotCorrupt});
        state.total = *tot;
        state.updates = *upd;
        return {};
    }

    void reset_state(State& state) noexcept { state = State{}; }

    uint64_t state_digest(const State& state) noexcept {
        nes::detail::RollingHasher64 h{0x1234ULL};
        h.update_i64(state.total);
        h.update_u64(state.updates);
        return h.digest();
    }
};

static_assert(nes::EventSourcedApp<CounterApp>);

} // namespace

int main() {
    const auto dir =
        std::filesystem::temp_directory_path() /
        std::format("nes_minimal_counter_{}", static_cast<long>(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);

    const auto cfg = nes::WorkspaceConfig{dir}
                         .queue_geometry(65536, 4, 262144)
                         .archivable(true);

    CounterApp app{};
    auto processor = nes::CommandProcessor<CounterApp>::create(cfg, app).value();
    auto sender = nes::CommandSender::create(cfg, /*source_id=*/1).value();

    for (int i = 1; i <= 5; ++i) {
        (void)sender.send(
            AddCmd{static_cast<int64_t>(i * 10)},
            /*source_seq=*/static_cast<uint64_t>(i),
            /*ingress_time_ns=*/static_cast<uint64_t>(i * 1000)).value();
    }

    while (processor.step().value() == nes::ProcessorStepStatus::ProcessedCommand) {}

    auto replay = nes::ReplayHarness<CounterApp>::replay_events(cfg, app).value();
    auto verify = nes::LogVerifier::verify_workspace(cfg).value();

    std::println(
        "Leader total={}, updates={}, digest={:#018x} | Replay digest={:#018x} | Verified={}",
        processor.state().total,
        processor.state().updates,
        processor.state_digest(),
        replay.app_state_digest,
        verify.ok);

    std::filesystem::remove_all(dir, ec);
    return verify.ok && (processor.state_digest() == replay.app_state_digest) ? 0 : 1;
}
