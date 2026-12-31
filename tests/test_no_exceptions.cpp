// Verifies that the entire NanoEventSourcing umbrella header compiles and runs
// end-to-end under `-fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Werror`.

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <format>

#include <unistd.h>

#include "nes/nes.hpp"

namespace {

void require(bool cond, const char* msg) noexcept {
    if (!cond) {
        std::fprintf(stderr, "no-exceptions assertion failed: %s\n", msg);
        std::abort();
    }
}

struct IncCmd {
    static constexpr uint32_t kMsgType = 1;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t delta{0};
};

struct IncEvt {
    static constexpr uint32_t kMsgType = 101;
    static constexpr uint16_t kPayloadVersion = 1;
    int64_t total{0};
};

struct NoExcApp {
    struct State {
        int64_t total{0};
    };

    void apply_event(State& st, const nes::EventContext&, nes::EventFrameView frame) noexcept {
        if (auto e = nes::decode_trivial<IncEvt>(frame)) {
            st.total = e->total;
        }
    }

    nes::Result<void> process_command(
        const State& st,
        const nes::CommandContext&,
        nes::CommandFrameView cmd,
        nes::EventEmitter<NoExcApp>& emitter) noexcept {
        auto c = nes::decode_trivial<IncCmd>(cmd);
        if (!c) {
            return std::unexpected(c.error());
        }
        return emitter.emit(IncEvt{st.total + c->delta});
    }

    nes::Result<void> on_timer(
        const State&,
        const nes::TimerContext&,
        const nes::TimerEntry&,
        nes::EventEmitter<NoExcApp>&) noexcept {
        return {};
    }

    nes::Result<void> save_snapshot(const State& st, nes::SnapshotWriter& w) {
        return w.write_i64(st.total);
    }

    nes::Result<void> load_snapshot(State& st, nes::SnapshotReader& r) noexcept {
        auto v = r.read_i64();
        if (!v) {
            return std::unexpected(v.error());
        }
        st.total = *v;
        return {};
    }

    void reset_state(State& st) noexcept { st.total = 0; }

    uint64_t state_digest(const State& st) noexcept {
        nes::detail::RollingHasher64 h{42};
        h.update_i64(st.total);
        return h.digest();
    }
};

struct NoExcOut {
    int64_t live_batches{0};
    void on_replay_batch(const nes::OutputBatchView&) noexcept {}
    nes::Result<nes::OutputVerdict> on_live_batch(const nes::OutputBatchView&) noexcept {
        ++live_batches;
        return nes::OutputVerdict::Ack;
    }
    nes::Result<void> on_rebase_snapshot(
        const nes::SnapshotFileHeader&,
        nes::SnapshotReader&) noexcept {
        return {};
    }
};

} // namespace

int main() {
    const auto dir =
        std::filesystem::temp_directory_path() /
        std::format("nes_no_exc_{}", static_cast<long>(::getpid()));
    std::error_code ec;
    std::filesystem::remove_all(dir, ec);

    const auto cfg = nes::WorkspaceConfig{dir}
                         .queue_geometry(32768, 4, 65536)
                         .archivable(true);

    NoExcApp app{};
    auto sender = nes::CommandSender::create(cfg, 1);
    require(sender.has_value(), "sender create");

    {
        auto proc = nes::CommandProcessor<NoExcApp>::create(cfg, app);
        require(proc.has_value(), "processor create");

        for (int i = 1; i <= 4; ++i) {
            auto idx = sender->send(IncCmd{i * 5}, static_cast<uint64_t>(i), static_cast<uint64_t>(i * 100));
            require(idx.has_value(), "send cmd");
        }
        for (;;) {
            auto st = proc->step();
            require(st.has_value(), "proc step");
            if (*st == nes::ProcessorStepStatus::Idle) {
                break;
            }
        }
        require(proc->state().total == 50, "proc total == 50");
    }

    NoExcOut out_h{};
    auto out_node = nes::OutputNode<NoExcOut>::create(cfg, out_h, nes::OutputOptions{.name = "out"});
    require(out_node.has_value(), "output create");
    auto drained = out_node->drain_available();
    require(drained.has_value() && *drained == 4ULL && out_h.live_batches == 4, "output drain");

    auto coord = nes::SnapshotCoordinator<NoExcApp>::create(cfg, app);
    require(coord.has_value(), "coord create");
    require(coord->catch_up().has_value(), "coord catch_up");
    auto arch_rep = coord->snapshot_and_archive_now();
    require(arch_rep.has_value() && arch_rep->snapshot_saved, "snapshot saved");

    auto standby = nes::StandbyNode<NoExcApp>::create(cfg, app);
    require(standby.has_value(), "standby create");
    require(standby->catch_up().has_value(), "standby catch_up");
    auto promoted = standby->try_promote();
    require(promoted.has_value() && promoted->has_value(), "standby promote");
    require((*promoted)->state().total == 50, "promoted state == 50");

    auto ver = nes::LogVerifier::verify_workspace(cfg);
    require(ver.has_value() && ver->ok, "workspace verify");

    std::filesystem::remove_all(dir, ec);
    return 0;
}
