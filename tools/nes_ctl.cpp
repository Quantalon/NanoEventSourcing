#include <charconv>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <optional>
#include <print>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "mmapq/admin.hpp"
#include "mmapq/batch/reader.hpp"
#include "mmapq/reader.hpp"
#include "mmapq/transfer.hpp"
#include "nes/nes.hpp"

namespace {

void print_usage() {
    std::println(stderr, "NanoEventSourcing CLI (nes-ctl v{})", nes::version_string());
    std::println(stderr, "Usage:");
    std::println(stderr, "  nes-ctl status <workspace_dir>");
    std::println(stderr, "  nes-ctl trace <workspace_dir> (--cmd <K> | --batch <B>)");
    std::println(stderr, "  nes-ctl verify <workspace_dir> [--no-crc] [--no-snaps]");
    std::println(stderr, "  nes-ctl export <workspace_dir> --out <backup_dir>");
    std::println(stderr, "  nes-ctl import <backup_dir> --dest <workspace_dir>");
    std::println(stderr, "  nes-ctl release-leader <workspace_dir> [--id <N>] --force");
}

[[nodiscard]] std::optional<int64_t> parse_i64(std::string_view sv) noexcept {
    int64_t v = 0;
    const auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), v);
    if (ec != std::errc{} || ptr != sv.data() + sv.size()) {
        return std::nullopt;
    }
    return v;
}

[[nodiscard]] std::string hex_preview(std::span<const std::byte> bytes, std::size_t max_bytes = 32) {
    std::string out;
    const std::size_t n = std::min(bytes.size(), max_bytes);
    for (std::size_t i = 0; i < n; ++i) {
        if (i > 0) {
            out.push_back(' ');
        }
        out += std::format("{:02x}", static_cast<unsigned int>(bytes[i]));
    }
    if (bytes.size() > max_bytes) {
        out += std::format(" ... (+{}B)", bytes.size() - max_bytes);
    }
    return out;
}

[[nodiscard]] std::string_view system_msg_name(uint32_t msg_type) noexcept {
    switch (msg_type) {
        case nes::SystemCmd::AdvanceTime:         return "SystemCmd::AdvanceTime";
        case nes::SystemEvt::CommandNoOp:         return "SystemEvt::CommandNoOp";
        case nes::SystemEvt::CommandDeduplicated: return "SystemEvt::CommandDeduplicated";
        case nes::SystemEvt::CommandSequenceGap:  return "SystemEvt::CommandSequenceGap";
        case nes::SystemEvt::CommandMalformed:    return "SystemEvt::CommandMalformed";
        case nes::SystemEvt::TimerScheduled:      return "SystemEvt::TimerScheduled";
        case nes::SystemEvt::TimerCancelled:      return "SystemEvt::TimerCancelled";
        case nes::SystemEvt::TimerFired:          return "SystemEvt::TimerFired";
        case nes::SystemEvt::LeaderPromoted:      return "SystemEvt::LeaderPromoted";
        default:                                  return "DomainMsg";
    }
}

int cmd_status(const std::filesystem::path& dir) {
    std::error_code ec;
    if (!std::filesystem::exists(dir, ec)) {
        std::println(stderr, "Error: workspace directory '{}' does not exist", dir.string());
        return 1;
    }

    const nes::WorkspaceConfig cfg{dir};
    std::println("=== NanoEventSourcing Workspace Status ===");
    std::println("Directory: {}", dir.string());

    // Leader lock & lease status
    const auto lock_held = nes::detail::ExclusiveFileLock::is_held_by_another(cfg.leader_lock_path());
    const bool active_lock = lock_held.has_value() && *lock_held;
    auto lease = nes::read_leader_lease(cfg.leader_lease_path());
    if (lease && lease->has_value()) {
        const auto& rec = **lease;
        const bool pid_alive = nes::detail::is_proc_alive_with_starttime(
            static_cast<pid_t>(rec.pid),
            rec.starttime_ticks);
        std::println(
            "Leader   : lock_held={}, pid={} (proc_alive={}), incarnation={}, appender_id={}, resumed_cmd={}",
            active_lock,
            rec.pid,
            pid_alive,
            rec.incarnation,
            rec.appender_id,
            rec.resumed_from_cmd_index);
    } else {
        std::println("Leader   : lock_held={}, lease=none", active_lock);
    }

    // CommandQueue status
    if (auto cmd_r = mmapq::IndexedReader::create(dir, cfg.get_command_queue_name())) {
        auto st = cmd_r->start_index();
        auto last = cmd_r->last_index();
        if (st && last && last->has_value()) {
            std::println("Commands : start_index={}, last_index={}", *st, **last);
        } else {
            std::println("Commands : start_index={}, last_index=empty", st.value_or(0));
        }
    } else {
        std::println("Commands : uninitialized");
    }

    if (auto cmd_ids =
            mmapq::admin::inspect_active_appender_ids(dir, cfg.get_command_queue_name())) {
        std::println("  Active Command Appenders: {}", cmd_ids->size());
    }

    // EventQueue status
    int64_t latest_evt_batch = -1;
    if (auto evt_r = mmapq::IndexedBatchReader::create(dir, cfg.get_event_queue_name())) {
        auto st = evt_r->start_index();
        auto last = evt_r->last_index();
        if (st && last && last->has_value()) {
            latest_evt_batch = **last;
            std::println("Events   : start_index={}, last_index={}", *st, **last);
        } else {
            std::println("Events   : start_index={}, last_index=empty", st.value_or(0));
        }
    } else {
        std::println("Events   : uninitialized");
    }

    if (auto evt_ids = mmapq::admin::inspect_active_appender_ids(dir, cfg.get_event_queue_name())) {
        for (const auto& f : *evt_ids) {
            std::println(
                "  Event Appender ID {}: taken={}, payload_files={}, payload_bytes={}",
                f.id,
                f.taken,
                f.payload_files,
                f.payload_bytes);
        }
    }

    // Snapshots
    const nes::SnapshotStore snap_store{cfg.snaps_dir()};
    if (auto snaps = snap_store.list_snapshots()) {
        std::println("Snapshots: {} available", snaps->size());
        for (const auto& s : *snaps) {
            std::println(
                "  snap_{}.nes (last_cmd={}, logical_time_ns={}, digest={:#018x})",
                s.next_batch_index,
                s.header.last_command_index,
                s.header.logical_time_ns,
                s.header.app_state_digest);
        }
    }

    // Output checkpoints
    if (std::filesystem::exists(cfg.checkpoints_dir(), ec)) {
        std::println("Outputs  :");
        for (const auto& entry : std::filesystem::directory_iterator(cfg.checkpoints_dir(), ec)) {
            if (!entry.is_regular_file(ec) || entry.path().extension() != ".chk") {
                continue;
            }
            const auto name = entry.path().stem().string();
            if (auto chk = nes::OutputCheckpointFile::open_ro(entry.path())) {
                const int64_t acked = chk->acked_batch_index();
                const int64_t lag =
                    latest_evt_batch >= 0 ? std::max<int64_t>(0, latest_evt_batch - acked) : 0;
                std::println(
                    "  {} : acked_batch={}, acked_cmd={}, gen={}, lag={} batches",
                    name,
                    acked,
                    chk->acked_command_index(),
                    chk->generation(),
                    lag);
            } else {
                std::println("  {} : CORRUPT ({})", name, chk.error());
            }
        }
    }
    return 0;
}

void print_batch_record(const nes::CausalBatchRecord& batch) {
    std::println(
        "Event Batch [batch_index={}, command_index={}, appender_id={}, event_count={}]",
        batch.batch_index,
        batch.command_index,
        batch.appender_id,
        batch.events.size());
    for (std::size_t i = 0; i < batch.events.size(); ++i) {
        const auto& ev = batch.events[i];
        std::println(
            "  Event[{}]: msg_type={:#010x} ({}) ver={} src=({}, seq={}) time_ns={} crc={:#010x} eob={} len={}B [{}]",
            i,
            ev.header.msg_type,
            system_msg_name(ev.header.msg_type),
            ev.header.payload_version,
            ev.header.source_id,
            ev.header.source_seq,
            ev.header.event_time_ns,
            ev.header.payload_crc32c,
            (ev.header.flags & nes::kEvtFlagEndOfBatch) != 0U,
            ev.payload.size(),
            hex_preview(ev.payload));
    }
}

int cmd_trace(
    const std::filesystem::path& dir,
    std::optional<int64_t> target_cmd,
    std::optional<int64_t> target_batch) {
    const nes::WorkspaceConfig cfg{dir};

    auto evt_reader = mmapq::IndexedBatchReader::create(dir, cfg.get_event_queue_name());
    if (!evt_reader) {
        std::println(stderr, "Error opening EventQueue: {}", nes::Error::from_mmapq(evt_reader.error()));
        return 1;
    }

    nes::CausalBatchRecord batch_rec{};
    if (target_cmd.has_value()) {
        auto found = nes::CausalLookup::find_batch_by_command_index(*evt_reader, *target_cmd, true);
        if (!found) {
            std::println(
                stderr,
                "Causal trace failed for command_index={}: {}",
                *target_cmd,
                found.error());
            return 1;
        }
        batch_rec = std::move(*found);
    } else if (target_batch.has_value()) {
        auto found = nes::CausalLookup::read_event_batch(*evt_reader, *target_batch, true);
        if (!found) {
            std::println(
                stderr,
                "Batch trace failed for batch_index={}: {}",
                *target_batch,
                found.error());
            return 1;
        }
        batch_rec = std::move(*found);
    } else {
        print_usage();
        return 1;
    }

    if (batch_rec.command_index >= 0) {
        if (auto cmd_reader = mmapq::IndexedReader::create(dir, cfg.get_command_queue_name())) {
            if (auto cmd_rec =
                    nes::CausalLookup::read_command(*cmd_reader, batch_rec.command_index, true)) {
                if (cmd_rec->frame_valid) {
                    std::println(
                        "Command [cmd_index={}, appender_id={}]: msg_type={:#010x} ({}) src=({}, seq={}) ingress_ns={} crc={:#010x} len={}B [{}]",
                        cmd_rec->command_index,
                        cmd_rec->appender_id,
                        cmd_rec->header.msg_type,
                        system_msg_name(cmd_rec->header.msg_type),
                        cmd_rec->header.source_id,
                        cmd_rec->header.source_seq,
                        cmd_rec->header.ingress_time_ns,
                        cmd_rec->header.payload_crc32c,
                        cmd_rec->payload.size(),
                        hex_preview(cmd_rec->payload));
                } else {
                    std::println(
                        "Command [cmd_index={}, appender_id={}]: MALFORMED raw_len={}B [{}]",
                        cmd_rec->command_index,
                        cmd_rec->appender_id,
                        cmd_rec->raw_frame.size(),
                        hex_preview(cmd_rec->raw_frame));
                }
            } else {
                std::println(
                    "Command [cmd_index={}]: unavailable/archived ({})",
                    batch_rec.command_index,
                    cmd_rec.error());
            }
        }
    }

    print_batch_record(batch_rec);
    return 0;
}

int cmd_verify(const std::filesystem::path& dir, nes::VerifyOptions opts) {
    const nes::WorkspaceConfig cfg{dir};
    auto rep = nes::LogVerifier::verify_workspace(cfg, opts);
    if (!rep) {
        std::println(stderr, "Verify error: {}", rep.error());
        return 2;
    }

    std::println(
        "Verified commands={} (digest={:#018x}), event_batches={}, events={} (digest={:#018x}), snapshots={}, checkpoints={}",
        rep->commands_verified,
        rep->command_stream_digest,
        rep->event_batches_verified,
        rep->events_verified,
        rep->event_stream_digest,
        rep->snapshots_verified,
        rep->checkpoints_verified);

    if (!rep->ok) {
        std::println(stderr, "VERIFICATION FAILED ({} errors):", rep->errors.size());
        for (const auto& e : rep->errors) {
            std::println(stderr, "  - {}", e);
        }
        return 1;
    }
    std::println("VERIFICATION PASSED");
    return 0;
}

int cmd_export(const std::filesystem::path& dir, const std::filesystem::path& out_dir) {
    std::error_code ec;
    std::filesystem::create_directories(out_dir, ec);
    if (ec) {
        std::println(stderr, "Error creating export directory '{}': {}", out_dir.string(), ec.message());
        return 1;
    }

    const nes::WorkspaceConfig cfg{dir};

    // Export CommandQueue if non-empty
    int64_t exported_cmds = 0;
    if (auto cmd_r = mmapq::IndexedReader::create(dir, cfg.get_command_queue_name())) {
        auto st = cmd_r->start_index();
        auto last = cmd_r->last_index();
        if (st && last && last->has_value()) {
            mmapq::transfer::ExportOptions eopts{};
            eopts.mode = mmapq::transfer::StartIndexMode::Preserve;
            auto cnt = mmapq::transfer::export_queue_to_file(
                *cmd_r,
                out_dir / "commands.mexp",
                *st,
                **last,
                std::move(eopts));
            if (!cnt) {
                std::println(
                    stderr,
                    "CommandQueue export failed: {}",
                    nes::Error::from_mmapq(cnt.error()));
                return 1;
            }
            exported_cmds = *cnt;
        }
    }

    // Export EventQueue if non-empty
    int64_t exported_batches = 0;
    if (auto evt_r = mmapq::IndexedBatchReader::create(dir, cfg.get_event_queue_name())) {
        auto st = evt_r->start_index();
        auto last = evt_r->last_index();
        if (st && last && last->has_value()) {
            mmapq::transfer::BatchExportOptions bopts{};
            bopts.mode = mmapq::transfer::StartIndexMode::Preserve;
            auto cnt = mmapq::transfer::export_batch_queue_to_file(
                *evt_r,
                out_dir / "events.mbexp",
                *st,
                **last,
                std::move(bopts));
            if (!cnt) {
                std::println(
                    stderr,
                    "EventQueue export failed: {}",
                    nes::Error::from_mmapq(cnt.error()));
                return 1;
            }
            exported_batches = *cnt;
        }
    }

    // Copy snapshots if present
    std::size_t exported_snaps = 0;
    if (std::filesystem::exists(cfg.snaps_dir(), ec)) {
        for (const auto& entry : std::filesystem::directory_iterator(cfg.snaps_dir(), ec)) {
            if (!entry.is_regular_file(ec)) {
                continue;
            }
            int64_t idx = -1;
            if (!nes::SnapshotStore::parse_snapshot_filename(
                    entry.path().filename().string(),
                    idx)) {
                continue;
            }
            auto cp = nes::detail::hardlink_or_copy_noreplace(
                entry.path(),
                out_dir / "snaps" / entry.path().filename());
            if (!cp) {
                std::println(stderr, "Snapshot export failed: {}", cp.error());
                return 1;
            }
            ++exported_snaps;
        }
    }

    std::println(
        "Exported commands={}, event_batches={}, snapshots={} -> {}",
        exported_cmds,
        exported_batches,
        exported_snaps,
        out_dir.string());
    return 0;
}

int cmd_import(const std::filesystem::path& backup_dir, const std::filesystem::path& dest_dir) {
    std::error_code ec;
    std::filesystem::create_directories(dest_dir, ec);
    if (ec) {
        std::println(
            stderr,
            "Error creating destination directory '{}': {}",
            dest_dir.string(),
            ec.message());
        return 1;
    }

    const nes::WorkspaceConfig cfg{dest_dir};

    int64_t imported_cmds = 0;
    const auto cmd_exp = backup_dir / "commands.mexp";
    if (std::filesystem::exists(cmd_exp, ec)) {
        mmapq::transfer::ImportOptions iopts{};
        iopts.mode = mmapq::transfer::StartIndexMode::Preserve;
        auto cnt = mmapq::transfer::import_queue_from_file(
            cmd_exp,
            dest_dir,
            cfg.get_command_queue_name(),
            std::move(iopts));
        if (!cnt) {
            std::println(
                stderr,
                "CommandQueue import failed: {}",
                nes::Error::from_mmapq(cnt.error()));
            return 1;
        }
        imported_cmds = *cnt;
    }

    int64_t imported_batches = 0;
    const auto evt_exp = backup_dir / "events.mbexp";
    if (std::filesystem::exists(evt_exp, ec)) {
        mmapq::transfer::ImportOptions iopts{};
        iopts.mode = mmapq::transfer::StartIndexMode::Preserve;
        auto cnt = mmapq::transfer::import_batch_queue_from_file(
            evt_exp,
            dest_dir,
            cfg.get_event_queue_name(),
            std::move(iopts));
        if (!cnt) {
            std::println(
                stderr,
                "EventQueue import failed: {}",
                nes::Error::from_mmapq(cnt.error()));
            return 1;
        }
        imported_batches = *cnt;
    }

    std::size_t imported_snaps = 0;
    const auto src_snaps = backup_dir / "snaps";
    if (std::filesystem::exists(src_snaps, ec)) {
        for (const auto& entry : std::filesystem::directory_iterator(src_snaps, ec)) {
            if (!entry.is_regular_file(ec)) {
                continue;
            }
            auto cp = nes::detail::hardlink_or_copy_noreplace(
                entry.path(),
                cfg.snaps_dir() / entry.path().filename());
            if (!cp) {
                std::println(stderr, "Snapshot import failed: {}", cp.error());
                return 1;
            }
            ++imported_snaps;
        }
    }

    std::println(
        "Imported commands={}, event_batches={}, snapshots={} -> {}",
        imported_cmds,
        imported_batches,
        imported_snaps,
        dest_dir.string());
    return 0;
}

int cmd_release_leader(const std::filesystem::path& dir, uint8_t appender_id, bool force) {
    if (!force) {
        std::println(stderr, "Error: release-leader requires --force flag");
        return 1;
    }

    const nes::WorkspaceConfig cfg{dir};

    // Safety guard 1: never release appender ID while leader.lock is held by a live process!
    auto lock = nes::detail::ExclusiveFileLock::try_acquire(
        cfg.leader_lock_path(),
        nes::ErrorCode::LeaderLockBusy);
    if (!lock) {
        std::println(
            stderr,
            "REFUSED: leader.lock is currently held by a live process ({})",
            lock.error());
        return 2;
    }

    // Safety guard 2: check /proc/<pid>/stat starttime in leader.lease!
    if (auto lease = nes::read_leader_lease(cfg.leader_lease_path()); lease && lease->has_value()) {
        const auto& rec = **lease;
        if (nes::detail::is_proc_alive_with_starttime(
                static_cast<pid_t>(rec.pid),
                rec.starttime_ticks)) {
            std::println(
                stderr,
                "REFUSED: previous leader process pid={} is still alive in /proc",
                rec.pid);
            return 2;
        }
    }

    auto rel = mmapq::admin::release_dead_appender_id(
        dir,
        cfg.get_event_queue_name(),
        appender_id);
    if (!rel && !rel.error().bit_cleared) {
        std::println(
            stderr,
            "Error releasing EventQueue appender ID {}: {}",
            appender_id,
            nes::Error::from_admin(rel.error().error));
        return 1;
    }

    const bool was_taken = rel.has_value() ? *rel : rel.error().bit_cleared;
    std::println(
        "EventQueue appender ID {} {}",
        appender_id,
        was_taken ? "released" : "was already free");
    return 0;
}

} // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        print_usage();
        return 1;
    }

    const std::string_view subcmd{argv[1]};
    const std::filesystem::path first_path{argv[2]};

    if (subcmd == "status") {
        return cmd_status(first_path);
    }

    if (subcmd == "trace") {
        std::optional<int64_t> target_cmd{};
        std::optional<int64_t> target_batch{};
        for (int i = 3; i < argc; ++i) {
            const std::string_view arg{argv[i]};
            if (arg == "--cmd" && i + 1 < argc) {
                target_cmd = parse_i64(argv[++i]);
            } else if (arg == "--batch" && i + 1 < argc) {
                target_batch = parse_i64(argv[++i]);
            } else {
                print_usage();
                return 1;
            }
        }
        return cmd_trace(first_path, target_cmd, target_batch);
    }

    if (subcmd == "verify") {
        nes::VerifyOptions opts{};
        for (int i = 3; i < argc; ++i) {
            const std::string_view arg{argv[i]};
            if (arg == "--no-crc") {
                opts.verify_crc32c = false;
            } else if (arg == "--no-snaps") {
                opts.verify_snapshots = false;
            } else if (arg == "--check-crc") {
                opts.verify_crc32c = true;
            } else if (arg == "--check-snaps") {
                opts.verify_snapshots = true;
            } else {
                print_usage();
                return 1;
            }
        }
        return cmd_verify(first_path, opts);
    }

    if (subcmd == "export") {
        std::filesystem::path out_dir{};
        for (int i = 3; i < argc; ++i) {
            const std::string_view arg{argv[i]};
            if (arg == "--out" && i + 1 < argc) {
                out_dir = argv[++i];
            }
        }
        if (out_dir.empty()) {
            print_usage();
            return 1;
        }
        return cmd_export(first_path, out_dir);
    }

    if (subcmd == "import") {
        std::filesystem::path dest_dir{};
        for (int i = 3; i < argc; ++i) {
            const std::string_view arg{argv[i]};
            if (arg == "--dest" && i + 1 < argc) {
                dest_dir = argv[++i];
            }
        }
        if (dest_dir.empty()) {
            print_usage();
            return 1;
        }
        return cmd_import(first_path, dest_dir);
    }

    if (subcmd == "release-leader") {
        uint8_t aid = 0;
        bool force = false;
        for (int i = 3; i < argc; ++i) {
            const std::string_view arg{argv[i]};
            if (arg == "--force") {
                force = true;
            } else if (arg == "--id" && i + 1 < argc) {
                const auto parsed = parse_i64(argv[++i]);
                if (!parsed || *parsed < 0 || *parsed > 255) {
                    std::println(stderr, "Invalid appender ID");
                    return 1;
                }
                aid = static_cast<uint8_t>(*parsed);
            } else {
                print_usage();
                return 1;
            }
        }
        return cmd_release_leader(first_path, aid, force);
    }

    print_usage();
    return 1;
}
