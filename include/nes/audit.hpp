#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <format>
#include <optional>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include "mmapq/batch/queue.hpp"
#include "mmapq/batch/reader.hpp"
#include "mmapq/queue.hpp"
#include "mmapq/reader.hpp"
#include "mmapq/transfer.hpp"
#include "nes/application.hpp"
#include "nes/config.hpp"
#include "nes/dedup.hpp"
#include "nes/detail/hash.hpp"
#include "nes/emitter.hpp"
#include "nes/error.hpp"
#include "nes/follower.hpp"
#include "nes/output.hpp"
#include "nes/processor.hpp"
#include "nes/snapshot.hpp"
#include "nes/system_messages.hpp"
#include "nes/wire.hpp"

namespace nes {

struct OwnedEventRecord {
    EventHeader header{};
    std::vector<std::byte> payload{};
};

struct CausalBatchRecord {
    int64_t batch_index{-1};
    int64_t command_index{-1};
    uint8_t appender_id{0};
    bool is_leader_promotion_batch{false};
    std::vector<OwnedEventRecord> events{};
};

struct OwnedCommandRecord {
    int64_t command_index{-1};
    uint8_t appender_id{0};
    bool frame_valid{false};
    CommandHeader header{};
    std::vector<std::byte> payload{};
    std::vector<std::byte> raw_frame{};
};

/**
 * $O(1)$ predictive + $O(\log N)$ binary-search causal tracer mapping `command_index`
 * directly to its transaction batch in `EventQueue`.
 */
class CausalLookup {
public:
    [[nodiscard]] static Result<CausalBatchRecord> read_event_batch(
        mmapq::IndexedBatchReader& reader,
        int64_t batch_index,
        bool verify_crc = true) {
        auto out = reader.read(batch_index);
        if (!out) {
            return std::unexpected(Error::from_mmapq(out.error()));
        }
        if (out->is_archived() || out->is_end_of_stream() || !out->batch.has_value()) {
            return std::unexpected(Error{ErrorCode::FileNotFound});
        }

        CausalBatchRecord rec{};
        rec.batch_index = batch_index;
        rec.appender_id = out->batch->appender_id();

        auto it = out->batch->messages();
        for (;;) {
            auto msg = it.next();
            if (!msg) {
                return std::unexpected(Error::from_mmapq(msg.error()));
            }
            if (!msg->has_value()) {
                break;
            }
            auto frame = EventFrameView::parse(**msg, verify_crc);
            if (!frame) {
                return std::unexpected(frame.error());
            }
            if (rec.events.empty()) {
                rec.command_index = frame->command_index();
                rec.is_leader_promotion_batch = (frame->msg_type() == SystemEvt::LeaderPromoted);
            }
            OwnedEventRecord ev{};
            ev.header = frame->header();
            ev.payload.assign(frame->payload().begin(), frame->payload().end());
            rec.events.push_back(std::move(ev));
        }

        if (rec.events.empty()) {
            return std::unexpected(Error{ErrorCode::Corrupt});
        }
        return rec;
    }

    [[nodiscard]] static Result<OwnedCommandRecord> read_command(
        mmapq::IndexedReader& reader,
        int64_t command_index,
        bool verify_crc = true) {
        auto out = reader.read(command_index);
        if (!out) {
            return std::unexpected(Error::from_mmapq(out.error()));
        }
        if (!out->is_available()) {
            return std::unexpected(Error{ErrorCode::FileNotFound});
        }

        OwnedCommandRecord rec{};
        rec.command_index = command_index;
        rec.appender_id = out->entry->appender_id;
        const auto raw_bytes = out->entry->payload.bytes();
        rec.raw_frame.assign(raw_bytes.begin(), raw_bytes.end());

        auto parsed = CommandFrameView::parse(out->entry->payload, verify_crc);
        if (parsed) {
            rec.frame_valid = true;
            rec.header = parsed->header();
            rec.payload.assign(parsed->payload().begin(), parsed->payload().end());
        }
        return rec;
    }

    /**
     * Locates the exact `EventQueue` batch produced by `target_cmd_idx`.
     *
     * Fast path: 1-read $O(1)$ linear offset prediction `guess = low + (target_cmd_idx - first_cmd)`.
     * Fallback: $O(\log N)$ binary search over monotonic `(command_index, is_leader_promotion_batch)`
     * pairs when `LeaderPromoted` epoch markers shifted batch indices relative to command indices.
     */
    [[nodiscard]] static Result<CausalBatchRecord> find_batch_by_command_index(
        mmapq::IndexedBatchReader& reader,
        int64_t target_cmd_idx,
        bool verify_crc = true) {
        if (target_cmd_idx < 0) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }

        auto last_res = reader.last_index();
        if (!last_res) {
            return std::unexpected(Error::from_mmapq(last_res.error()));
        }
        if (!last_res->has_value()) {
            return std::unexpected(Error{ErrorCode::CausalTargetNotFound});
        }

        auto start_res = reader.start_index();
        if (!start_res) {
            return std::unexpected(Error::from_mmapq(start_res.error()));
        }

        int64_t low = *start_res;
        int64_t high = **last_res;
        if (low > high) {
            return std::unexpected(Error{ErrorCode::CausalTargetNotFound});
        }

        auto first_batch = read_event_batch(reader, low, verify_crc);
        if (!first_batch) {
            // Re-read start_index once in case concurrent archiving advanced `low`.
            auto retry_start = reader.start_index();
            if (!retry_start) {
                return std::unexpected(Error::from_mmapq(retry_start.error()));
            }
            low = *retry_start;
            if (low > high) {
                return std::unexpected(Error{ErrorCode::CausalTargetNotFound});
            }
            first_batch = read_event_batch(reader, low, verify_crc);
            if (!first_batch) {
                return std::unexpected(first_batch.error());
            }
        }

        if (!first_batch->is_leader_promotion_batch &&
            first_batch->command_index == target_cmd_idx) {
            return *first_batch;
        }
        if (first_batch->command_index > target_cmd_idx) {
            return std::unexpected(Error{ErrorCode::CausalTargetNotFound});
        }

        // O(1) direct index prediction
        const int64_t base_cmd = first_batch->command_index >= 0 ? first_batch->command_index : 0;
        const int64_t guess =
            first_batch->command_index >= 0
                ? (low + (target_cmd_idx - base_cmd) +
                   (first_batch->is_leader_promotion_batch ? 1 : 0))
                : (low + target_cmd_idx + 1);

        if (guess > low && guess <= high) {
            auto guessed = read_event_batch(reader, guess, verify_crc);
            if (guessed) {
                if (!guessed->is_leader_promotion_batch &&
                    guessed->command_index == target_cmd_idx) {
                    return *guessed;
                }
                // Narrow binary search window using `guess` probe result!
                if (compare_batch_key(*guessed, target_cmd_idx) < 0) {
                    low = guess + 1;
                } else {
                    high = guess - 1;
                }
            }
        }

        // O(log N) binary search over monotonic tuple (command_index, is_leader_promotion_batch)
        while (low <= high) {
            const int64_t mid = low + (high - low) / 2;
            auto mid_batch = read_event_batch(reader, mid, verify_crc);
            if (!mid_batch) {
                if (mid_batch.error() == ErrorCode::FileNotFound) {
                    // Concurrent archive moved start_index past `mid`.
                    auto new_start = reader.start_index();
                    if (new_start && *new_start > low) {
                        low = *new_start;
                        continue;
                    }
                }
                return std::unexpected(mid_batch.error());
            }

            const int cmp = compare_batch_key(*mid_batch, target_cmd_idx);
            if (cmp == 0) {
                return *mid_batch;
            }
            if (cmp < 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }

        return std::unexpected(Error{ErrorCode::CausalTargetNotFound});
    }

private:
    // Compares `(batch.command_index, batch.is_leader_promotion_batch ? 1 : 0)` vs `(target_cmd, 0)`
    [[nodiscard]] static constexpr int compare_batch_key(
        const CausalBatchRecord& batch,
        int64_t target_cmd_idx) noexcept {
        if (batch.command_index < target_cmd_idx) {
            return -1;
        }
        if (batch.command_index > target_cmd_idx) {
            return 1;
        }
        return batch.is_leader_promotion_batch ? 1 : 0;
    }
};

struct VerifyOptions {
    bool verify_crc32c{true};
    bool verify_snapshots{true};
    bool verify_checkpoints{true};
};

struct VerificationReport {
    bool ok{true};
    int64_t command_start_index{0};
    std::optional<int64_t> command_last_index{};
    uint64_t commands_verified{0};

    int64_t event_start_index{0};
    std::optional<int64_t> event_last_index{};
    uint64_t event_batches_verified{0};
    uint64_t events_verified{0};

    std::size_t snapshots_verified{0};
    std::size_t checkpoints_verified{0};

    uint64_t command_stream_digest{0};
    uint64_t event_stream_digest{0};

    std::vector<std::string> errors{};

    void add_error(std::string msg) {
        ok = false;
        errors.push_back(std::move(msg));
    }
};

/**
 * Offline full-workspace invariant & checksum verifier (`LogVerifier`).
 */
class LogVerifier {
public:
    [[nodiscard]] static Result<VerificationReport> verify_workspace(
        const WorkspaceConfig& cfg,
        VerifyOptions opts = {}) {
        VerificationReport report{};
        std::error_code ec;
        if (!std::filesystem::exists(cfg.directory(), ec)) {
            return std::unexpected(Error{ErrorCode::FileNotFound});
        }

        SnapshotStore snap_store{cfg.snaps_dir()};
        std::optional<SnapshotFileHeader> anchor_snap{};

        // 1. Verify EventQueue batches, headers, CRC32C, monotonic timestamps, and command causality
        std::vector<int64_t> malformed_cmd_indices;
        const bool evt_meta_exists =
            std::filesystem::exists(cfg.directory() / cfg.get_event_queue_name(), ec) ||
            has_queue_files(cfg.directory(), cfg.get_event_queue_name());

        if (evt_meta_exists) {
            auto evt_reader = mmapq::IndexedBatchReader::create(
                cfg.directory(),
                cfg.get_event_queue_name(),
                cfg.get_event_ring_size(),
                cfg.get_timeout(),
                cfg.get_read_runtime());
            if (!evt_reader) {
                report.add_error(std::format(
                    "failed to open EventQueue reader: {}",
                    Error::from_mmapq(evt_reader.error())));
            } else {
                auto st = evt_reader->start_index();
                auto last = evt_reader->last_index();
                if (!st || !last) {
                    report.add_error("failed to query EventQueue index bounds");
                } else {
                    report.event_start_index = *st;
                    report.event_last_index = *last;

                    if (opts.verify_snapshots && *st > 0) {
                        auto ah = snap_store.verify_snapshot_file(*st);
                        if (!ah) {
                            report.add_error(std::format(
                                "missing or corrupt anchor snapshot snap_{}.nes for start_index={}: {}",
                                *st,
                                *st,
                                ah.error()));
                        } else {
                            anchor_snap = *ah;
                        }
                    }

                    detail::RollingHasher64 evt_hasher{0x4556'5453'5452'4D31ULL};
                    int64_t prev_cmd_idx =
                        anchor_snap.has_value() ? anchor_snap->last_command_index : -1;
                    bool have_prev_cmd_anchor = (*st == 0) || anchor_snap.has_value();
                    uint64_t prev_time_ns =
                        anchor_snap.has_value() ? anchor_snap->logical_time_ns : 0ULL;

                    if (last->has_value()) {
                        for (int64_t b = *st; b <= **last; ++b) {
                            auto bout = evt_reader->read(b);
                            if (!bout || !bout->is_available()) {
                                report.add_error(
                                    std::format("EventQueue batch {} unavailable or corrupt", b));
                                break;
                            }
                            const int32_t msg_cnt = bout->batch->message_count();
                            if (msg_cnt <= 0) {
                                report.add_error(
                                    std::format("EventQueue batch {} has non-positive message_count={}", b, msg_cnt));
                                continue;
                            }

                            auto it = bout->batch->messages();
                            int32_t idx_in_batch = 0;
                            int64_t batch_cmd_idx = -2;
                            bool batch_is_leader_promo = false;

                            for (;;) {
                                auto msg = it.next();
                                if (!msg) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} payload iteration error: {}",
                                        b,
                                        Error::from_mmapq(msg.error())));
                                    break;
                                }
                                if (!msg->has_value()) {
                                    break;
                                }

                                evt_hasher.update_i64(b);
                                evt_hasher.update_bytes((**msg).bytes());

                                auto frame = EventFrameView::parse(**msg, opts.verify_crc32c);
                                if (!frame) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} msg {} frame verification failed: {}",
                                        b,
                                        idx_in_batch,
                                        frame.error()));
                                    ++idx_in_batch;
                                    continue;
                                }

                                const auto& eh = frame->header();
                                if (eh.event_index_in_batch != static_cast<uint16_t>(idx_in_batch)) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} msg {} has mismatched event_index_in_batch={}",
                                        b,
                                        idx_in_batch,
                                        eh.event_index_in_batch));
                                }

                                const bool is_last_msg = (idx_in_batch == msg_cnt - 1);
                                if (is_last_msg && !frame->is_end_of_batch()) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} final event missing kEvtFlagEndOfBatch",
                                        b));
                                }
                                if (!is_last_msg && frame->is_end_of_batch()) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} non-final event {} sets kEvtFlagEndOfBatch",
                                        b,
                                        idx_in_batch));
                                }

                                if (eh.event_time_ns < prev_time_ns) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} msg {} non-monotonic event_time_ns ({} < {})",
                                        b,
                                        idx_in_batch,
                                        eh.event_time_ns,
                                        prev_time_ns));
                                } else {
                                    prev_time_ns = eh.event_time_ns;
                                }

                                if (idx_in_batch == 0) {
                                    batch_cmd_idx = eh.command_index;
                                    batch_is_leader_promo =
                                        (eh.msg_type == SystemEvt::LeaderPromoted);
                                    if (eh.msg_type == SystemEvt::CommandMalformed &&
                                        eh.command_index >= 0) {
                                        malformed_cmd_indices.push_back(eh.command_index);
                                    }
                                } else if (eh.command_index != batch_cmd_idx) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} msg {} inconsistent command_index ({} != {})",
                                        b,
                                        idx_in_batch,
                                        eh.command_index,
                                        batch_cmd_idx));
                                }

                                ++idx_in_batch;
                                ++report.events_verified;
                            }

                            if (idx_in_batch != msg_cnt) {
                                report.add_error(std::format(
                                    "EventQueue batch {} message count mismatch ({} != {})",
                                    b,
                                    idx_in_batch,
                                    msg_cnt));
                            }

                            if (have_prev_cmd_anchor) {
                                if (batch_is_leader_promo) {
                                    if (batch_cmd_idx != prev_cmd_idx) {
                                        report.add_error(std::format(
                                            "EventQueue LeaderPromoted batch {} shifted command_index ({} != {})",
                                            b,
                                            batch_cmd_idx,
                                            prev_cmd_idx));
                                    }
                                } else if (batch_cmd_idx != prev_cmd_idx + 1) {
                                    report.add_error(std::format(
                                        "EventQueue batch {} broke 1-Cmd-1-Batch causality: command_index={} expected={}",
                                        b,
                                        batch_cmd_idx,
                                        prev_cmd_idx + 1));
                                }
                            }
                            prev_cmd_idx = batch_cmd_idx;
                            have_prev_cmd_anchor = true;
                            ++report.event_batches_verified;
                        }
                    }
                    report.event_stream_digest = evt_hasher.digest();
                }
            }
        }

        std::sort(malformed_cmd_indices.begin(), malformed_cmd_indices.end());

        // 2. Verify CommandQueue frames & CRC32C
        const bool cmd_meta_exists =
            std::filesystem::exists(cfg.directory() / cfg.get_command_queue_name(), ec) ||
            has_queue_files(cfg.directory(), cfg.get_command_queue_name());

        if (cmd_meta_exists) {
            auto cmd_reader = mmapq::IndexedReader::create(
                cfg.directory(),
                cfg.get_command_queue_name(),
                cfg.get_command_ring_size(),
                cfg.get_timeout(),
                cfg.get_read_runtime());
            if (!cmd_reader) {
                report.add_error(std::format(
                    "failed to open CommandQueue reader: {}",
                    Error::from_mmapq(cmd_reader.error())));
            } else {
                auto st = cmd_reader->start_index();
                auto last = cmd_reader->last_index();
                if (!st || !last) {
                    report.add_error("failed to query CommandQueue index bounds");
                } else {
                    report.command_start_index = *st;
                    report.command_last_index = *last;

                    detail::RollingHasher64 cmd_hasher{0x434D'4453'5452'4D31ULL};
                    if (last->has_value()) {
                        for (int64_t c = *st; c <= **last; ++c) {
                            auto cout = cmd_reader->read(c);
                            if (!cout || !cout->is_available()) {
                                report.add_error(
                                    std::format("CommandQueue index {} unavailable or corrupt", c));
                                break;
                            }
                            cmd_hasher.update_i64(c);
                            cmd_hasher.update_bytes(cout->entry->payload.bytes());

                            auto parsed =
                                CommandFrameView::parse(cout->entry->payload, opts.verify_crc32c);
                            if (!parsed) {
                                const bool was_recorded_malformed = std::binary_search(
                                    malformed_cmd_indices.begin(),
                                    malformed_cmd_indices.end(),
                                    c);
                                if (!was_recorded_malformed) {
                                    report.add_error(std::format(
                                        "CommandQueue index {} corrupt frame ({}) not accounted as CommandMalformed",
                                        c,
                                        parsed.error()));
                                }
                            }
                            ++report.commands_verified;
                        }
                    }
                    report.command_stream_digest = cmd_hasher.digest();
                }
            }
        }

        // 3. Verify all snapshot files in `<dir>/snaps/`
        if (opts.verify_snapshots && std::filesystem::exists(cfg.snaps_dir(), ec)) {
            for (const auto& entry : std::filesystem::directory_iterator(cfg.snaps_dir(), ec)) {
                if (!entry.is_regular_file(ec)) {
                    continue;
                }
                const std::string fname = entry.path().filename().string();
                int64_t snap_idx = -1;
                if (!SnapshotStore::parse_snapshot_filename(fname, snap_idx)) {
                    continue;
                }
                auto vh = snap_store.verify_snapshot_file(snap_idx);
                if (!vh) {
                    report.add_error(
                        std::format("Snapshot {} verification failed: {}", fname, vh.error()));
                } else {
                    ++report.snapshots_verified;
                }
            }
        }

        // 4. Verify all output checkpoint files in `<dir>/checkpoints/`
        if (opts.verify_checkpoints && std::filesystem::exists(cfg.checkpoints_dir(), ec)) {
            for (const auto& entry :
                 std::filesystem::directory_iterator(cfg.checkpoints_dir(), ec)) {
                if (!entry.is_regular_file(ec) || entry.path().extension() != ".chk") {
                    continue;
                }
                auto chk = OutputCheckpointFile::open_ro(entry.path());
                if (!chk) {
                    report.add_error(std::format(
                        "Output checkpoint {} corrupt: {}",
                        entry.path().filename().string(),
                        chk.error()));
                } else {
                    ++report.checkpoints_verified;
                }
            }
        }

        return report;
    }

private:
    [[nodiscard]] static bool has_queue_files(
        const std::filesystem::path& dir,
        std::string_view queue_name) noexcept {
        std::error_code ec;
        if (!std::filesystem::exists(dir, ec)) {
            return false;
        }
        const std::string prefix = std::string{queue_name} + ".";
        for (const auto& entry : std::filesystem::directory_iterator(dir, ec)) {
            if (ec) {
                return false;
            }
            const std::string fn = entry.path().filename().string();
            if (fn == queue_name || fn.starts_with(prefix)) {
                return true;
            }
        }
        return false;
    }
};

struct ReplaySummary {
    int64_t start_batch_index{0};
    int64_t next_batch_index{0};
    int64_t last_command_index{-1};
    uint64_t batches_replayed{0};
    uint64_t logical_time_ns{0};
    uint64_t app_state_digest{0};
    uint64_t full_engine_digest{0};
};

struct BacktestDiffReport {
    bool identical{true};
    uint64_t commands_replayed{0};
    uint64_t batches_compared{0};
    int64_t first_diff_batch_index{-1};
    std::string diff_description{};
    uint64_t candidate_state_digest{0};
};

/**
 * Deterministic Event Replay & Command Backtesting Harness (`ReplayHarness<App>`).
 */
template <EventSourcedApp App>
class ReplayHarness {
public:
    [[nodiscard]] static Result<ReplaySummary> replay_events(
        const WorkspaceConfig& cfg,
        App& app,
        typename App::State* out_final_state = nullptr) {
        auto follower = EventFollower<App>::create(cfg, app);
        if (!follower) {
            return std::unexpected(follower.error());
        }
        const int64_t start_b = follower->next_batch_index();
        auto count = follower->catch_up();
        if (!count) {
            return std::unexpected(count.error());
        }
        if (out_final_state != nullptr) {
            *out_final_state = follower->state();
        }
        return ReplaySummary{
            .start_batch_index  = start_b,
            .next_batch_index   = follower->next_batch_index(),
            .last_command_index = follower->last_command_index(),
            .batches_replayed   = *count,
            .logical_time_ns    = follower->logical_time_ns(),
            .app_state_digest   = follower->state_digest(),
            .full_engine_digest = follower->full_digest(),
        };
    }

    /**
     * Re-executes the recorded `CommandQueue` of `recorded_cfg` against `candidate_app`
     * inside an isolated `sandbox_dir` and diffs the resulting `EventQueue` stream
     * batch-by-batch against the recorded `EventQueue` (ignoring `LeaderPromoted` epochs).
     */
    [[nodiscard]] static Result<BacktestDiffReport> backtest_commands_and_diff(
        const WorkspaceConfig& recorded_cfg,
        App& candidate_app,
        const std::filesystem::path& sandbox_dir) {
        std::error_code ec;
        std::filesystem::remove_all(sandbox_dir, ec);
        std::filesystem::create_directories(sandbox_dir, ec);
        if (ec) {
            return std::unexpected(Error::from_errno(ec.value()));
        }

        auto src_cmd_reader = mmapq::IndexedReader::create(
            recorded_cfg.directory(),
            recorded_cfg.get_command_queue_name(),
            recorded_cfg.get_command_ring_size(),
            recorded_cfg.get_timeout(),
            recorded_cfg.get_read_runtime());
        if (!src_cmd_reader) {
            return std::unexpected(Error::from_mmapq(src_cmd_reader.error()));
        }

        auto cmd_start = src_cmd_reader->start_index();
        auto cmd_last = src_cmd_reader->last_index();
        if (!cmd_start || !cmd_last) {
            return std::unexpected(Error{ErrorCode::IoError});
        }
        if (*cmd_start > 0) {
            // Backtesting from genesis requires commands starting at index 0.
            return std::unexpected(Error{ErrorCode::CommandLogTruncated});
        }

        BacktestDiffReport report{};
        if (!cmd_last->has_value()) {
            return report;
        }

        WorkspaceConfig sandbox_cfg = recorded_cfg;
        // Re-target sandbox_cfg to sandbox_dir preserving queue names & geometry
        WorkspaceConfig sb{sandbox_dir};
        sb.command_queue_name(recorded_cfg.get_command_queue_name())
            .event_queue_name(recorded_cfg.get_event_queue_name())
            .command_geometry(
                recorded_cfg.get_command_region_size(),
                recorded_cfg.get_command_ring_size(),
                recorded_cfg.get_command_max_file_size())
            .event_geometry(
                recorded_cfg.get_event_region_size(),
                recorded_cfg.get_event_ring_size(),
                recorded_cfg.get_event_max_file_size())
            .timeout(recorded_cfg.get_timeout())
            .archivable(recorded_cfg.is_archivable())
            .enable_crc32c(recorded_cfg.is_crc32c_enabled())
            .sequence_policy(recorded_cfg.get_sequence_policy())
            .max_timers_capacity(recorded_cfg.get_max_timers_capacity())
            .max_timers_per_command(recorded_cfg.get_max_timers_per_command());

        mmapq::transfer::CopyOptions copy_opts{};
        copy_opts.mode = mmapq::transfer::StartIndexMode::Preserve;
        auto copied = mmapq::transfer::copy_queue(
            *src_cmd_reader,
            sandbox_dir,
            sb.get_command_queue_name(),
            0,
            **cmd_last,
            std::move(copy_opts));
        if (!copied) {
            return std::unexpected(Error::from_mmapq(copied.error()));
        }

        auto proc = CommandProcessor<App>::create(sb, candidate_app);
        if (!proc) {
            return std::unexpected(proc.error());
        }

        for (;;) {
            auto st = proc->step();
            if (!st) {
                return std::unexpected(st.error());
            }
            if (*st == ProcessorStepStatus::Idle) {
                break;
            }
            ++report.commands_replayed;
        }
        report.candidate_state_digest = proc->state_digest();

        // Compare recorded EventQueue vs candidate EventQueue command-by-command
        auto rec_evt_reader = mmapq::IndexedBatchReader::create(
            recorded_cfg.directory(),
            recorded_cfg.get_event_queue_name(),
            recorded_cfg.get_event_ring_size(),
            recorded_cfg.get_timeout(),
            recorded_cfg.get_read_runtime());
        auto cand_evt_reader = mmapq::IndexedBatchReader::create(
            sb.directory(),
            sb.get_event_queue_name(),
            sb.get_event_ring_size(),
            sb.get_timeout(),
            sb.get_read_runtime());
        if (!rec_evt_reader || !cand_evt_reader) {
            return std::unexpected(Error{ErrorCode::IoError});
        }

        for (int64_t cmd_i = 0; cmd_i <= **cmd_last; ++cmd_i) {
            auto rec_b = CausalLookup::find_batch_by_command_index(*rec_evt_reader, cmd_i, true);
            auto cand_b = CausalLookup::find_batch_by_command_index(*cand_evt_reader, cmd_i, true);
            if (!rec_b || !cand_b) {
                report.identical = false;
                report.first_diff_batch_index = cmd_i;
                report.diff_description =
                    std::format("missing causal batch for command_index={}", cmd_i);
                return report;
            }
            ++report.batches_compared;
            if (rec_b->events.size() != cand_b->events.size()) {
                report.identical = false;
                report.first_diff_batch_index = cand_b->batch_index;
                report.diff_description = std::format(
                    "command_index={} event count mismatch: recorded={} vs candidate={}",
                    cmd_i,
                    rec_b->events.size(),
                    cand_b->events.size());
                return report;
            }
            for (std::size_t e = 0; e < rec_b->events.size(); ++e) {
                const auto& re = rec_b->events[e];
                const auto& ce = cand_b->events[e];
                if (re.header.msg_type != ce.header.msg_type ||
                    re.header.payload_version != ce.header.payload_version ||
                    re.header.event_time_ns != ce.header.event_time_ns ||
                    re.payload != ce.payload) {
                    report.identical = false;
                    report.first_diff_batch_index = cand_b->batch_index;
                    report.diff_description = std::format(
                        "command_index={} event[{}] divergence (recorded msg_type={:#x} len={}, candidate msg_type={:#x} len={})",
                        cmd_i,
                        e,
                        re.header.msg_type,
                        re.payload.size(),
                        ce.header.msg_type,
                        ce.payload.size());
                    return report;
                }
            }
        }

        return report;
    }
};

} // namespace nes
