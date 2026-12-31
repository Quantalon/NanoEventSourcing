#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>
#include <utility>

#include "mmapq/config.hpp"
#include "mmapq/runtime.hpp"

namespace nes {

enum class SequencePolicy : uint8_t {
    Unchecked        = 0,
    MonotonicDedup   = 1,
    StrictContiguous = 2,
};

/**
 * Unified workspace configuration for `NanoEventSourcing`.
 *
 * Manages directory conventions (`commands`, `events`, `snaps/`, `checkpoints/`,
 * `leader.lock`, `leader.lease`, `snapshotter.lock`) and queue geometry parameters.
 */
class WorkspaceConfig {
public:
    explicit WorkspaceConfig(std::filesystem::path directory)
        : directory_(std::move(directory)) {}

    WorkspaceConfig& command_queue_name(std::string_view name) {
        command_queue_name_ = std::string{name};
        return *this;
    }

    WorkspaceConfig& event_queue_name(std::string_view name) {
        event_queue_name_ = std::string{name};
        return *this;
    }

    WorkspaceConfig& command_geometry(
        int32_t region_size,
        int32_t ring_size,
        int64_t max_file_size) noexcept {
        cmd_region_size_ = region_size;
        cmd_ring_size_ = ring_size;
        cmd_max_file_size_ = max_file_size;
        return *this;
    }

    WorkspaceConfig& event_geometry(
        int32_t region_size,
        int32_t ring_size,
        int64_t max_file_size) noexcept {
        evt_region_size_ = region_size;
        evt_ring_size_ = ring_size;
        evt_max_file_size_ = max_file_size;
        return *this;
    }

    WorkspaceConfig& queue_geometry(
        int32_t region_size,
        int32_t ring_size,
        int64_t max_file_size) noexcept {
        command_geometry(region_size, ring_size, max_file_size);
        event_geometry(region_size, ring_size, max_file_size);
        return *this;
    }

    WorkspaceConfig& regions_to_map_ahead(int32_t count) noexcept {
        regions_to_map_ahead_ = count;
        return *this;
    }

    WorkspaceConfig& timeout(std::chrono::nanoseconds d) noexcept {
        timeout_ = d;
        return *this;
    }

    WorkspaceConfig& archivable(bool enabled = true) noexcept {
        archivable_ = enabled;
        return *this;
    }

    WorkspaceConfig& leader_appender_id(uint8_t id) noexcept {
        leader_appender_id_ = id;
        return *this;
    }

    WorkspaceConfig& enable_crc32c(bool enabled = true) noexcept {
        enable_crc32c_ = enabled;
        return *this;
    }

    WorkspaceConfig& sequence_policy(SequencePolicy policy) noexcept {
        sequence_policy_ = policy;
        return *this;
    }

    WorkspaceConfig& sparse_source_capacity(std::size_t cap) noexcept {
        sparse_source_capacity_ = cap;
        return *this;
    }

    WorkspaceConfig& max_timers_capacity(std::size_t cap) noexcept {
        max_timers_capacity_ = cap;
        return *this;
    }

    WorkspaceConfig& max_timers_per_command(std::size_t count) noexcept {
        max_timers_per_command_ = count;
        return *this;
    }

    WorkspaceConfig& snapshot_keep_count(std::size_t count) noexcept {
        snapshot_keep_count_ = count > 0 ? count : 1;
        return *this;
    }

    WorkspaceConfig& runtime(const mmapq::Runtime& rt) noexcept {
        write_runtime_ = &rt;
        read_runtime_ = &rt;
        return *this;
    }

    WorkspaceConfig& runtime(const mmapq::Runtime* rt) noexcept {
        write_runtime_ = rt;
        read_runtime_ = rt;
        return *this;
    }

    WorkspaceConfig& write_runtime(const mmapq::Runtime* rt) noexcept {
        write_runtime_ = rt;
        return *this;
    }

    WorkspaceConfig& read_runtime(const mmapq::Runtime* rt) noexcept {
        read_runtime_ = rt;
        return *this;
    }

    [[nodiscard]] const std::filesystem::path& directory() const noexcept { return directory_; }
    [[nodiscard]] const std::string& get_command_queue_name() const noexcept {
        return command_queue_name_;
    }
    [[nodiscard]] const std::string& get_event_queue_name() const noexcept {
        return event_queue_name_;
    }

    [[nodiscard]] int32_t get_command_region_size() const noexcept { return cmd_region_size_; }
    [[nodiscard]] int32_t get_command_ring_size() const noexcept { return cmd_ring_size_; }
    [[nodiscard]] int64_t get_command_max_file_size() const noexcept { return cmd_max_file_size_; }

    [[nodiscard]] int32_t get_event_region_size() const noexcept { return evt_region_size_; }
    [[nodiscard]] int32_t get_event_ring_size() const noexcept { return evt_ring_size_; }
    [[nodiscard]] int64_t get_event_max_file_size() const noexcept { return evt_max_file_size_; }

    [[nodiscard]] int32_t get_regions_to_map_ahead() const noexcept {
        return regions_to_map_ahead_;
    }
    [[nodiscard]] std::chrono::nanoseconds get_timeout() const noexcept { return timeout_; }
    [[nodiscard]] bool is_archivable() const noexcept { return archivable_; }
    [[nodiscard]] uint8_t get_leader_appender_id() const noexcept { return leader_appender_id_; }
    [[nodiscard]] bool is_crc32c_enabled() const noexcept { return enable_crc32c_; }
    [[nodiscard]] SequencePolicy get_sequence_policy() const noexcept { return sequence_policy_; }
    [[nodiscard]] std::size_t get_sparse_source_capacity() const noexcept {
        return sparse_source_capacity_;
    }
    [[nodiscard]] std::size_t get_max_timers_capacity() const noexcept {
        return max_timers_capacity_;
    }
    [[nodiscard]] std::size_t get_max_timers_per_command() const noexcept {
        return max_timers_per_command_;
    }
    [[nodiscard]] std::size_t get_snapshot_keep_count() const noexcept {
        return snapshot_keep_count_;
    }
    [[nodiscard]] const mmapq::Runtime* get_write_runtime() const noexcept {
        return write_runtime_;
    }
    [[nodiscard]] const mmapq::Runtime* get_read_runtime() const noexcept { return read_runtime_; }

    [[nodiscard]] mmapq::QueueConfig make_command_queue_config() const {
        return mmapq::QueueConfig{directory_, command_queue_name_}
            .region_size(cmd_region_size_)
            .ring_size(cmd_ring_size_)
            .regions_to_map_ahead(regions_to_map_ahead_)
            .max_file_size(cmd_max_file_size_)
            .timeout(timeout_)
            .archivable(archivable_)
            .write_runtime(write_runtime_)
            .read_runtime(read_runtime_);
    }

    [[nodiscard]] mmapq::QueueConfig make_event_queue_config() const {
        return mmapq::QueueConfig{directory_, event_queue_name_}
            .region_size(evt_region_size_)
            .ring_size(evt_ring_size_)
            .regions_to_map_ahead(regions_to_map_ahead_)
            .max_file_size(evt_max_file_size_)
            .timeout(timeout_)
            .archivable(archivable_)
            .write_runtime(write_runtime_)
            .read_runtime(read_runtime_);
    }

    [[nodiscard]] std::filesystem::path snaps_dir() const { return directory_ / "snaps"; }
    [[nodiscard]] std::filesystem::path checkpoints_dir() const {
        return directory_ / "checkpoints";
    }
    [[nodiscard]] std::filesystem::path leader_lock_path() const {
        return directory_ / "leader.lock";
    }
    [[nodiscard]] std::filesystem::path leader_lease_path() const {
        return directory_ / "leader.lease";
    }
    [[nodiscard]] std::filesystem::path snapshotter_lock_path() const {
        return directory_ / "snapshotter.lock";
    }

private:
    std::filesystem::path directory_;
    std::string command_queue_name_{"commands"};
    std::string event_queue_name_{"events"};

    int32_t cmd_region_size_{mmapq::QueueConfig::kDefaultRegionSize};
    int32_t cmd_ring_size_{mmapq::QueueConfig::kDefaultRingSize};
    int64_t cmd_max_file_size_{mmapq::QueueConfig::kDefaultMaxFileSize};

    int32_t evt_region_size_{mmapq::QueueConfig::kDefaultRegionSize};
    int32_t evt_ring_size_{mmapq::QueueConfig::kDefaultRingSize};
    int64_t evt_max_file_size_{mmapq::QueueConfig::kDefaultMaxFileSize};

    int32_t regions_to_map_ahead_{mmapq::QueueConfig::kDefaultRegionsToMapAhead};
    std::chrono::nanoseconds timeout_{mmapq::QueueConfig::kDefaultTimeout};
    bool archivable_{true};

    uint8_t leader_appender_id_{0};
    bool enable_crc32c_{true};
    SequencePolicy sequence_policy_{SequencePolicy::MonotonicDedup};
    std::size_t sparse_source_capacity_{4096};
    std::size_t max_timers_capacity_{65536};
    std::size_t max_timers_per_command_{1024};
    std::size_t snapshot_keep_count_{2};

    const mmapq::Runtime* write_runtime_{nullptr};
    const mmapq::Runtime* read_runtime_{nullptr};
};

} // namespace nes
