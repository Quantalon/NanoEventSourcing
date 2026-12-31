#pragma once

#include <algorithm>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <optional>
#include <utility>
#include <vector>

#include "nes/detail/hash.hpp"
#include "nes/detail/snapshot_stream.hpp"
#include "nes/error.hpp"
#include "nes/sender.hpp"
#include "nes/system_messages.hpp"

namespace nes {

/**
 * Deterministic pre-allocated binary min-heap of `TimerEntry` items with $O(\log N)$
 * schedule/upsert, cancel, and expiration, ordered strictly by `(deadline_ns, timer_id)`.
 *
 * Uses a pre-allocated open-addressing flat hash index with backward-shift deletion
 * so steady-state scheduling, cancellation, and firing perform zero heap allocations
 * and never accumulate tombstones.
 */
class TimerHeap {
public:
    static constexpr uint32_t kSnapshotMagic = 0x524D544EU; // 'NTMR'

    explicit TimerHeap(std::size_t max_timers = 65536) {
        init_capacity(max_timers);
    }

    void reset() noexcept {
        heap_.clear();
        for (auto& slot : index_) {
            slot = IndexSlot{};
        }
    }

    void reserve(std::size_t max_timers) {
        auto saved = heap_;
        init_capacity(max_timers);
        for (const auto& entry : saved) {
            (void)apply_scheduled(entry);
        }
    }

    [[nodiscard]] std::size_t size() const noexcept { return heap_.size(); }
    [[nodiscard]] std::size_t capacity() const noexcept { return max_timers_; }
    [[nodiscard]] bool empty() const noexcept { return heap_.empty(); }

    [[nodiscard]] bool contains(uint64_t timer_id) const noexcept {
        return find_index_slot(timer_id) != nullptr;
    }

    [[nodiscard]] bool can_schedule(uint64_t timer_id) const noexcept {
        if (timer_id == 0ULL) {
            return false;
        }
        return contains(timer_id) || heap_.size() < max_timers_;
    }

    [[nodiscard]] const TimerEntry* find(uint64_t timer_id) const noexcept {
        const IndexSlot* slot = find_index_slot(timer_id);
        if (slot == nullptr) {
            return nullptr;
        }
        return &heap_[slot->heap_pos];
    }

    [[nodiscard]] const TimerEntry* peek_earliest() const noexcept {
        return heap_.empty() ? nullptr : &heap_.front();
    }

    [[nodiscard]] std::optional<uint64_t> next_deadline_ns() const noexcept {
        if (heap_.empty()) {
            return std::nullopt;
        }
        return heap_.front().deadline_ns;
    }

    [[nodiscard]] Result<void> apply_scheduled(const TimerEntry& entry) noexcept {
        if (entry.timer_id == 0ULL) {
            return std::unexpected(Error{ErrorCode::InvalidArgument});
        }
        if (IndexSlot* existing = find_index_slot_mut(entry.timer_id); existing != nullptr) {
            const std::size_t pos = existing->heap_pos;
            heap_[pos] = entry;
            sift_up(pos);
            sift_down(pos);
            return {};
        }
        if (heap_.size() >= max_timers_) {
            return std::unexpected(Error{ErrorCode::TimerTableFull});
        }
        const std::size_t pos = heap_.size();
        heap_.push_back(entry);
        if (!insert_index_slot(entry.timer_id, static_cast<uint32_t>(pos))) {
            heap_.pop_back();
            return std::unexpected(Error{ErrorCode::TimerTableFull});
        }
        sift_up(pos);
        return {};
    }

    bool apply_cancelled(uint64_t timer_id) noexcept {
        IndexSlot* slot = find_index_slot_mut(timer_id);
        if (slot == nullptr) {
            return false;
        }
        const std::size_t pos = slot->heap_pos;
        erase_index_slot(slot);

        const std::size_t last = heap_.size() - 1U;
        if (pos != last) {
            heap_[pos] = heap_[last];
            update_heap_pos(heap_[pos].timer_id, static_cast<uint32_t>(pos));
            heap_.pop_back();
            sift_up(pos);
            sift_down(pos);
        } else {
            heap_.pop_back();
        }
        return true;
    }

    void apply_fired(const TimerFiredPayload& fired) noexcept {
        if (fired.next_deadline_ns == 0ULL) {
            (void)apply_cancelled(fired.timer_id);
            return;
        }
        if (IndexSlot* existing = find_index_slot_mut(fired.timer_id); existing != nullptr) {
            const std::size_t pos = existing->heap_pos;
            heap_[pos].deadline_ns = fired.next_deadline_ns;
            sift_up(pos);
            sift_down(pos);
        }
    }

    [[nodiscard]] Result<void> save_snapshot(SnapshotWriter& writer) const {
        std::vector<TimerEntry> sorted = heap_;
        std::sort(sorted.begin(), sorted.end(), less_than);

        if (auto r = writer.write_u32(kSnapshotMagic); !r) return r;
        if (auto r = writer.write_u32(static_cast<uint32_t>(sorted.size())); !r) return r;
        for (const auto& entry : sorted) {
            if (auto r = writer.write_trivial(entry); !r) return r;
        }
        return {};
    }

    [[nodiscard]] Result<void> load_snapshot(SnapshotReader& reader) {
        auto magic = reader.read_u32();
        if (!magic || *magic != kSnapshotMagic) {
            return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
        }
        auto count = reader.read_u32();
        if (!count) {
            return std::unexpected(count.error());
        }
        if (*count > max_timers_) {
            init_capacity(*count);
        } else {
            reset();
        }
        for (uint32_t i = 0; i < *count; ++i) {
            auto entry = reader.read_trivial<TimerEntry>();
            if (!entry) {
                return std::unexpected(entry.error());
            }
            if (auto r = apply_scheduled(*entry); !r) {
                return r;
            }
        }
        return {};
    }

    [[nodiscard]] uint64_t digest() const noexcept {
        std::vector<TimerEntry> sorted = heap_;
        std::sort(sorted.begin(), sorted.end(), less_than);
        detail::RollingHasher64 h{0x5449'4D45'5253ULL};
        h.update_u64(static_cast<uint64_t>(sorted.size()));
        for (const auto& entry : sorted) {
            h.update_value(entry);
        }
        return h.digest();
    }

    [[nodiscard]] static constexpr bool less_than(
        const TimerEntry& a,
        const TimerEntry& b) noexcept {
        if (a.deadline_ns != b.deadline_ns) {
            return a.deadline_ns < b.deadline_ns;
        }
        return a.timer_id < b.timer_id;
    }

private:
    struct IndexSlot {
        uint64_t timer_id{0};
        uint32_t heap_pos{0};
        uint32_t occupied{0};
    };

    void init_capacity(std::size_t max_timers) {
        max_timers_ = std::max<std::size_t>(1U, max_timers);
        heap_.clear();
        heap_.reserve(max_timers_);
        const std::size_t table_cap =
            std::bit_ceil(std::max<std::size_t>(16U, max_timers_ * 2U));
        index_.assign(table_cap, IndexSlot{});
        index_mask_ = table_cap - 1U;
    }

    [[nodiscard]] static constexpr std::size_t hash_id(uint64_t id) noexcept {
        id ^= id >> 33U;
        id *= 0xFF51'AFD7'ED55'8CCDULL;
        id ^= id >> 33U;
        id *= 0xC4CE'B9FE'1A85'EC53ULL;
        id ^= id >> 33U;
        return static_cast<std::size_t>(id);
    }

    [[nodiscard]] const IndexSlot* find_index_slot(uint64_t timer_id) const noexcept {
        if (timer_id == 0ULL || index_.empty()) {
            return nullptr;
        }
        std::size_t idx = hash_id(timer_id) & index_mask_;
        for (std::size_t probe = 0; probe < index_.size(); ++probe) {
            const auto& s = index_[idx];
            if (s.occupied == 0U) {
                return nullptr;
            }
            if (s.timer_id == timer_id) {
                return &s;
            }
            idx = (idx + 1U) & index_mask_;
        }
        return nullptr;
    }

    [[nodiscard]] IndexSlot* find_index_slot_mut(uint64_t timer_id) noexcept {
        if (timer_id == 0ULL || index_.empty()) {
            return nullptr;
        }
        std::size_t idx = hash_id(timer_id) & index_mask_;
        for (std::size_t probe = 0; probe < index_.size(); ++probe) {
            auto& s = index_[idx];
            if (s.occupied == 0U) {
                return nullptr;
            }
            if (s.timer_id == timer_id) {
                return &s;
            }
            idx = (idx + 1U) & index_mask_;
        }
        return nullptr;
    }

    [[nodiscard]] bool insert_index_slot(uint64_t timer_id, uint32_t heap_pos) noexcept {
        std::size_t idx = hash_id(timer_id) & index_mask_;
        for (std::size_t probe = 0; probe < index_.size(); ++probe) {
            auto& s = index_[idx];
            if (s.occupied == 0U) {
                s.timer_id = timer_id;
                s.heap_pos = heap_pos;
                s.occupied = 1U;
                return true;
            }
            idx = (idx + 1U) & index_mask_;
        }
        return false;
    }

    void update_heap_pos(uint64_t timer_id, uint32_t new_pos) noexcept {
        if (IndexSlot* slot = find_index_slot_mut(timer_id); slot != nullptr) {
            slot->heap_pos = new_pos;
        }
    }

    // Knuth Algorithm R backward-shift deletion: zero tombstones, O(1) amortized.
    void erase_index_slot(IndexSlot* target) noexcept {
        std::size_t i = static_cast<std::size_t>(target - index_.data());
        std::size_t j = i;
        for (;;) {
            j = (j + 1U) & index_mask_;
            if (index_[j].occupied == 0U) {
                break;
            }
            const std::size_t k = hash_id(index_[j].timer_id) & index_mask_;
            // Check whether k lies cyclically in (i, j]; if not, entry j can move back to i.
            const bool k_in_cyclic_interval =
                (i <= j) ? (i < k && k <= j) : (i < k || k <= j);
            if (!k_in_cyclic_interval) {
                index_[i] = index_[j];
                i = j;
            }
        }
        index_[i] = IndexSlot{};
    }

    void swap_heap_nodes(std::size_t a, std::size_t b) noexcept {
        std::swap(heap_[a], heap_[b]);
        update_heap_pos(heap_[a].timer_id, static_cast<uint32_t>(a));
        update_heap_pos(heap_[b].timer_id, static_cast<uint32_t>(b));
    }

    void sift_up(std::size_t pos) noexcept {
        while (pos > 0U) {
            const std::size_t parent = (pos - 1U) / 2U;
            if (!less_than(heap_[pos], heap_[parent])) {
                break;
            }
            swap_heap_nodes(pos, parent);
            pos = parent;
        }
    }

    void sift_down(std::size_t pos) noexcept {
        const std::size_t n = heap_.size();
        for (;;) {
            const std::size_t left = pos * 2U + 1U;
            const std::size_t right = left + 1U;
            std::size_t smallest = pos;
            if (left < n && less_than(heap_[left], heap_[smallest])) {
                smallest = left;
            }
            if (right < n && less_than(heap_[right], heap_[smallest])) {
                smallest = right;
            }
            if (smallest == pos) {
                break;
            }
            swap_heap_nodes(pos, smallest);
            pos = smallest;
        }
    }

    std::size_t max_timers_{65536};
    std::vector<TimerEntry> heap_{};
    std::vector<IndexSlot> index_{};
    std::size_t index_mask_{0};
};

[[nodiscard]] inline uint64_t realtime_wall_clock_ns() noexcept {
    struct timespec ts{};
    (void)::clock_gettime(CLOCK_REALTIME, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
           static_cast<uint64_t>(ts.tv_nsec);
}

/**
 * Demand-driven logical clock pulse emitter (`SystemCmd::AdvanceTime`).
 *
 * Emits a 40-byte `AdvanceTime` command ONLY when either:
 *   1. `wall_clock_ns >= next_timer_deadline_ns`, OR
 *   2. `heartbeat_interval` has elapsed since the last emitted pulse.
 * Guarantees sub-millisecond timer precision with zero idle log bloat.
 */
class TimeDriver {
public:
    TimeDriver() noexcept = default;

    [[nodiscard]] static Result<TimeDriver> create(
        const WorkspaceConfig& cfg,
        std::chrono::nanoseconds heartbeat_interval = std::chrono::milliseconds{1},
        std::optional<uint8_t> fixed_appender_id = std::nullopt) {
        auto sender = CommandSender::create(cfg, 0U, fixed_appender_id);
        if (!sender) {
            return std::unexpected(sender.error());
        }
        const uint64_t hb_ns = heartbeat_interval.count() > 0
                                   ? static_cast<uint64_t>(heartbeat_interval.count())
                                   : 0ULL;
        return TimeDriver{std::move(*sender), hb_ns};
    }

    [[nodiscard]] Result<bool> poll_once(
        uint64_t wall_clock_ns,
        std::optional<uint64_t> next_timer_deadline_ns = std::nullopt) noexcept {
        if (wall_clock_ns <= last_emitted_ns_) {
            return false;
        }
        const bool timer_due =
            next_timer_deadline_ns.has_value() && wall_clock_ns >= *next_timer_deadline_ns;
        const bool heartbeat_due =
            heartbeat_interval_ns_ > 0ULL &&
            (last_emitted_ns_ == 0ULL || wall_clock_ns >= last_emitted_ns_ + heartbeat_interval_ns_);

        if (!timer_due && !heartbeat_due) {
            return false;
        }

        auto idx = sender_.send_advance_time(wall_clock_ns);
        if (!idx) {
            return std::unexpected(idx.error());
        }
        last_emitted_ns_ = wall_clock_ns;
        return true;
    }

    [[nodiscard]] Result<int64_t> force_advance(uint64_t target_time_ns) noexcept {
        auto idx = sender_.send_advance_time(target_time_ns);
        if (!idx) {
            return std::unexpected(idx.error());
        }
        if (target_time_ns > last_emitted_ns_) {
            last_emitted_ns_ = target_time_ns;
        }
        return *idx;
    }

    [[nodiscard]] uint64_t last_emitted_ns() const noexcept { return last_emitted_ns_; }

private:
    TimeDriver(CommandSender sender, uint64_t heartbeat_interval_ns) noexcept
        : sender_(std::move(sender)),
          heartbeat_interval_ns_(heartbeat_interval_ns) {}

    CommandSender sender_{};
    uint64_t heartbeat_interval_ns_{1'000'000ULL};
    uint64_t last_emitted_ns_{0};
};

} // namespace nes
