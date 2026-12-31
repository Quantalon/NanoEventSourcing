#pragma once

#include <algorithm>
#include <cstdint>

namespace nes {

/**
 * Deterministic monotonic logical clock driven purely by sequenced commands and events.
 *
 * Eliminates `clock_gettime` non-determinism from domain logic:
 * - On command ingress decision: `now = max(now, cmd.ingress_time_ns)`
 * - On event application/replay: `now = evt.event_time_ns`
 */
class DeterministicClock {
public:
    constexpr DeterministicClock() noexcept = default;
    constexpr explicit DeterministicClock(uint64_t initial_ns) noexcept : now_ns_(initial_ns) {}

    [[nodiscard]] constexpr uint64_t now_ns() const noexcept { return now_ns_; }

    constexpr uint64_t advance_to(uint64_t candidate_ns) noexcept {
        now_ns_ = std::max(now_ns_, candidate_ns);
        return now_ns_;
    }

    constexpr void apply_event_time(uint64_t event_time_ns) noexcept {
        now_ns_ = event_time_ns;
    }

    constexpr void reset(uint64_t initial_ns = 0) noexcept {
        now_ns_ = initial_ns;
    }

private:
    uint64_t now_ns_{0};
};

} // namespace nes
