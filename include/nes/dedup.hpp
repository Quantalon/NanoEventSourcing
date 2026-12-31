#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include "nes/config.hpp"
#include "nes/detail/hash.hpp"
#include "nes/detail/snapshot_stream.hpp"
#include "nes/error.hpp"

namespace nes {

enum class SequenceVerdict : uint8_t {
    Accept    = 0,
    Duplicate = 1,
    Gap       = 2,
};

struct SequenceCheckResult {
    SequenceVerdict verdict{SequenceVerdict::Accept};
    uint64_t reference_seq{0}; // last_seen_seq on Duplicate/Accept; expected_seq on Gap
};

/**
 * Deterministic per-gateway `(source_id, source_seq)` deduplication and gap tracker.
 *
 * - Dense sources `1 .. MaxDenseSources - 1` use an L1-resident contiguous array (~1 ns, 0 alloc).
 * - Sparse sources `>= MaxDenseSources` use a pre-allocated power-of-two open-addressing table.
 */
template <std::size_t MaxDenseSources = 1024>
class SourceSequenceTracker {
    static_assert(MaxDenseSources >= 2, "MaxDenseSources must be at least 2");

public:
    static constexpr uint32_t kSnapshotMagic = 0x5145534EU; // 'NSEQ'

    struct SparseEntry {
        uint32_t source_id{0};
        uint32_t occupied{0};
        uint64_t last_seq{0};
    };

    explicit SourceSequenceTracker(std::size_t sparse_capacity = 4096) {
        init_sparse_table(sparse_capacity);
    }

    void reset() noexcept {
        dense_.fill(0ULL);
        for (auto& slot : sparse_) {
            slot = SparseEntry{};
        }
        sparse_used_ = 0;
    }

    void reserve_sparse(std::size_t sparse_capacity) {
        std::vector<std::pair<uint32_t, uint64_t>> saved;
        saved.reserve(sparse_used_);
        for (const auto& slot : sparse_) {
            if (slot.occupied != 0U && slot.last_seq != 0U) {
                saved.emplace_back(slot.source_id, slot.last_seq);
            }
        }
        init_sparse_table(sparse_capacity);
        for (const auto& [sid, seq] : saved) {
            (void)set_sequence(sid, seq);
        }
    }

    [[nodiscard]] uint64_t last_sequence(uint32_t source_id) const noexcept {
        if (source_id == 0U) {
            return 0ULL;
        }
        if (source_id < MaxDenseSources) {
            return dense_[source_id];
        }
        const SparseEntry* found = find_sparse(source_id);
        return found != nullptr ? found->last_seq : 0ULL;
    }

    [[nodiscard]] Result<SequenceCheckResult> check(
        uint32_t source_id,
        uint64_t source_seq,
        SequencePolicy policy) const noexcept {
        if (policy == SequencePolicy::Unchecked || source_id == 0U || source_seq == 0ULL) {
            return SequenceCheckResult{SequenceVerdict::Accept, 0ULL};
        }

        uint64_t last = 0ULL;
        if (source_id < MaxDenseSources) {
            last = dense_[source_id];
        } else {
            const SparseEntry* found = find_sparse(source_id);
            if (found != nullptr) {
                last = found->last_seq;
            } else if (!can_insert_sparse()) {
                return std::unexpected(Error{ErrorCode::SourceTableFull});
            }
        }

        if (source_seq <= last) {
            return SequenceCheckResult{SequenceVerdict::Duplicate, last};
        }
        if (policy == SequencePolicy::StrictContiguous && source_seq > last + 1ULL) {
            return SequenceCheckResult{SequenceVerdict::Gap, last + 1ULL};
        }
        return SequenceCheckResult{SequenceVerdict::Accept, last};
    }

    [[nodiscard]] Result<void> apply_accepted(
        uint32_t source_id,
        uint64_t source_seq) noexcept {
        if (source_id == 0U || source_seq == 0ULL) {
            return {};
        }
        if (source_id < MaxDenseSources) {
            if (source_seq > dense_[source_id]) {
                dense_[source_id] = source_seq;
            }
            return {};
        }
        SparseEntry* slot = find_or_insert_sparse(source_id);
        if (slot == nullptr) {
            return std::unexpected(Error{ErrorCode::SourceTableFull});
        }
        if (source_seq > slot->last_seq) {
            slot->last_seq = source_seq;
        }
        return {};
    }

    [[nodiscard]] Result<void> save_snapshot(SnapshotWriter& writer) const {
        auto entries = collect_active_sorted();
        if (auto r = writer.write_u32(kSnapshotMagic); !r) return r;
        if (auto r = writer.write_u32(static_cast<uint32_t>(entries.size())); !r) return r;
        for (const auto& [sid, seq] : entries) {
            if (auto r = writer.write_u32(sid); !r) return r;
            if (auto r = writer.write_u64(seq); !r) return r;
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
        reset();
        if (*count > sparse_.size() / 2U) {
            init_sparse_table(static_cast<std::size_t>(*count) * 2U + 16U);
        }
        for (uint32_t i = 0; i < *count; ++i) {
            auto sid = reader.read_u32();
            auto seq = reader.read_u64();
            if (!sid || !seq || *sid == 0U) {
                return std::unexpected(Error{ErrorCode::SnapshotCorrupt});
            }
            if (auto r = set_sequence(*sid, *seq); !r) {
                return r;
            }
        }
        return {};
    }

    [[nodiscard]] uint64_t digest() const noexcept {
        detail::RollingHasher64 h{0x4445'4455'5031ULL};
        for (uint32_t sid = 1; sid < MaxDenseSources; ++sid) {
            if (dense_[sid] != 0ULL) {
                h.update_u32(sid);
                h.update_u64(dense_[sid]);
            }
        }
        if (sparse_used_ > 0) {
            auto sparse_entries = collect_sparse_sorted();
            for (const auto& [sid, seq] : sparse_entries) {
                h.update_u32(sid);
                h.update_u64(seq);
            }
        }
        return h.digest();
    }

private:
    void init_sparse_table(std::size_t requested_capacity) {
        if (requested_capacity == 0) {
            sparse_.clear();
            sparse_mask_ = 0;
            sparse_used_ = 0;
            sparse_max_load_ = 0;
            return;
        }
        const std::size_t table_size = std::bit_ceil(std::max<std::size_t>(16U, requested_capacity * 2U));
        sparse_.assign(table_size, SparseEntry{});
        sparse_mask_ = table_size - 1U;
        sparse_used_ = 0;
        sparse_max_load_ = (table_size * 3U) / 4U;
    }

    [[nodiscard]] static constexpr std::size_t hash_source(uint32_t sid) noexcept {
        uint64_t x = sid;
        x = (x ^ (x >> 16U)) * 0x45D9'F3BU;
        x = (x ^ (x >> 16U)) * 0x45D9'F3BU;
        x = x ^ (x >> 16U);
        return static_cast<std::size_t>(x);
    }

    [[nodiscard]] bool can_insert_sparse() const noexcept {
        return !sparse_.empty() && sparse_used_ < sparse_max_load_;
    }

    [[nodiscard]] const SparseEntry* find_sparse(uint32_t sid) const noexcept {
        if (sparse_.empty()) {
            return nullptr;
        }
        std::size_t idx = hash_source(sid) & sparse_mask_;
        for (std::size_t probe = 0; probe < sparse_.size(); ++probe) {
            const auto& slot = sparse_[idx];
            if (slot.occupied == 0U) {
                return nullptr;
            }
            if (slot.source_id == sid) {
                return &slot;
            }
            idx = (idx + 1U) & sparse_mask_;
        }
        return nullptr;
    }

    [[nodiscard]] SparseEntry* find_or_insert_sparse(uint32_t sid) noexcept {
        if (sparse_.empty()) {
            return nullptr;
        }
        std::size_t idx = hash_source(sid) & sparse_mask_;
        for (std::size_t probe = 0; probe < sparse_.size(); ++probe) {
            auto& slot = sparse_[idx];
            if (slot.occupied == 0U) {
                if (sparse_used_ >= sparse_max_load_) {
                    return nullptr;
                }
                slot.source_id = sid;
                slot.occupied = 1U;
                slot.last_seq = 0ULL;
                ++sparse_used_;
                return &slot;
            }
            if (slot.source_id == sid) {
                return &slot;
            }
            idx = (idx + 1U) & sparse_mask_;
        }
        return nullptr;
    }

    [[nodiscard]] Result<void> set_sequence(uint32_t sid, uint64_t seq) noexcept {
        if (sid < MaxDenseSources) {
            dense_[sid] = seq;
            return {};
        }
        SparseEntry* slot = find_or_insert_sparse(sid);
        if (slot == nullptr) {
            return std::unexpected(Error{ErrorCode::SourceTableFull});
        }
        slot->last_seq = seq;
        return {};
    }

    [[nodiscard]] std::vector<std::pair<uint32_t, uint64_t>> collect_sparse_sorted() const {
        std::vector<std::pair<uint32_t, uint64_t>> out;
        out.reserve(sparse_used_);
        for (const auto& slot : sparse_) {
            if (slot.occupied != 0U && slot.last_seq != 0ULL) {
                out.emplace_back(slot.source_id, slot.last_seq);
            }
        }
        std::sort(out.begin(), out.end());
        return out;
    }

    [[nodiscard]] std::vector<std::pair<uint32_t, uint64_t>> collect_active_sorted() const {
        std::vector<std::pair<uint32_t, uint64_t>> out;
        for (uint32_t sid = 1; sid < MaxDenseSources; ++sid) {
            if (dense_[sid] != 0ULL) {
                out.emplace_back(sid, dense_[sid]);
            }
        }
        auto sp = collect_sparse_sorted();
        out.insert(out.end(), sp.begin(), sp.end());
        return out;
    }

    std::array<uint64_t, MaxDenseSources> dense_{};
    std::vector<SparseEntry> sparse_{};
    std::size_t sparse_mask_{0};
    std::size_t sparse_used_{0};
    std::size_t sparse_max_load_{0};
};

} // namespace nes
