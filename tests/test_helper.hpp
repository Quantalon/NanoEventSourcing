#pragma once

#include <atomic>
#include <cstdint>
#include <filesystem>
#include <format>
#include <string_view>

#include <unistd.h>

#include "nes/config.hpp"

namespace nes::test {

class TempWorkspace {
public:
    explicit TempWorkspace(std::string_view prefix) {
        static std::atomic<uint64_t> counter{0};
        const uint64_t id = counter.fetch_add(1, std::memory_order_relaxed);
        path_ = std::filesystem::temp_directory_path() /
                std::format("nes_test_{}_{}_{}", prefix, static_cast<long>(::getpid()), id);
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
        std::filesystem::create_directories(path_, ec);
    }

    TempWorkspace(const TempWorkspace&) = delete;
    TempWorkspace& operator=(const TempWorkspace&) = delete;

    ~TempWorkspace() {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

    [[nodiscard]] WorkspaceConfig small_config(bool archivable = true) const {
        return WorkspaceConfig{path_}
            .queue_geometry(32768, 4, 65536)
            .archivable(archivable);
    }

private:
    std::filesystem::path path_{};
};

} // namespace nes::test
