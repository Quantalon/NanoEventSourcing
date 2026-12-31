#pragma once

#include <cstdint>
#include <string_view>

namespace nes {

inline constexpr uint32_t kVersionMajor = 0;
inline constexpr uint32_t kVersionMinor = 1;
inline constexpr uint32_t kVersionPatch = 0;

[[nodiscard]] constexpr std::string_view version_string() noexcept {
    return "0.1.0";
}

[[nodiscard]] constexpr uint32_t version_number() noexcept {
    return (kVersionMajor << 16U) | (kVersionMinor << 8U) | kVersionPatch;
}

} // namespace nes
