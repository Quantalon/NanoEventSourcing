#pragma once

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <expected>
#include <format>
#include <string>
#include <string_view>
#include <system_error>

#include "mmapq/admin.hpp"
#include "mmapq/error.hpp"

namespace nes {

enum class ErrorDomain : uint8_t {
    Framework   = 0,
    Mmapq       = 1,
    SystemErrno = 2,
    Admin       = 3,
};

enum class ErrorCode : int {
    Ok = 0,

    // Mapped mmapq / system codes
    TimedOut        = 1,
    InvalidArgument = 2,
    Closed          = 3,
    Corrupt         = 4,
    SchemaMismatch  = 5,
    Exists          = 6,
    FileNotFound    = 7,
    IdConflict      = 8,
    OutOfMemory     = 9,
    IoError         = 10,
    NotReady        = 11,
    CallbackAborted = 12,

    // Wire protocol & codec errors
    InvalidMagic        = 100,
    UnsupportedVersion  = 101,
    FrameTooShort       = 102,
    CrcMismatch         = 103,
    PayloadSizeMismatch = 104,
    BufferTooSmall      = 105,

    // Sequence dedup & deterministic timer errors
    SequenceDuplicate = 200,
    SequenceGap       = 201,
    SourceTableFull   = 202,
    TimerTableFull    = 203,
    TimerNotFound     = 204,

    // Leadership, engine & failover errors
    LeaderLockBusy      = 300,
    LiveLeaderDetected  = 301,
    EngineNeedsRebuild  = 302,
    CommandLogTruncated = 303,
    EmptyBatchForbidden = 304,

    // Snapshot, archiver & output checkpoint errors
    SnapshotNotFound       = 400,
    SnapshotCorrupt        = 401,
    SnapshotDigestMismatch = 402,
    CheckpointCorrupt      = 403,
    MissedLiveOutputGap    = 404,
    ArchiverBusy           = 405,

    // Audit & verification errors
    VerificationFailed = 500,
    CausalTargetNotFound = 501,

    Unknown = 999,
};

[[nodiscard]] constexpr std::string_view error_code_message(ErrorCode code) noexcept {
    switch (code) {
        case ErrorCode::Ok:                     return "ok";
        case ErrorCode::TimedOut:               return "operation timed out";
        case ErrorCode::InvalidArgument:        return "invalid argument";
        case ErrorCode::Closed:                 return "handle closed";
        case ErrorCode::Corrupt:                return "corrupt data or queue state";
        case ErrorCode::SchemaMismatch:         return "queue schema mismatch";
        case ErrorCode::Exists:                 return "resource already exists";
        case ErrorCode::FileNotFound:           return "file or entry not found";
        case ErrorCode::IdConflict:             return "appender ID already in use";
        case ErrorCode::OutOfMemory:            return "out of memory";
        case ErrorCode::IoError:                return "I/O error";
        case ErrorCode::NotReady:               return "queue not ready";
        case ErrorCode::CallbackAborted:        return "callback aborted";
        case ErrorCode::InvalidMagic:           return "invalid frame magic";
        case ErrorCode::UnsupportedVersion:     return "unsupported wire or file version";
        case ErrorCode::FrameTooShort:          return "frame shorter than header size";
        case ErrorCode::CrcMismatch:            return "CRC32C checksum mismatch";
        case ErrorCode::PayloadSizeMismatch:    return "payload size mismatch";
        case ErrorCode::BufferTooSmall:         return "destination buffer too small";
        case ErrorCode::SequenceDuplicate:      return "duplicate source sequence number";
        case ErrorCode::SequenceGap:            return "gap detected in contiguous source sequence";
        case ErrorCode::SourceTableFull:        return "sparse source sequence table full";
        case ErrorCode::TimerTableFull:         return "deterministic timer table full";
        case ErrorCode::TimerNotFound:          return "deterministic timer not found";
        case ErrorCode::LeaderLockBusy:         return "leader lock held by active process";
        case ErrorCode::LiveLeaderDetected:     return "previous leader process is still alive in /proc";
        case ErrorCode::EngineNeedsRebuild:     return "engine in-memory state dirty; rebuild required";
        case ErrorCode::CommandLogTruncated:    return "command queue archived ahead of processed state";
        case ErrorCode::EmptyBatchForbidden:    return "empty event batch commit forbidden";
        case ErrorCode::SnapshotNotFound:       return "snapshot file not found";
        case ErrorCode::SnapshotCorrupt:        return "snapshot file corrupt";
        case ErrorCode::SnapshotDigestMismatch: return "snapshot state digest mismatch";
        case ErrorCode::CheckpointCorrupt:      return "output checkpoint file corrupt";
        case ErrorCode::MissedLiveOutputGap:    return "output node missed live batches due to archiving";
        case ErrorCode::ArchiverBusy:           return "snapshotter/archiver lock held by another process";
        case ErrorCode::VerificationFailed:     return "offline workspace verification failed";
        case ErrorCode::CausalTargetNotFound:   return "causal command index not found in event log";
        case ErrorCode::Unknown:                return "unknown error";
    }
    return "unknown error";
}

[[nodiscard]] constexpr ErrorCode map_mmapq_error_code(mmapq::ErrorCode mc) noexcept {
    switch (mc) {
        case mmapq::ErrorCode::TimedOut:        return ErrorCode::TimedOut;
        case mmapq::ErrorCode::InvalidArgument: return ErrorCode::InvalidArgument;
        case mmapq::ErrorCode::Closed:          return ErrorCode::Closed;
        case mmapq::ErrorCode::Corrupt:         return ErrorCode::Corrupt;
        case mmapq::ErrorCode::SchemaMismatch:  return ErrorCode::SchemaMismatch;
        case mmapq::ErrorCode::Exists:          return ErrorCode::Exists;
        case mmapq::ErrorCode::FileNotFound:    return ErrorCode::FileNotFound;
        case mmapq::ErrorCode::IdConflict:      return ErrorCode::IdConflict;
        case mmapq::ErrorCode::OutOfMemory:     return ErrorCode::OutOfMemory;
        case mmapq::ErrorCode::IoError:         return ErrorCode::IoError;
        case mmapq::ErrorCode::NotReady:        return ErrorCode::NotReady;
        case mmapq::ErrorCode::CallbackAborted: return ErrorCode::CallbackAborted;
        case mmapq::ErrorCode::Unknown:         return ErrorCode::Unknown;
    }
    return ErrorCode::Unknown;
}

[[nodiscard]] constexpr ErrorCode map_errno_code(int err_no) noexcept {
    switch (err_no) {
        case 0:           return ErrorCode::Ok;
        case EINVAL:      return ErrorCode::InvalidArgument;
        case ENOENT:      return ErrorCode::FileNotFound;
        case EEXIST:      return ErrorCode::Exists;
        case ENOMEM:      return ErrorCode::OutOfMemory;
        case ETIMEDOUT:   return ErrorCode::TimedOut;
        case EAGAIN:
#if EWOULDBLOCK != EAGAIN
        case EWOULDBLOCK:
#endif
                          return ErrorCode::LeaderLockBusy;
        default:          return ErrorCode::IoError;
    }
}

namespace detail {

class NesErrorCategory final : public std::error_category {
public:
    [[nodiscard]] const char* name() const noexcept override { return "nes"; }

    [[nodiscard]] std::string message(int ev) const override {
        return std::string{error_code_message(static_cast<ErrorCode>(ev))};
    }
};

} // namespace detail

[[nodiscard]] inline const std::error_category& error_category() noexcept {
    static const detail::NesErrorCategory instance{};
    return instance;
}

[[nodiscard]] inline std::error_code make_error_code(ErrorCode e) noexcept {
    return std::error_code{static_cast<int>(e), error_category()};
}

class Error {
public:
    constexpr Error() noexcept = default;

    constexpr explicit Error(
        ErrorCode code,
        ErrorDomain domain = ErrorDomain::Framework,
        int raw_code = 0) noexcept
        : code_(code),
          domain_(domain),
          raw_code_(raw_code != 0 ? raw_code : static_cast<int>(code)) {}

    [[nodiscard]] static constexpr Error from_mmapq(const mmapq::Error& err) noexcept {
        return Error{map_mmapq_error_code(err.code()), ErrorDomain::Mmapq, err.raw_code()};
    }

    [[nodiscard]] static constexpr Error from_errno(int err_no) noexcept {
        return Error{map_errno_code(err_no), ErrorDomain::SystemErrno, err_no};
    }

    [[nodiscard]] static constexpr Error from_errno(int err_no, ErrorCode override_code) noexcept {
        return Error{override_code, ErrorDomain::SystemErrno, err_no};
    }

    [[nodiscard]] static constexpr Error from_admin(const mmapq::admin::AdminError& err) noexcept {
        return Error{map_errno_code(err.err_no()), ErrorDomain::Admin, err.err_no()};
    }

    [[nodiscard]] constexpr ErrorCode code() const noexcept { return code_; }
    [[nodiscard]] constexpr ErrorDomain domain() const noexcept { return domain_; }
    [[nodiscard]] constexpr int raw_code() const noexcept { return raw_code_; }

    [[nodiscard]] constexpr bool is_retryable() const noexcept {
        return code_ == ErrorCode::TimedOut || code_ == ErrorCode::NotReady;
    }

    [[nodiscard]] std::string_view message() const noexcept {
        if (domain_ == ErrorDomain::Mmapq) {
            return mmapq::Error::from_code(raw_code_).message();
        }
        return error_code_message(code_);
    }

    [[nodiscard]] std::error_code to_error_code() const noexcept {
        if (domain_ == ErrorDomain::SystemErrno || domain_ == ErrorDomain::Admin) {
            return std::error_code{raw_code_, std::generic_category()};
        }
        if (domain_ == ErrorDomain::Mmapq) {
            return mmapq::Error::from_code(raw_code_).to_error_code();
        }
        return make_error_code(code_);
    }

    friend constexpr bool operator==(const Error& lhs, const Error& rhs) noexcept = default;

    friend constexpr bool operator==(const Error& lhs, ErrorCode rhs) noexcept {
        return lhs.code_ == rhs;
    }

private:
    ErrorCode code_{ErrorCode::Unknown};
    ErrorDomain domain_{ErrorDomain::Framework};
    int raw_code_{static_cast<int>(ErrorCode::Unknown)};
};

template <typename T = void>
using Result = std::expected<T, Error>;

} // namespace nes

template <>
struct std::is_error_code_enum<nes::ErrorCode> : std::true_type {};

template <>
struct std::formatter<nes::Error> : std::formatter<std::string_view> {
    auto format(const nes::Error& err, std::format_context& ctx) const {
        std::string_view dom = "nes";
        switch (err.domain()) {
            case nes::ErrorDomain::Framework:   dom = "nes"; break;
            case nes::ErrorDomain::Mmapq:       dom = "mmapq"; break;
            case nes::ErrorDomain::SystemErrno: dom = "errno"; break;
            case nes::ErrorDomain::Admin:       dom = "admin"; break;
        }
        if (err.domain() == nes::ErrorDomain::SystemErrno ||
            err.domain() == nes::ErrorDomain::Admin) {
            auto formatted = std::format(
                "[{}] {}: {} (raw={})",
                dom,
                nes::error_code_message(err.code()),
                std::strerror(err.raw_code()),
                err.raw_code());
            return std::formatter<std::string_view>::format(formatted, ctx);
        }
        auto formatted = std::format("[{}] {} (raw={})", dom, err.message(), err.raw_code());
        return std::formatter<std::string_view>::format(formatted, ctx);
    }
};
