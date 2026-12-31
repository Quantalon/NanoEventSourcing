#pragma once

#include <cerrno>
#include <charconv>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <fcntl.h>
#include <sys/file.h>
#include <unistd.h>

#include "nes/error.hpp"

namespace nes::detail {

struct ProcIdentity {
    pid_t pid{0};
    uint64_t starttime_ticks{0};

    friend constexpr bool operator==(const ProcIdentity&, const ProcIdentity&) noexcept = default;
};

/**
 * Reads field 22 (`starttime` in clock ticks since system boot) from `/proc/<pid>/stat`.
 *
 * Safely locates the final `')'` delimiter of the `(comm)` field first so process
 * names containing spaces or nested parentheses never corrupt token indexing.
 */
[[nodiscard]] inline std::optional<uint64_t> read_proc_starttime(pid_t pid) noexcept {
    if (pid <= 0) {
        return std::nullopt;
    }
    char path[64]{};
    const int plen = std::snprintf(path, sizeof(path), "/proc/%ld/stat", static_cast<long>(pid));
    if (plen <= 0 || static_cast<std::size_t>(plen) >= sizeof(path)) {
        return std::nullopt;
    }

    const int fd = ::open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        return std::nullopt;
    }

    char buf[1024]{};
    const ssize_t n = ::read(fd, buf, sizeof(buf) - 1U);
    ::close(fd);
    if (n <= 0) {
        return std::nullopt;
    }

    const std::string_view sv{buf, static_cast<std::size_t>(n)};
    const std::size_t rparen = sv.rfind(')');
    if (rparen == std::string_view::npos || rparen + 2U >= sv.size()) {
        return std::nullopt;
    }

    // Token after ") " starts at field 3 (state). Field 22 is starttime.
    std::size_t pos = rparen + 1U;
    int field = 3;
    while (pos < sv.size() && field <= 22) {
        while (pos < sv.size() && sv[pos] == ' ') {
            ++pos;
        }
        if (pos >= sv.size()) {
            return std::nullopt;
        }
        std::size_t end = pos;
        while (end < sv.size() && sv[end] != ' ' && sv[end] != '\n') {
            ++end;
        }
        if (field == 22) {
            uint64_t ticks = 0;
            const auto [ptr, ec] = std::from_chars(sv.data() + pos, sv.data() + end, ticks);
            if (ec == std::errc{} && ptr == sv.data() + end) {
                return ticks;
            }
            return std::nullopt;
        }
        pos = end;
        ++field;
    }
    return std::nullopt;
}

[[nodiscard]] inline Result<ProcIdentity> current_proc_identity() noexcept {
    const pid_t self_pid = ::getpid();
    const auto ticks = read_proc_starttime(self_pid);
    if (!ticks.has_value()) {
        return std::unexpected(Error{ErrorCode::IoError});
    }
    return ProcIdentity{self_pid, *ticks};
}

[[nodiscard]] inline bool is_proc_alive_with_starttime(
    pid_t pid,
    uint64_t expected_starttime_ticks) noexcept {
    if (pid <= 0) {
        return false;
    }
    const auto actual = read_proc_starttime(pid);
    return actual.has_value() && *actual == expected_starttime_ticks;
}

/**
 * Kernel-backed non-blocking exclusive file lock (`O_CLOEXEC` + `flock`).
 *
 * Guarantees two critical safety properties:
 * 1. `O_CLOEXEC` ensures forked child processes never inherit the lock descriptor
 *    across `execve` boundaries (for raw `fork()` children, check `owner_pid_` or close).
 * 2. When a process dies (even via `SIGKILL`), the Linux kernel immediately releases
 *    all open file descriptors and unlocks `flock`; while the process remains alive
 *    (even under `SIGSTOP` or GC/page-fault pause), `flock` continues to return `EWOULDBLOCK`.
 * 3. Never unlinks the lock file on release, avoiding inode replacement races.
 */
class ExclusiveFileLock {
public:
    ExclusiveFileLock() noexcept = default;

    ExclusiveFileLock(const ExclusiveFileLock&) = delete;
    ExclusiveFileLock& operator=(const ExclusiveFileLock&) = delete;

    ExclusiveFileLock(ExclusiveFileLock&& other) noexcept
        : fd_(std::exchange(other.fd_, -1)),
          owner_pid_(std::exchange(other.owner_pid_, 0)) {}

    ExclusiveFileLock& operator=(ExclusiveFileLock&& other) noexcept {
        if (this != &other) {
            release();
            fd_ = std::exchange(other.fd_, -1);
            owner_pid_ = std::exchange(other.owner_pid_, 0);
        }
        return *this;
    }

    ~ExclusiveFileLock() { release(); }

    [[nodiscard]] static Result<ExclusiveFileLock> try_acquire(
        const std::filesystem::path& lock_path,
        ErrorCode busy_error = ErrorCode::LeaderLockBusy) noexcept {
        std::error_code ec;
        if (lock_path.has_parent_path()) {
            std::filesystem::create_directories(lock_path.parent_path(), ec);
            if (ec) {
                return std::unexpected(Error::from_errno(ec.value()));
            }
        }

        const std::string path_str = lock_path.string();
        int fd = -1;
        do {
            fd = ::open(path_str.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0640);
        } while (fd < 0 && errno == EINTR);

        if (fd < 0) {
            return std::unexpected(Error::from_errno(errno));
        }

        int rc = 0;
        do {
            rc = ::flock(fd, LOCK_EX | LOCK_NB);
        } while (rc < 0 && errno == EINTR);

        if (rc < 0) {
            const int err = errno;
            ::close(fd);
            if (err == EWOULDBLOCK || err == EAGAIN) {
                return std::unexpected(Error::from_errno(err, busy_error));
            }
            return std::unexpected(Error::from_errno(err));
        }

        return ExclusiveFileLock{fd, ::getpid()};
    }

    [[nodiscard]] static Result<bool> is_held_by_another(
        const std::filesystem::path& lock_path) noexcept {
        std::error_code ec;
        if (!std::filesystem::exists(lock_path, ec)) {
            return false;
        }
        const std::string path_str = lock_path.string();
        const int fd = ::open(path_str.c_str(), O_RDWR | O_CLOEXEC);
        if (fd < 0) {
            if (errno == ENOENT) {
                return false;
            }
            return std::unexpected(Error::from_errno(errno));
        }
        int rc = 0;
        do {
            rc = ::flock(fd, LOCK_EX | LOCK_NB);
        } while (rc < 0 && errno == EINTR);

        if (rc == 0) {
            (void)::flock(fd, LOCK_UN);
            ::close(fd);
            return false;
        }
        const int err = errno;
        ::close(fd);
        if (err == EWOULDBLOCK || err == EAGAIN) {
            return true;
        }
        return std::unexpected(Error::from_errno(err));
    }

    [[nodiscard]] bool is_locked() const noexcept { return fd_ >= 0; }
    [[nodiscard]] int fd() const noexcept { return fd_; }
    [[nodiscard]] pid_t owner_pid() const noexcept { return owner_pid_; }

    void release() noexcept {
        if (fd_ >= 0) {
            const int target = std::exchange(fd_, -1);
            // Only explicitly unlock if still in the original process that acquired it;
            // if a forked child destroys an inherited handle, closing its fd copy alone
            // leaves the parent's open file description locked until the parent exits.
            if (owner_pid_ == ::getpid()) {
                (void)::flock(target, LOCK_UN);
            }
            ::close(target);
            owner_pid_ = 0;
        }
    }

private:
    ExclusiveFileLock(int fd, pid_t owner_pid) noexcept
        : fd_(fd), owner_pid_(owner_pid) {}

    int fd_{-1};
    pid_t owner_pid_{0};
};

} // namespace nes::detail
