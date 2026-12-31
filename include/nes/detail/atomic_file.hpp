#pragma once

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <format>
#include <span>
#include <string>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "nes/detail/crc32c.hpp"
#include "nes/error.hpp"

namespace nes::detail {

[[nodiscard]] inline Result<void> write_all_fd(int fd, const void* data, std::size_t len) noexcept {
    const auto* ptr = static_cast<const uint8_t*>(data);
    std::size_t remaining = len;
    while (remaining > 0) {
        const ssize_t written = ::write(fd, ptr, remaining);
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            return std::unexpected(Error::from_errno(errno));
        }
        if (written == 0) {
            return std::unexpected(Error{ErrorCode::IoError});
        }
        ptr += static_cast<std::size_t>(written);
        remaining -= static_cast<std::size_t>(written);
    }
    return {};
}

[[nodiscard]] inline Result<void> fsync_directory(const std::filesystem::path& dir_path) noexcept {
    const std::string dir_str = dir_path.empty() ? std::string{"."} : dir_path.string();
    const int dir_fd = ::open(dir_str.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir_fd < 0) {
        return std::unexpected(Error::from_errno(errno));
    }
    int rc = 0;
    do {
        rc = ::fsync(dir_fd);
    } while (rc < 0 && errno == EINTR);
    const int saved_err = errno;
    ::close(dir_fd);
    if (rc < 0 && saved_err != EINVAL && saved_err != EROFS) {
        return std::unexpected(Error::from_errno(saved_err));
    }
    return {};
}

/**
 * Crash-safe atomic file writer: writes to `<target>.tmp.<pid>.<seq>`,
 * `fsync`s file contents, `rename`s over `<target>`, and `fsync`s parent directory.
 *
 * Any un-committed writer automatically unlinks its temporary file on destruction.
 */
class AtomicFileWriter {
public:
    AtomicFileWriter() noexcept = default;

    AtomicFileWriter(const AtomicFileWriter&) = delete;
    AtomicFileWriter& operator=(const AtomicFileWriter&) = delete;

    AtomicFileWriter(AtomicFileWriter&& other) noexcept
        : fd_(std::exchange(other.fd_, -1)),
          target_path_(std::move(other.target_path_)),
          temp_path_(std::move(other.temp_path_)),
          bytes_written_(std::exchange(other.bytes_written_, 0)),
          running_crc32c_(std::exchange(other.running_crc32c_, 0)) {}

    AtomicFileWriter& operator=(AtomicFileWriter&& other) noexcept {
        if (this != &other) {
            abort();
            fd_ = std::exchange(other.fd_, -1);
            target_path_ = std::move(other.target_path_);
            temp_path_ = std::move(other.temp_path_);
            bytes_written_ = std::exchange(other.bytes_written_, 0);
            running_crc32c_ = std::exchange(other.running_crc32c_, 0);
        }
        return *this;
    }

    ~AtomicFileWriter() { abort(); }

    [[nodiscard]] static Result<AtomicFileWriter> open(const std::filesystem::path& target_path) {
        std::error_code ec;
        if (target_path.has_parent_path()) {
            std::filesystem::create_directories(target_path.parent_path(), ec);
            if (ec) {
                return std::unexpected(Error::from_errno(ec.value()));
            }
        }

        static std::atomic<uint64_t> seq{0};
        const uint64_t s = seq.fetch_add(1, std::memory_order_relaxed);
        std::filesystem::path tmp_path = target_path;
        tmp_path += std::format(".tmp.{}.{}", static_cast<long>(::getpid()), s);

        const std::string tmp_str = tmp_path.string();
        int fd = -1;
        do {
            fd = ::open(tmp_str.c_str(), O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0640);
        } while (fd < 0 && errno == EINTR);

        if (fd < 0) {
            return std::unexpected(Error::from_errno(errno));
        }

        return AtomicFileWriter{fd, target_path, std::move(tmp_path)};
    }

    [[nodiscard]] Result<void> write(const void* data, std::size_t len, bool update_crc = true) noexcept {
        if (fd_ < 0) {
            return std::unexpected(Error{ErrorCode::Closed});
        }
        if (len == 0) {
            return {};
        }
        if (auto res = write_all_fd(fd_, data, len); !res) {
            return res;
        }
        if (update_crc) {
            running_crc32c_ = crc32c_append(running_crc32c_, data, len);
        }
        bytes_written_ += len;
        return {};
    }

    [[nodiscard]] Result<void> write(std::span<const std::byte> bytes, bool update_crc = true) noexcept {
        return write(bytes.data(), bytes.size(), update_crc);
    }

    [[nodiscard]] Result<void> commit() noexcept {
        if (fd_ < 0) {
            return std::unexpected(Error{ErrorCode::Closed});
        }
        int fsync_rc = 0;
        do {
            fsync_rc = ::fsync(fd_);
        } while (fsync_rc < 0 && errno == EINTR);

        if (fsync_rc < 0) {
            const int err = errno;
            abort();
            return std::unexpected(Error::from_errno(err));
        }

        const int target_fd = std::exchange(fd_, -1);
        if (::close(target_fd) < 0) {
            const int err = errno;
            (void)::unlink(temp_path_.c_str());
            return std::unexpected(Error::from_errno(err));
        }

        if (::rename(temp_path_.c_str(), target_path_.c_str()) < 0) {
            const int err = errno;
            (void)::unlink(temp_path_.c_str());
            return std::unexpected(Error::from_errno(err));
        }

        temp_path_.clear();
        return fsync_directory(target_path_.parent_path());
    }

    void abort() noexcept {
        if (fd_ >= 0) {
            ::close(std::exchange(fd_, -1));
        }
        if (!temp_path_.empty()) {
            (void)::unlink(temp_path_.c_str());
            temp_path_.clear();
        }
    }

    [[nodiscard]] uint64_t bytes_written() const noexcept { return bytes_written_; }
    [[nodiscard]] uint32_t running_crc32c() const noexcept { return running_crc32c_; }
    void reset_crc32c() noexcept { running_crc32c_ = 0U; }

private:
    AtomicFileWriter(
        int fd,
        std::filesystem::path target_path,
        std::filesystem::path temp_path) noexcept
        : fd_(fd),
          target_path_(std::move(target_path)),
          temp_path_(std::move(temp_path)) {}

    int fd_{-1};
    std::filesystem::path target_path_{};
    std::filesystem::path temp_path_{};
    uint64_t bytes_written_{0};
    uint32_t running_crc32c_{0};
};

[[nodiscard]] inline Result<void> write_file_atomic(
    const std::filesystem::path& target_path,
    const void* data,
    std::size_t len) {
    auto writer = AtomicFileWriter::open(target_path);
    if (!writer) {
        return std::unexpected(writer.error());
    }
    if (auto w = writer->write(data, len, false); !w) {
        return w;
    }
    return writer->commit();
}

[[nodiscard]] inline Result<std::vector<std::byte>> read_entire_file(
    const std::filesystem::path& path) {
    const std::string p = path.string();
    int fd = -1;
    do {
        fd = ::open(p.c_str(), O_RDONLY | O_CLOEXEC);
    } while (fd < 0 && errno == EINTR);

    if (fd < 0) {
        if (errno == ENOENT) {
            return std::unexpected(Error{ErrorCode::FileNotFound, ErrorDomain::SystemErrno, ENOENT});
        }
        return std::unexpected(Error::from_errno(errno));
    }

    struct stat st{};
    if (::fstat(fd, &st) < 0 || st.st_size < 0) {
        const int err = errno;
        ::close(fd);
        return std::unexpected(Error::from_errno(err));
    }

    std::vector<std::byte> out(static_cast<std::size_t>(st.st_size));
    std::size_t offset = 0;
    while (offset < out.size()) {
        const ssize_t n = ::read(fd, out.data() + offset, out.size() - offset);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            const int err = errno;
            ::close(fd);
            return std::unexpected(Error::from_errno(err));
        }
        if (n == 0) {
            break;
        }
        offset += static_cast<std::size_t>(n);
    }
    ::close(fd);
    out.resize(offset);
    return out;
}

/**
 * Safely archives a file into `dst` without EVER silently overwriting an existing copy
 * (enforcing mmapq Archiving Guide §6 "Never replace an existing archived copy").
 *
 * Returns `true` if newly archived, `false` if `dst` already existed (`EEXIST`).
 */
[[nodiscard]] inline Result<bool> hardlink_or_copy_noreplace(
    const std::filesystem::path& src,
    const std::filesystem::path& dst) {
    std::error_code ec;
    if (dst.has_parent_path()) {
        std::filesystem::create_directories(dst.parent_path(), ec);
        if (ec) {
            return std::unexpected(Error::from_errno(ec.value()));
        }
    }

    const std::string src_str = src.string();
    const std::string dst_str = dst.string();

    if (::link(src_str.c_str(), dst_str.c_str()) == 0) {
        return true;
    }
    if (errno == EEXIST) {
        return false;
    }
    if (errno != EXDEV && errno != EPERM) {
        return std::unexpected(Error::from_errno(errno));
    }

    // Cross-filesystem or hardlink-restricted filesystem (e.g. DrvFS):
    // Copy to temporary file in destination directory, fsync, then link/renameat2(RENAME_NOREPLACE).
    int src_fd = -1;
    do {
        src_fd = ::open(src_str.c_str(), O_RDONLY | O_CLOEXEC);
    } while (src_fd < 0 && errno == EINTR);
    if (src_fd < 0) {
        return std::unexpected(Error::from_errno(errno));
    }

    static std::atomic<uint64_t> copy_seq{0};
    std::filesystem::path tmp_dst = dst;
    tmp_dst += std::format(
        ".arch_tmp.{}.{}",
        static_cast<long>(::getpid()),
        copy_seq.fetch_add(1, std::memory_order_relaxed));
    const std::string tmp_str = tmp_dst.string();

    int dst_fd = -1;
    do {
        dst_fd = ::open(tmp_str.c_str(), O_CREAT | O_WRONLY | O_TRUNC | O_CLOEXEC, 0640);
    } while (dst_fd < 0 && errno == EINTR);

    if (dst_fd < 0) {
        const int err = errno;
        ::close(src_fd);
        return std::unexpected(Error::from_errno(err));
    }

    uint8_t buf[65536];
    for (;;) {
        const ssize_t n = ::read(src_fd, buf, sizeof(buf));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            const int err = errno;
            ::close(src_fd);
            ::close(dst_fd);
            (void)::unlink(tmp_str.c_str());
            return std::unexpected(Error::from_errno(err));
        }
        if (n == 0) {
            break;
        }
        if (auto w = write_all_fd(dst_fd, buf, static_cast<std::size_t>(n)); !w) {
            ::close(src_fd);
            ::close(dst_fd);
            (void)::unlink(tmp_str.c_str());
            return std::unexpected(w.error());
        }
    }
    ::close(src_fd);

    int fsync_rc = 0;
    do {
        fsync_rc = ::fsync(dst_fd);
    } while (fsync_rc < 0 && errno == EINTR);
    const int fsync_err = errno;
    ::close(dst_fd);
    if (fsync_rc < 0) {
        (void)::unlink(tmp_str.c_str());
        return std::unexpected(Error::from_errno(fsync_err));
    }

    // Use renameat2(RENAME_NOREPLACE) on Linux so we never overwrite an existing destination,
    // even on filesystems that forbid link(2).
    if (::renameat2(AT_FDCWD, tmp_str.c_str(), AT_FDCWD, dst_str.c_str(), RENAME_NOREPLACE) == 0) {
        (void)fsync_directory(dst.parent_path());
        return true;
    }
    const int ren_err = errno;
    (void)::unlink(tmp_str.c_str());
    if (ren_err == EEXIST) {
        return false;
    }
    return std::unexpected(Error::from_errno(ren_err));
}

} // namespace nes::detail
