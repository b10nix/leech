// High-throughput POSIX file I/O engine for Python (called via ctypes with GIL released).
// Compile: g++ -O3 -march=native -shared -fPIC -Wall -o native/libfastio.so native/fast_io.cpp

#define _POSIX_C_SOURCE 200809L

#include <cerrno>
#include <cstdint>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

extern "C" {

// Open/create file and preallocate exact disk space to avoid filesystem fragmentation.
int fast_open_write(const char* path, int64_t size) {
    int fd = ::open(path, O_CREAT | O_RDWR | O_TRUNC, 0644);
    if (fd < 0) {
        return -1;
    }
    if (size > 0) {
#if defined(__linux__)
        if (::posix_fallocate(fd, 0, static_cast<off_t>(size)) != 0) {
            if (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
                ::close(fd);
                return -1;
            }
        }
#else
        if (::ftruncate(fd, static_cast<off_t>(size)) != 0) {
            ::close(fd);
            return -1;
        }
#endif
    }
    return fd;
}

// Open existing file for high-speed parallel reads.
int fast_open_read(const char* path) {
    int fd = ::open(path, O_RDONLY);
    if (fd < 0) {
        return -1;
    }
#if defined(__linux__)
    ::posix_fadvise(fd, 0, 0, POSIX_FADV_SEQUENTIAL);
#endif
    return fd;
}

// Thread-safe random-access write at exact offset (no seek race conditions).
int64_t fast_pwrite_all(int fd, const uint8_t* buf, size_t len, int64_t offset) {
    size_t total = 0;
    while (total < len) {
        ssize_t written = ::pwrite(
            fd,
            buf + total,
            len - total,
            static_cast<off_t>(offset + static_cast<int64_t>(total))
        );
        if (written < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (written == 0) {
            return -1;
        }
        total += static_cast<size_t>(written);
    }
    return static_cast<int64_t>(total);
}

// Thread-safe random-access read at exact offset.
int64_t fast_pread_all(int fd, uint8_t* buf, size_t len, int64_t offset) {
    size_t total = 0;
    while (total < len) {
        ssize_t n = ::pread(
            fd,
            buf + total,
            len - total,
            static_cast<off_t>(offset + static_cast<int64_t>(total))
        );
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            break;  // EOF
        }
        total += static_cast<size_t>(n);
    }
    return static_cast<int64_t>(total);
}

// Close file descriptor and optionally advise Linux kernel to drop temporary page cache.
int fast_close(int fd, int drop_cache) {
    if (fd < 0) {
        return 0;
    }
#if defined(__linux__)
    if (drop_cache) {
        ::posix_fadvise(fd, 0, 0, POSIX_FADV_DONTNEED);
    }
#endif
    return ::close(fd);
}

}  // extern "C"