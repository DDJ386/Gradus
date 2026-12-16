#pragma once

#include <cstddef>
#include <cstdint>
#include <fcntl.h>
#include <glog/logging.h>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace star {

// The device must provide a dedicated shared UC or WC mapping on every host. mmap
// cannot select PAT attributes for ordinary files. Never silently fall back.
struct SwccRegion {
    static constexpr uint64_t tag = uint64_t{1} << 63;
    static inline std::byte* base = nullptr;
    static inline size_t length = 0;
    static inline bool local_rebuild = false;
    static inline bool delayed_writeback = false;
    static inline bool wc = false;
    static inline bool replica_arena = false;
    static inline bool copies = false;
    static inline bool flush_proxy = false;

    static void map_device(const std::string& path, size_t bytes) {
        CHECK_GT(bytes, 0u);
        CHECK_LT(bytes, tag);
        int fd = open(path.c_str(), O_RDWR | O_CLOEXEC);
        PCHECK(fd >= 0) << path;
        struct stat info {};
        PCHECK(fstat(fd, &info) == 0);
        CHECK(S_ISCHR(info.st_mode)) << "Expected a shared UC or WC device";
        auto* mapping = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        PCHECK(mapping != MAP_FAILED) << path;
        close(fd);
        base = static_cast<std::byte*>(mapping);
        length = bytes;
    }

    static bool contains(const void* ptr) {
        return base && reinterpret_cast<uintptr_t>(ptr) - reinterpret_cast<uintptr_t>(base) < length;
    }
};

} // namespace star
