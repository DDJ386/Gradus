#pragma once

#include "common/SwccRegion.h"
#include <cstdint>
#include <immintrin.h>

namespace star {

class GradusHelper {
  public:
    static void clflush_no_fence(const void* addr, uint64_t len) {
        // UC/WC SWCC mappings have no WB cache lines to evict. A call to
        // clflush() still performs its fence after this no-op. WB HWCC
        // metadata lives outside SwccRegion and still receives CLFLUSHOPT.
        if (SwccRegion::contains(addr)) return;
        /*
         * Loop through cache-line-size (typically 64B) aligned chunks
         * covering the given range.
         */
        constexpr uint64_t cacheline_size = 64;
        for (uint64_t ptr = (uint64_t)addr & ~(cacheline_size - 1); ptr < (uint64_t)addr + len; ptr += cacheline_size) {
            _mm_clflushopt((void*)ptr);
        }
    }

    static void clflush(const void* addr, uint64_t len) {
        clflush_no_fence(addr, len);
        sfence();
    }

    static void clwb_no_fence(const void* addr, uint64_t len) {
        if (SwccRegion::contains(addr)) return;
        constexpr uint64_t cacheline_size = 64;
        for (uint64_t ptr = (uint64_t)addr & ~(cacheline_size - 1); ptr < (uint64_t)addr + len; ptr += cacheline_size) {
            _mm_clwb((void*)ptr);
        }
    }

    static void clwb(const void* addr, uint64_t len) {
        clwb_no_fence(addr, len);
        sfence();
    }

    static void sfence() { _mm_sfence(); }
};

} // namespace star
