//
// GradusHotWaitDie2PLCold2PLHelper is initially ported from SundialPashaHelper.
// No other files are modified per request.
//

#pragma once

#include "core/Table.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLMetadata.h"

#include <cstddef>
#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <immintrin.h>
#include <list>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <tuple>
#include <utility>

namespace star {

class GradusHotWaitDie2PLCold2PLHelper {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    GradusHotWaitDie2PLCold2PLHelper(std::size_t coordinator_id) : coordinator_id(coordinator_id) {}

    template <typename MetaDataType>
    static uint64_t read(MetaDataType& meta, void* dest, const void* src, std::size_t size) {
        uint64_t tid = meta.load_tid();
        std::memcpy(dest, src, size);
        return tid;
    }

    void update(const std::tuple<void*, void*>& row, const void* value, std::size_t value_size, uint64_t commit_ts,
                uint64_t transaction_id) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        GradusHotWaitDie2PLCold2PLMetadataLocal* lmeta = reinterpret_cast<GradusHotWaitDie2PLCold2PLMetadataLocal*>(meta.load());
        if (coordinator_id < 0) {
            LOG(ERROR) << "coordinator_id is invalid.";
        }
    }

    void remote_update(char* row, const void* value, std::size_t value_size, uint64_t commit_ts,
                       uint64_t transaction_id) {
        LOG(WARNING) << __func__ << " called but not implemented.";
    }

    static void unlock(const std::tuple<void*, void*>& row, uint64_t transaction_id) {
        LOG(WARNING) << __func__ << " called but not implemented.";
    }

    static void remote_unlock(const std::tuple<void*, void*>& row, uint64_t transaction_id) {
        LOG(WARNING) << __func__ << " called but not implemented.";
    }

    static void mark_tuple_as_valid(const std::tuple<void*, void*>& row) {
        LOG(WARNING) << __func__ << " called but not implemented.";
    }

    static void clflush_no_fence(const void* addr, uint64_t len) {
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

  public:
    static constexpr int LOCK_BIT_OFFSET = 63;
    static constexpr uint64_t LOCK_BIT_MASK = 0x1ull;

  private:
    std::size_t coordinator_id;

    std::atomic<uint64_t> init_finished;
};

inline GradusHotWaitDie2PLCold2PLHelper* GradusHotWaitDie2PLCold2PLGlobalHelper;
} // namespace star
