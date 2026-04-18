//
// GradusHelper is initially ported from SundialPashaHelper.
// No other files are modified per request.
//

#pragma once

#include "core/Table.h"
#include "protocol/Gradus/GradusMetadata.h"

#include <cstddef>
#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <list>
#include <memory>
#include <mutex>
#include <tuple>
#include <utility>

namespace star {

class GradusHelper {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    GradusHelper(std::size_t coordinator_id) : coordinator_id(coordinator_id) {}

    // Returns <rts, wts> of the tuple.
    [[nodiscard]]
    static std::pair<uint64_t, uint64_t> read(const std::tuple<void*, void*>& row, void* dest, std::size_t size) {
        // TODO: read_local, read_remote
        auto [meta_ptr, data_ptr] = row;
        CCMetadata* ccmeta = static_cast<CCMetadata*>(meta_ptr);
        void* data = static_cast<void*>(data_ptr);

        auto rts = ccmeta->rts;
        auto wts = ccmeta->wts;

        std::memcpy(dest, data, size);

        return {rts, wts};
    }

    [[nodiscard]] static bool write_lock_latched(GradusMetadataLocal* lmeta) {
        CHECK(lmeta != nullptr);
        bool success = lmeta->lock.try_lock();
        if (success) {
            lmeta->ref_cnt += 1;
            CHECK(lmeta->ref_cnt == 1);
        }
        return success;
    }

    [[nodiscard]] static bool remote_write_lock_latched(GradusMetadataRemote* rmeta) {
        CHECK(rmeta != nullptr);
        if (rmeta->state == GradusMetadataRemote::State::SHRINK_FOR_SHARED
            || rmeta->state == GradusMetadataRemote::State::SHRINK_FOR_EXCLUSIVE) {
            // if the state is already shrinking, we can't acquire the lock
            return false;
        }
        bool success = rmeta->lock.try_lock();
        if (success) {
            rmeta->ref_cnt += 1;
            CHECK(rmeta->ref_cnt == 1);
        }
        return success;
    }

    [[nodiscard]] static bool write_lock(GradusMetadataLocal* lmeta) {
        std::lock_guard lg(lmeta->latch);
        return write_lock_latched(lmeta);
    }

    [[nodiscard]] static bool remote_write_lock(GradusMetadataRemote* rmeta) {
        std::lock_guard lg(rmeta->latch);
        return remote_write_lock_latched(rmeta);
    }

    static void write_unlock_latched(GradusMetadataLocal* lmeta) {
        CHECK(lmeta != nullptr);
        CHECK(lmeta->ref_cnt == 1) << "ref_cnt: " << (int)lmeta->ref_cnt;
        lmeta->ref_cnt -= 1;
        lmeta->lock.unlock();
    }

    static void remote_write_unlock_latched(GradusMetadataRemote* rmeta) {
        CHECK(rmeta != nullptr);
        CHECK(rmeta->ref_cnt == 1) << "ref_cnt: " << (int)rmeta->ref_cnt;
        rmeta->ref_cnt -= 1;
        rmeta->lock.unlock();
    }

    static void write_unlock(GradusMetadataLocal* lmeta) {
        CHECK(lmeta != nullptr);
        std::lock_guard lg(lmeta->latch);
        write_unlock_latched(lmeta);
    }

    static void remote_write_unlock(GradusMetadataRemote* rmeta) {
        CHECK(rmeta != nullptr);
        std::lock_guard lg(rmeta->latch);
        remote_write_unlock_latched(rmeta);
    }

    void update(const std::tuple<void*, void*>& row, const void* value, std::size_t value_size, uint64_t commit_ts,
                uint64_t transaction_id) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        GradusMetadataLocal* lmeta = reinterpret_cast<GradusMetadataLocal*>(meta.load());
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

    static void clflush(const void* addr, uint64_t len) {
        /*
         * Loop through cache-line-size (typically 64B) aligned chunks
         * covering the given range.
         */
        constexpr uint64_t cacheline_size = 64;
        for (uint64_t ptr = (uint64_t)addr & ~(cacheline_size - 1); ptr < (uint64_t)addr + len; ptr += cacheline_size) {
            _mm_clflushopt((void*)ptr);
        }

        // make sure clflush completes before memcpy
        _mm_sfence();
    }

  public:
    static constexpr int LOCK_BIT_OFFSET = 63;
    static constexpr uint64_t LOCK_BIT_MASK = 0x1ull;

  private:
    std::size_t coordinator_id;

    std::atomic<uint64_t> init_finished;
};

inline GradusHelper* gradus_global_helper;
} // namespace star
