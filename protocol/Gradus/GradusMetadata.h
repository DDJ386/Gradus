#pragma once

#include "common/CXLMemory.h"
#include "common/RWLock.h"
#include "common/SpinLock.h"

#include <glog/logging.h>

#include <bit>
#include <bitset>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>

namespace star {

struct alignas(64) CCMetadata {
    std::atomic_uint64_t wts{0};
    std::atomic_uint64_t rts{0};
};

struct GradusMetadataLocal {
    RWLock latch;

    SpinLock lock;

    // ownership
    std::bitset<16> ownership{0};
    bool is_shared{true};
    uint8_t pending{0};

    // concurrency control
    CCMetadata* cc_meta{nullptr};

    // used for insert and delete
    bool is_valid{false};

    bool is_ownership_valid() const {
        if (!is_shared) {
            return ownership.count() <= 1;
        }
        return true;
    }

    bool has_ownership(std::size_t node_id) const { return ownership[node_id]; }
    std::size_t ownership_count() const { return ownership.count(); }
    std::size_t ownership_size() const { return ownership.size(); }
    void set_ownership(std::size_t node_id) { ownership.set(node_id); }
    void reset_ownership(std::size_t node_id) { ownership.reset(node_id); }

    std::size_t get_owner() {
        CHECK(ownership.count() == 1) << "There should be exactly one owner when we call get_owner. Current ownership: "
                                      << ownership;
        for (int i = 0; i < ownership.size(); ++i) {
            if (has_ownership(i)) {
                return i;
            }
        }
        return ownership.size();
    }

    GradusMetadataLocal(bool is_valid = false) : is_valid(is_valid) {
        cc_meta = std::to_address(CXLSWccAllocator<CCMetadata>().allocate(1));
    }

  private:
    // uint16_t get_ownership() const {
    //     return (atomic_word.load(std::memory_order_acquire) >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK;
    // }

    // // bit 30 - 30: lock
    // // bit 29 - 22: a RWLock-like latch
    // // bit 21 - 21: is_valid
    // // bit 20 - 17: pending response
    // // bit 16 - 16: ownership type (shared or exclusive)
    // // bit 15 - 0: ownership of up to 16 nodes
    // std::atomic_uint32_t atomic_word;
    // // bit 63 - 16: wts
    // // bit 15 - 0: rts delta
    // std::atomic_uint64_t rwts;

    // static constexpr uint64_t LOCK_OFFSET = 30;
    // static constexpr uint64_t LOCK_MASK = 0x01;
    // static constexpr uint64_t LATCH_OFFSET = 22;
    // static constexpr uint64_t LATCH_MASK = 0xff;
    // static constexpr uint64_t IS_VALID_OFFSET = 21;
    // static constexpr uint64_t IS_VALID_MASK = 0x01;
    // static constexpr uint64_t PENDING_OFFSET = 17;
    // static constexpr uint64_t PENDING_MASK = 0x0f;
    // static constexpr uint64_t OWNERSHIP_TYPE_OFFSET = 16;
    // static constexpr uint64_t OWNERSHIP_TYPE_MASK = 0x01;
    // static constexpr uint64_t OWNERSHIP_BITS_OFFSET = 0;
    // static constexpr uint64_t OWNERSHIP_BITS_MASK = 0xffff;

    // static constexpr uint64_t WTS_OFFSET = 16;
    // static constexpr uint64_t WTS_MASK = 0xffffffffffff;
    // static constexpr uint64_t RTS_DELTA_OFFSET = 0;
    // static constexpr uint64_t RTS_DELTA_MASK = 0xffff;

    // static constexpr std::size_t ownership_capacity = 16;
    // static_assert(ownership_capacity == std::popcount(OWNERSHIP_BITS_MASK));
};

struct GradusMetadataRemote {
    enum class Ownership : uint8_t { NONE = 0, SHARED, EXCLUSIVE };
    enum class RangeTag : uint8_t { NONE = 0, START, INNER, END };
    enum class State : uint8_t { GROWING = 0, SHRINK_FOR_SHARED, SHRINK_FOR_EXCLUSIVE };

    RWLock latch;

    SpinLock lock;

    // concurrency control
    CCMetadata* cc_meta{nullptr};

    // ownership
    Ownership ownership{Ownership::NONE};
    State state{State::GROWING};
    // ownership for scan
    RangeTag range_tag{RangeTag::NONE};

    GradusMetadataRemote(bool is_valid = true){};
};

} // namespace star
