#pragma once

#include "common/CXLMemory.h"
#include <glog/logging.h>

#include <bitset>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>

namespace star {

struct alignas(64) CCMetadata {
    uint64_t wts{0};
    uint64_t rts{0};
};

struct alignas(64) GradusMetadataLocal {
    std::mutex latch;

    std::mutex lock;

    // concurrency control
    CCMetadata* cc_meta{nullptr};

    // ownership
    uint8_t ref_cnt{0};
    bool is_shared{true};
    std::bitset<16> ownership{0};
    uint8_t pending{0};

    // used for insert and delete
    bool is_valid{false};

    bool is_ownership_valid() const {
        if (!is_shared) {
            return ownership.count() <= 1;
        }
        return true;
    }

    std::size_t get_owner() {
        DCHECK(ownership.count() == 1)
            << "There should be exactly one owner when we call get_owner. Current ownership: " << ownership;
        for (int i = 0; i < ownership.size(); ++i) {
            if (ownership.test(i)) {
                return i;
            }
        }
        CHECK(false) << "There should be an owner when we call get_owner. Current ownership: " << ownership;
        return ownership.size();
    }

    GradusMetadataLocal(bool is_valid = false) : is_valid(is_valid) {
        cc_meta = std::to_address(CXLSWccAllocator<CCMetadata>().allocate(1));
    }
};

struct alignas(64) GradusMetadataRemote {
    enum class Ownership : uint8_t { NONE = 0, SHARED, EXCLUSIVE };
    enum class RangeTag : uint8_t { NONE = 0, START, INNER, END };
    enum class State : uint8_t { GROWING = 0, SHRINK_FOR_SHARED, SHRINK_FOR_EXCLUSIVE };

    std::mutex latch;

    std::mutex lock;

    // concurrency control
    CCMetadata* cc_meta{nullptr};

    // ownership
    Ownership ownership{Ownership::NONE};
    uint8_t ref_cnt{0};
    State state{State::GROWING};
    // ownership for scan
    RangeTag range_tag{RangeTag::NONE};

    GradusMetadataRemote(bool is_valid = true){};
};

} // namespace star
