#pragma once

#include "protocol/Gradus/GradusHotKey.h"

#include <cstdint>

namespace star {

template <typename MetadataLocal> struct GradusPromotionSlot {
    MetadataLocal* metadata{nullptr};
    void* cxl_value{nullptr};
    GradusHotKey key;

    bool occupied() const { return metadata != nullptr; }

    void clear() {
        metadata = nullptr;
        cxl_value = nullptr;
        key = GradusHotKey();
    }
};

enum class GradusPromotionSlotState : uint8_t { FREE, OCCUPIED, EVICTING, CHECKED_OUT };

} // namespace star
