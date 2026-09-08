#pragma once

#include "protocol/Gradus/GradusHotKey.h"

#include <cstdint>

namespace star {

enum class GradusPromotionSource : uint8_t { LOCAL, REMOTE };

struct GradusPromotionSlot {
    void* metadata{nullptr};
    void* cxl_value{nullptr};
    GradusHotKey key;
    GradusPromotionSource source{GradusPromotionSource::LOCAL};

    bool occupied() const { return metadata != nullptr; }

    void clear() {
        metadata = nullptr;
        cxl_value = nullptr;
        key = GradusHotKey();
        source = GradusPromotionSource::LOCAL;
    }
};

enum class GradusPromotionSlotState : uint8_t { FREE, OCCUPIED, EVICTING, CHECKED_OUT };

} // namespace star
