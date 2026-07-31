#pragma once

#include "protocol/Gradus/GradusHotKey.h"
#include "protocol/Gradus/GradusPromotionManager.h"

#include <cstddef>
#include <memory>
#include <mutex>

namespace star {

class GradusPromotionRuntimeHandle {
  public:
    virtual ~GradusPromotionRuntimeHandle() = default;
    virtual void* runtime() = 0;
    virtual void shutdown() = 0;
    virtual GradusPromotionStatsSnapshot stats_snapshot() const = 0;
};

template <typename MetadataLocal> class GradusPromotionRuntime final : public GradusPromotionRuntimeHandle {
  public:
    GradusPromotionRuntime(const GradusPromotionConfig& config, const GradusPromotionValueSizes& value_sizes)
        : manager(config, value_sizes) {}

    void* runtime() override { return &manager; }
    void shutdown() override { manager.shutdown(); }
    GradusPromotionStatsSnapshot stats_snapshot() const override { return manager.stats_snapshot(); }

  private:
    GradusPromotionManager<MetadataLocal> manager;
};

template <typename MetadataLocal, typename Context>
GradusPromotionManager<MetadataLocal>* gradus_promotion_manager(const Context& context) {
    return static_cast<GradusPromotionManager<MetadataLocal>*>(context.gradus_promotion_runtime);
}

template <typename MetadataLocal>
GradusPromotionManager<MetadataLocal>* gradus_promotion_manager(void* runtime) {
    return static_cast<GradusPromotionManager<MetadataLocal>*>(runtime);
}

template <typename MetadataLocal, typename Context, typename Random>
void gradus_try_promote_access(const Context& context, Random& random, MetadataLocal& metadata, void* cxl_value,
                               const void* key, std::size_t key_size, std::size_t table_id) {
    auto* manager = gradus_promotion_manager<MetadataLocal>(context);
    if (manager == nullptr || context.gradus_promotion_sample_probability <= 0
        || random.next_double() >= context.gradus_promotion_sample_probability) {
        return;
    }

    {
        std::unique_lock latch(metadata, std::try_to_lock);
        if (!latch.owns_lock() || metadata.get_local_ptr() != nullptr || metadata.is_promotion_registered()) {
            return;
        }
    }

    GradusHotKey hot_key(key, key_size, table_id);
    manager->record_local_sample(hot_key);
    manager->try_promote(metadata, cxl_value, hot_key, false);
}

template <typename MetadataLocal>
void* gradus_select_value_locked(MetadataLocal& metadata, void* cxl_value) {
    if (void* local_value = metadata.get_local_ptr(); local_value != nullptr) {
        metadata.set_referenced();
        return local_value;
    }
    return cxl_value;
}

template <typename MetadataLocal, typename Context>
void gradus_record_remote_access(const Context& context, const void* key, std::size_t key_size, std::size_t table_id) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr) {
        manager->record_remote_access(GradusHotKey(key, key_size, table_id));
    }
}

template <typename MetadataLocal>
void gradus_record_remote_access(void* runtime, const void* key, std::size_t key_size, std::size_t table_id) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(runtime); manager != nullptr) {
        manager->record_remote_access(GradusHotKey(key, key_size, table_id));
    }
}

template <typename MetadataLocal, typename Context>
void gradus_demote_for_publication(const Context& context, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr
        && metadata.get_local_ptr() != nullptr) {
        manager->demote_for_publication(metadata);
    }
}

template <typename MetadataLocal> void gradus_demote_for_publication(void* runtime, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(runtime); manager != nullptr
        && metadata.get_local_ptr() != nullptr) {
        manager->demote_for_publication(metadata);
    }
}

template <typename MetadataLocal, typename Context>
void gradus_detach_for_delete(const Context& context, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr) {
        manager->detach_for_delete(metadata);
    }
}

template <typename MetadataLocal> void gradus_detach_for_delete(void* runtime, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(runtime); manager != nullptr) {
        manager->detach_for_delete(metadata);
    }
}

} // namespace star
