#pragma once

#include "protocol/Gradus/GradusHotKey.h"
#include "protocol/Gradus/GradusPromotionManager.h"

#include <cstddef>
#include <memory>
#include <mutex>

namespace star {

template <typename Metadata> struct GradusPromotionMetadataPair;

class GradusPromotionRuntimeHandle {
  public:
    virtual ~GradusPromotionRuntimeHandle() = default;
    virtual void* runtime() = 0;
    virtual void shutdown() = 0;
    virtual GradusPromotionStatsSnapshot stats_snapshot() const = 0;
};

template <typename MetadataLocal, typename MetadataRemote> class GradusPromotionRuntime final : public GradusPromotionRuntimeHandle {
  public:
    GradusPromotionRuntime(const GradusPromotionConfig& config, const GradusPromotionValueSizes& value_sizes)
        : manager(config, value_sizes) {}

    void* runtime() override { return &manager; }
    void shutdown() override { manager.shutdown(); }
    GradusPromotionStatsSnapshot stats_snapshot() const override { return manager.stats_snapshot(); }

  private:
    GradusPromotionManager<MetadataLocal, MetadataRemote> manager;
};

template <typename Metadata, typename Context>
auto* gradus_promotion_manager(const Context& context) {
    using Pair = GradusPromotionMetadataPair<Metadata>;
    return static_cast<GradusPromotionManager<typename Pair::Local, typename Pair::Remote>*>(
        context.gradus_promotion_runtime);
}

template <typename Metadata> auto* gradus_promotion_manager(void* runtime) {
    using Pair = GradusPromotionMetadataPair<Metadata>;
    return static_cast<GradusPromotionManager<typename Pair::Local, typename Pair::Remote>*>(runtime);
}

template <typename Metadata, typename Context, typename Random>
void gradus_try_promote_access(const Context& context, Random& random, Metadata& metadata, void* cxl_value,
                               const void* key, std::size_t key_size, std::size_t table_id) {
    auto* manager = gradus_promotion_manager<Metadata>(context);
    if (manager == nullptr || context.gradus_promotion_sample_probability <= 0
        || random.next_double() >= context.gradus_promotion_sample_probability) {
        return;
    }

    if (metadata.get_local_ptr() != nullptr || metadata.is_promotion_registered()) {
        metadata.set_referenced();
        return;
    }

    GradusHotKey hot_key(key, key_size, table_id);
    if (metadata.set_referenced()) {
        manager->try_promote_locked(metadata, cxl_value, hot_key);
    }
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
void* gradus_select_value_locked(const Context& context, MetadataLocal& metadata, void* cxl_value) {
    void* local_value = metadata.get_local_ptr();
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr) {
        manager->record_value_access(local_value != nullptr);
    }
    if (local_value != nullptr) {
        metadata.set_referenced();
        return local_value;
    }
    return cxl_value;
}

template <typename MetadataLocal, typename Context>
void gradus_demote_for_publication(const Context& context, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr) {
        manager->demote_for_publication(metadata);
    }
}

template <typename MetadataLocal, typename Context>
void gradus_sync_for_shared_ownership(const Context& context, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr) {
        manager->sync_for_shared_ownership(metadata);
    }
}

template <typename Metadata> void gradus_demote_for_publication(void* runtime, Metadata& metadata) {
    if (auto* manager = gradus_promotion_manager<Metadata>(runtime); manager != nullptr) {
        manager->demote_for_publication(metadata);
    }
}

template <typename Metadata>
void gradus_sync_for_shared_ownership(void* runtime, Metadata& metadata) {
    if (auto* manager = gradus_promotion_manager<Metadata>(runtime); manager != nullptr) {
        manager->sync_for_shared_ownership(metadata);
    }
}

template <typename MetadataLocal, typename Context>
void gradus_detach_for_delete(const Context& context, MetadataLocal& metadata) {
    if (auto* manager = gradus_promotion_manager<MetadataLocal>(context); manager != nullptr) {
        manager->detach_for_delete(metadata);
    }
}

template <typename Metadata> void gradus_detach_for_delete(void* runtime, Metadata& metadata) {
    if (auto* manager = gradus_promotion_manager<Metadata>(runtime); manager != nullptr) {
        manager->detach_for_delete(metadata);
    }
}

} // namespace star
