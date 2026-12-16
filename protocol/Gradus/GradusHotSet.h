#pragma once

#include "protocol/Gradus/GradusReplica.h"

#include "common/parallel_hashmap/btree.h"
#include "protocol/Gradus/GradusHotKey.h"
#include "protocol/Gradus/GradusPromotionRuntime.h"

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <new>

namespace star {

template <typename Metadata> struct GradusHotEntry {
    GradusHotEntry(Metadata* metadata, void* value) : metadata(metadata), value(value) { CHECK(metadata != nullptr); }
    GradusHotEntry(const GradusHotEntry& other) : metadata(other.metadata), value(other.value), local_value(nullptr) {}

    GradusHotEntry& operator=(const GradusHotEntry& other) {
        metadata = other.metadata;
        value = other.value;
        local_value = nullptr;
        return *this;
    }

    Metadata& hot_metadata() const {
        CHECK(metadata != nullptr);
        return *metadata;
    }

    Metadata* metadata = nullptr;
    void* value = nullptr;
    void* local_value = nullptr;
};

template <typename PromotionMetadata, typename Metadata, typename Context>
void gradus_demote_hot_local_value(const Context& context, GradusHotEntry<Metadata>& entry, std::size_t value_size) {
    if (entry.local_value == nullptr) return;
    if (SwccRegion::copies) {
        GradusReplica::discard(entry.local_value);
        return;
    }
    auto* promotion_manager = gradus_promotion_manager<PromotionMetadata>(context);
    CHECK(promotion_manager != nullptr);
    promotion_manager->demote_hot_value(value_size);
    std::free(entry.local_value);
    entry.local_value = nullptr;
}

template <typename PromotionMetadata, typename Metadata, typename Random, typename Context>
void gradus_try_promote_hot_local_value(const Context& context, GradusHotEntry<Metadata>& entry, bool had_ownership,
                                        double sample_probability, Random& random, const void* data,
                                        std::size_t value_size) {
    if (!had_ownership || entry.local_value != nullptr || sample_probability <= 0
        || random.next_double() >= sample_probability) {
        return;
    }
    auto* promotion_manager = gradus_promotion_manager<PromotionMetadata>(context);
    if (promotion_manager == nullptr || !promotion_manager->try_reserve_hot_bytes(value_size)) return;
    entry.local_value = std::malloc(value_size);
    if (entry.local_value != nullptr) {
        std::memcpy(entry.local_value, data, value_size);
        promotion_manager->record_hot_promotion(value_size);
    } else {
        promotion_manager->release_hot_bytes(value_size);
    }
}

template <typename Metadata> class GradusHotSet {
  public:
    using Entry = GradusHotEntry<Metadata>;
    using Map = phmap::flat_hash_map<GradusHotKey,
                                     Entry,
                                     GradusHotKeyHash>;

    explicit GradusHotSet(const std::size_t capacity_hint) : max_size_(capacity_hint) {
        // Rehashing copies entries without their process-local replica.
        if (SwccRegion::copies) entries.reserve(capacity_hint);
    }

    static GradusHotSet* create(const std::size_t capacity_hint) {
        return new GradusHotSet(capacity_hint);
    }

    static void destroy(GradusHotSet* hotset) {
        if (hotset == nullptr)
            return;
        delete hotset;
    }

    GradusHotEntry<Metadata>* find(const GradusHotKey& key) {
        auto it = entries.find(key);
        if (it == entries.end()) {
            return nullptr;
        }
        return &it->second;
    }

    bool contains_table(std::size_t table_id) const {
        CHECK(table_id < GradusHotKey::TABLE_ID_LIMIT);
        return (table_id_mask & (uint32_t{1} << table_id)) != 0;
    }

    bool insert(const GradusHotKey& key, const GradusHotEntry<Metadata>& entry) {
        if (max_size_ == 0 || entries.size() >= max_size_) {
            return false;
        }
        auto [_, inserted] = entries.emplace(key, entry);
        if (!inserted) {
            return false;
        }
        table_id_mask |= uint32_t{1} << key.table_id;
        return true;
    }

    [[nodiscard]] std::size_t size() const { return entries.size(); }

    bool erase(const GradusHotKey& key) { return entries.erase(key) != 0; }

  private:
    Map entries;
    std::size_t max_size_{0};
    uint32_t table_id_mask{0};
};

struct GradusHotCandidate {
    static constexpr std::size_t UNASSIGNED_SLOT = static_cast<std::size_t>(-1);

    GradusHotKey key;
    uint64_t partition_id;
    uint64_t score;
    std::size_t owner;
    std::size_t slot;
    void* table_metadata = nullptr;
    void* table_value = nullptr;
};

} // namespace star
