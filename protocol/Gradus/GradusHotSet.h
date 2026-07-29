#pragma once

#include "common/parallel_hashmap/phmap.h"
#include "protocol/Gradus/GradusHotKey.h"

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>

namespace star {

template <typename Metadata> struct GradusHotEntry {
    GradusHotEntry(Metadata* metadata, void* value) : metadata(metadata), value(value) { CHECK(metadata != nullptr); }
    GradusHotEntry(const GradusHotEntry& other) : metadata(other.metadata), value(other.value) {}

    GradusHotEntry& operator=(const GradusHotEntry& other) {
        metadata = other.metadata;
        value = other.value;
        return *this;
    }

    Metadata& hot_metadata() const {
        CHECK(metadata != nullptr);
        return *metadata;
    }

    Metadata* metadata = nullptr;
    void* value = nullptr;
};

template <typename Metadata> class GradusHotSet {
  public:
    explicit GradusHotSet(const std::size_t capacity_hint) : max_size_(capacity_hint) {
        if (capacity_hint > 0) {
            entries.reserve(capacity_hint);
        }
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

  private:
    phmap::flat_hash_map<GradusHotKey, GradusHotEntry<Metadata>, GradusHotKeyHash> entries;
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
};

} // namespace star
