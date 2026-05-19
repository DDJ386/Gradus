#pragma once

#include "common/CXLMemory.h"
#include "common/parallel_hashmap/phmap.h"

#include <glog/logging.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <string_view>
#include <utility>
#include <vector>

namespace star {

class GradusHotKey {
    static constexpr std::size_t MAX_KEY_BYTES = 32;

    std::size_t table_id;
    std::size_t key_size;
    std::array<std::byte, MAX_KEY_BYTES> key_buffer;

    friend struct GradusHotKeyHash;

  public:
    bool operator==(const GradusHotKey& other) const {
        return this->table_id == other.table_id && this->key_size == other.key_size
               && std::memcmp(this->key_buffer.data(), other.key_buffer.data(), this->key_size) == 0;
    };

    bool operator!=(const GradusHotKey& other) const { return !(*this == other); }

    bool operator<(const GradusHotKey& other) const {
        if (this->table_id != other.table_id) {
            return this->table_id < other.table_id;
        }
        if (this->key_size != other.key_size) {
            return this->key_size < other.key_size;
        }
        return std::memcmp(this->key_buffer.data(), other.key_buffer.data(), this->key_size) < 0;
    }

    bool operator>(const GradusHotKey& other) const { return other < *this; }

    GradusHotKey(const void* key, std::size_t key_size, std::size_t table_id) : table_id(table_id), key_size(key_size) {
        CHECK(key_size <= MAX_KEY_BYTES);
        std::memcpy(this->key_buffer.data(), key, this->key_size);
    }
};

struct GradusHotKeyHash {
    static std::size_t hash_combine(std::size_t seed, std::size_t v) {
        return seed ^ (v + 0x9e3779b9 + (seed << 6) + (seed >> 2));
    }
    size_t operator()(const star::GradusHotKey& k) const {
        size_t seed = 0;

        hash_combine(seed, std::hash<std::size_t>{}(k.table_id));

        hash_combine(seed, std::hash<std::size_t>{}(k.key_size));

        std::string_view sv(reinterpret_cast<const char*>(k.key_buffer.data()), k.key_size);
        hash_combine(seed, std::hash<std::string_view>{}(sv));

        return seed;
    }
};

class GradusHotMetadata {
    [[nodiscard]] bool try_lock_shared() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (WRITTER_BIT << LOCK_OFFSET)) != 0) {
                // already exclusive locked, cannot acquire shared latch
                return false;
            }
            if ((expected & (READER_MASK << LOCK_OFFSET)) == (READER_MASK << LOCK_OFFSET)) {
                // already has max shared latch, cannot acquire shared latch
                return false;
            }
            const auto desired = expected + (1U << LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (WRITTER_BIT << LOCK_OFFSET)) != 0) {
                // already latched
                return false;
            }

            // we acquire the write lock first and wait for all readers to exit the critical section.
            const auto desired = expected | (WRITTER_BIT << LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                while ((atomic_word.load(acquire) & (READER_MASK << LOCK_OFFSET)) != 0) {
                    __builtin_ia32_pause();
                }
                return true;
            }
        }
    }

    bool has_ownership(std::size_t node) const {
        return atomic_word.load(relaxed) & (1U << (OWNERSHIP_BITS_OFFSET + node));
    }

    void clear_ownership() { atomic_word.fetch_and(~(OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET), acq_rel); }

    bool is_valid() const { return (atomic_word.load(relaxed) >> VALID_BIT_OFFSET) & VALID_BIT_MASK; }

    void set_valid(bool valid) {
        if (valid) {
            atomic_word.fetch_or(VALID_BIT_MASK << VALID_BIT_OFFSET, acq_rel);
        } else {
            atomic_word.fetch_and(~(VALID_BIT_MASK << VALID_BIT_OFFSET), acq_rel);
        }
    }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    // bit 24 - 24: valid bit
    // bit 23 - 16: RWLock
    // bit 15 - 0: ownership of up to 16 nodes
    std::atomic_uint32_t atomic_word;

    static constexpr std::uint32_t VALID_BIT_OFFSET = 24;
    static constexpr std::uint32_t VALID_BIT_MASK = 0x01;
    static constexpr std::uint32_t LOCK_OFFSET = 16;
    static constexpr std::uint32_t LOCK_MASK = 0xff;
    static constexpr std::uint32_t OWNERSHIP_BITS_OFFSET = 0;
    static constexpr std::uint32_t OWNERSHIP_BITS_MASK = 0xffff;

    static constexpr uint32_t WRITTER_BIT = 0x80;
    static constexpr uint32_t READER_MASK = 0x7f;
};

struct GradusHotEntry {
    GradusHotMetadata metadata;
    uint64_t cxl_value_offset;
};

class GradusCountMinSketch {
  public:
    GradusCountMinSketch(std::size_t width, std::size_t depth)
        : width(width), depth(depth), counters(std::make_unique<std::atomic_uint64_t[]>(width * depth)) {
        CHECK(width >= 1 && depth >= 1);
    }

    uint64_t record(const GradusHotKey& key) {
        uint64_t min_counter = std::numeric_limits<uint64_t>::max();
        for (std::size_t row = 0; row < depth; ++row) {
            auto& counter = counters[row * width + bucket(key, row)];
            auto current = counter.fetch_add(1, std::memory_order_relaxed) + 1;
            min_counter = std::min(min_counter, current);
        }
        return min_counter;
    }

    [[nodiscard]] uint64_t estimate(const GradusHotKey& key) const {
        uint64_t min_counter = std::numeric_limits<uint64_t>::max();
        for (std::size_t row = 0; row < depth; ++row) {
            auto& counter = counters[row * width + bucket(key, row)];
            auto current = counter.load(std::memory_order_relaxed);
            min_counter = std::min(min_counter, current);
        }
        return min_counter == std::numeric_limits<uint64_t>::max() ? 0 : min_counter;
    }

  private:
    [[nodiscard]] std::size_t bucket(const GradusHotKey& key, std::size_t row) const {
        std::size_t seed = GradusHotKeyHash{}(key);
        return GradusHotKeyHash::hash_combine(seed, row) % width;
    }

  private:
    std::size_t width;
    std::size_t depth;
    std::unique_ptr<std::atomic_uint64_t[]> counters;
};

struct GradusHotSample {
    GradusHotKey key;
    uint64_t counter;
};

class GradusHotSampler {
  public:
    GradusHotSampler(std::size_t capacity, std::size_t sketch_width, std::size_t sketch_depth)
        : capacity(capacity), sketch(sketch_width, sketch_depth) {
        entries.reserve(capacity);
    }

    uint64_t record_sample(const GradusHotKey& key) {
        std::lock_guard lock(mtx);
        const auto counter = sketch.record(key);

        if (capacity == 0) {
            return counter;
        }

        auto position_it = positions.find(key);
        if (position_it != positions.end()) {
            entries[position_it->second].counter = counter;
            sift_down(position_it->second);
            return counter;
        }

        if (entries.size() < capacity) {
            entries.push_back({key, counter});
            positions[key] = entries.size() - 1;
            sift_up(entries.size() - 1);
            return counter;
        }

        if (counter <= entries.front().counter) {
            return counter;
        }

        positions.erase(entries.front().key);
        entries.front() = {key, counter};
        positions[key] = 0;
        sift_down(0);
        return counter;
    }

    [[nodiscard]] std::vector<GradusHotSample> snapshot() const {
        std::lock_guard lock(mtx);
        auto copy = entries;
        std::sort(copy.begin(), copy.end(), [](const auto& lhs, const auto& rhs) {
            if (lhs.counter != rhs.counter) {
                return lhs.counter > rhs.counter;
            }
            return lhs.key > rhs.key;
        });
        return copy;
    }

    const std::vector<GradusHotSample>& get_entries() const { return entries; }

    [[nodiscard]] std::size_t size() const { return entries.size(); }

    

    void clear() {
        std::lock_guard lock(mtx);
        entries.clear();
        positions.clear();
    }

  private:
    static bool less_than(const GradusHotSample& lhs, const GradusHotSample& rhs) {
        if (lhs.counter != rhs.counter) {
            return lhs.counter < rhs.counter;
        }
        return lhs.key < rhs.key;
    }

    void swap_entries(std::size_t lhs, std::size_t rhs) {
        std::swap(entries[lhs], entries[rhs]);
        positions[entries[lhs].key] = lhs;
        positions[entries[rhs].key] = rhs;
    }

    void sift_up(std::size_t index) {
        while (index > 0) {
            const auto parent = (index - 1) / 2;
            if (!less_than(entries[index], entries[parent])) {
                break;
            }
            swap_entries(index, parent);
            index = parent;
        }
    }

    void sift_down(std::size_t index) {
        while (true) {
            auto smallest = index;
            const auto left = index * 2 + 1;
            const auto right = left + 1;

            if (left < entries.size() && less_than(entries[left], entries[smallest])) {
                smallest = left;
            }
            if (right < entries.size() && less_than(entries[right], entries[smallest])) {
                smallest = right;
            }
            if (smallest == index) {
                return;
            }

            swap_entries(index, smallest);
            index = smallest;
        }
    }

  private:
    std::size_t capacity;
    GradusCountMinSketch sketch;
    std::vector<GradusHotSample> entries;
    std::unordered_map<GradusHotKey, std::size_t, GradusHotKeyHash> positions;
    std::mutex mtx;
};

class GradusHotSet {
  public:
    GradusHotSet() = default;
    GradusHotSet(const std::size_t size) {
        hot_set.reserve(size);
    }

    GradusHotEntry* find(const GradusHotKey& key) {
        auto it = hot_set.find(key);
        if (it != hot_set.end()) {
            return &it->second;
        }
        return nullptr;
    }

    bool insert(const GradusHotKey& key, const GradusHotEntry& entry) {
        auto [it, inserted] = hot_set.emplace(key, entry);
        return inserted;
    }
  private:
    using hmap_t = phmap::flat_hash_map<GradusHotKey, GradusHotEntry, GradusHotKeyHash, std::equal_to<GradusHotKey>,
                                        CXLHWccAllocator<std::pair<GradusHotKey, GradusHotEntry>>>;
    hmap_t hot_set;
};

} // namespace star

namespace std {
template <> struct hash<star::GradusHotKey> {
    size_t operator()(const star::GradusHotKey& k) const { return star::GradusHotKeyHash{}(k); }
};
} // namespace std