#pragma once

#include "common/CXLMemory.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "protocol/Gradus/GradusMetadata.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iomanip>
#include <immintrin.h>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace star {

class GradusHotKey {
  public:
    static constexpr std::size_t MAX_KEY_BYTES = 32;

    std::size_t table_id;
    std::size_t key_size;
    std::array<std::byte, MAX_KEY_BYTES> key_buffer;

    friend struct GradusHotKeyHash;

  public:
    GradusHotKey() : table_id(0), key_size(0), key_buffer{} {}

    GradusHotKey(const void* key, std::size_t key_size, std::size_t table_id) : table_id(table_id), key_size(key_size) {
        CHECK(key_size <= MAX_KEY_BYTES);
        std::memcpy(this->key_buffer.data(), key, this->key_size);
    }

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
};

struct GradusHotKeyHash {
    static std::size_t hash_combine(std::size_t seed, std::size_t v) {
        return seed ^ (v + 0x9e3779b9 + (seed << 6) + (seed >> 2));
    }
    size_t operator()(const star::GradusHotKey& k) const {
        size_t seed = 0;

        seed = hash_combine(seed, std::hash<std::size_t>{}(k.table_id));

        seed = hash_combine(seed, std::hash<std::size_t>{}(k.key_size));

        std::string_view sv(reinterpret_cast<const char*>(k.key_buffer.data()), k.key_size);
        seed = hash_combine(seed, std::hash<std::string_view>{}(sv));

        return seed;
    }
};

class GradusHotMetadata {
  public:
    GradusHotMetadata() : atomic_word(0) {}
    GradusHotMetadata(bool valid, uint16_t ownership) : atomic_word(make_initial_word(valid, ownership)) {}

    GradusHotMetadata(const GradusHotMetadata& other) : atomic_word(other.atomic_word.load(relaxed)) {}

    GradusHotMetadata& operator=(const GradusHotMetadata& other) {
        atomic_word.store(other.atomic_word.load(relaxed), relaxed);
        return *this;
    }

    ///////////////////////////////////////////////////////////////////////////////
    // Row lock
    ///////////////////////////////////////////////////////////////////////////////

    [[nodiscard]] bool try_lock_row() {
        assert_write_latched();
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if (is_locked_word(expected)) {
                // already locked
                return false;
            }

            const auto desired = expected | LOCK_BIT;
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock_row() {
        while (!try_lock_row()) {
            while (is_locked_word(atomic_word.load(relaxed))) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_row() { atomic_word.fetch_and(~LOCK_BIT, release); }

    [[nodiscard]] bool is_row_locked() const { return is_locked_word(atomic_word.load(relaxed)); }

    ///////////////////////////////////////////////////////////////////////////////
    // Latch
    ///////////////////////////////////////////////////////////////////////////////

    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & ((WRITTER_BIT | READER_MASK) << LATCH_OFFSET)) != 0) {
                return false;
            }

            const auto desired = expected | (WRITTER_BIT << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock() {
        while (true) {
            auto expected = atomic_word.load(relaxed);
            if ((expected & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                while ((atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                    __builtin_ia32_pause();
                }
                continue;
            }

            const auto desired = expected | (WRITTER_BIT << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                while ((atomic_word.load(acquire) & (READER_MASK << LATCH_OFFSET)) != 0) {
                    __builtin_ia32_pause();
                }
                return;
            }
        }
    }

    void unlock() { atomic_word.fetch_and(~(WRITTER_BIT << LATCH_OFFSET), release); }

    [[nodiscard]] bool try_lock_shared() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                return false;
            }
            if ((expected & (READER_MASK << LATCH_OFFSET)) == (READER_MASK << LATCH_OFFSET)) {
                return false;
            }

            const auto desired = expected + (1ULL << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock_shared() {
        while (!try_lock_shared()) {
            while ((atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_shared() { atomic_word.fetch_sub(1ULL << LATCH_OFFSET, release); }

    [[nodiscard]] bool is_exclusive_locked() const {
        return (atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0;
    }

    [[nodiscard]] bool is_shared_locked() const {
        return (atomic_word.load(relaxed) & (READER_MASK << LATCH_OFFSET)) != 0;
    }

    [[nodiscard]] bool is_locked() const {
        return (atomic_word.load(relaxed) & ((WRITTER_BIT | READER_MASK) << LATCH_OFFSET)) != 0;
    }

    void unlock_after_write(std::size_t node, bool valid, uint64_t tid) {
        CHECK(node < ownership_capacity);
        CHECK(tid <= TID_MASK);
        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK(is_locked_word(expected));
            CHECK(tid > tid_from_word(expected));

            auto desired =
                expected
                & ~(LOCK_BIT | VALID_BIT | (TID_MASK << TID_OFFSET) | (OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET));
            desired |= tid << TID_OFFSET;
            if (valid) {
                desired |= VALID_BIT;
                desired |= 1ULL << (OWNERSHIP_BITS_OFFSET + node);
            }
            if (atomic_word.compare_exchange_strong(expected, desired, release, relaxed)) {
                return;
            }
        }
    }

    bool has_ownership(std::size_t node) const {
        CHECK(node < ownership_capacity);
        assert_read_latched();
        return get_ownership() & (1ULL << node);
    }

    void set_ownership(std::size_t node) {
        CHECK(node < ownership_capacity);
        assert_write_latched();

        auto expected = atomic_word.load(acquire);
        while (true) {
            assert_valid();
            assert_unlocked();
            if (expected & (1ULL << (OWNERSHIP_BITS_OFFSET + node))) {
                return;
            }
            const auto desired = expected | (1ULL << (OWNERSHIP_BITS_OFFSET + node));
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    void clear_ownership() {
        assert_write_latched();
        atomic_word.fetch_and(~(OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET), acq_rel);
    }

    bool is_valid() const { return is_valid_word(atomic_word.load(acquire)); }

    void set_valid(bool valid) {
        if (valid) {
            atomic_word.fetch_or(VALID_BIT, acq_rel);
        } else {
            atomic_word.fetch_and(~VALID_BIT, acq_rel);
        }
    }

    [[nodiscard]] uint64_t load_word() const { return atomic_word.load(acquire); }

    [[nodiscard]] uint64_t load_tid() const { return tid_from_word(load_word()); }

    uint16_t get_ownership() const {
        assert_read_latched();
        return (atomic_word.load(acquire) >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK;
    }

    static bool has_ownership(uint64_t word, std::size_t node) {
        CHECK(node < ownership_capacity);
        return word & (1ULL << (OWNERSHIP_BITS_OFFSET + node));
    }

    static bool is_locked_word(uint64_t word) { return (word & LOCK_BIT) != 0; }

    static bool is_valid_word(uint64_t word) { return (word & VALID_BIT) != 0; }

    static bool is_readable_word(uint64_t word) { return !is_locked_word(word) && is_valid_word(word); }

    static uint64_t tid_from_word(uint64_t word) { return (word >> TID_OFFSET) & TID_MASK; }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    // bit 63 - 26: hot OCC tid
    // bit 25 - 25: valid bit
    // bit 24 - 24: row lock
    // bit 23 - 16: RWLock-like latch
    // bit 15 - 0: ownership of up to 16 nodes
    std::atomic_uint64_t atomic_word{0};

    static constexpr uint64_t TID_OFFSET = 26;
    static constexpr uint64_t TID_MASK = (1ULL << (64 - TID_OFFSET)) - 1;
    static constexpr uint64_t VALID_BIT_OFFSET = 25;
    static constexpr uint64_t VALID_BIT = 1ULL << VALID_BIT_OFFSET;
    static constexpr uint64_t LOCK_BIT_OFFSET = 24;
    static constexpr uint64_t LOCK_BIT = 1ULL << LOCK_BIT_OFFSET;
    static constexpr uint64_t LATCH_OFFSET = 16;
    static constexpr uint64_t LATCH_MASK = 0xff;
    static constexpr uint64_t VERSION_BITS_MASK = LOCK_BIT | VALID_BIT | (TID_MASK << TID_OFFSET);
    static constexpr uint64_t OWNERSHIP_BITS_OFFSET = 0;
    static constexpr uint64_t OWNERSHIP_BITS_MASK = 0xffff;

    static constexpr uint64_t WRITTER_BIT = 0x80;
    static constexpr uint64_t READER_MASK = 0x7f;

    static constexpr std::size_t ownership_capacity = 16;
    static_assert(ownership_capacity == std::popcount(OWNERSHIP_BITS_MASK));

    static uint64_t make_initial_word(bool valid, uint16_t ownership) {
        CHECK(valid || ownership == 0) << "invalid hot metadata cannot have ownership";

        uint64_t word = static_cast<uint64_t>(ownership) << OWNERSHIP_BITS_OFFSET;
        if (valid) {
            word |= VALID_BIT;
        }
        return word;
    }

    void assert_write_latched() const {
        CHECK((atomic_word.load(acquire) & (WRITTER_BIT << LATCH_OFFSET)) != 0)
            << "hot metadata update requires write latch";
    }

    void assert_read_latched() const {
        CHECK((atomic_word.load(acquire) & ((WRITTER_BIT | READER_MASK) << LATCH_OFFSET)) != 0)
            << "hot metadata read requires latch";
    }

    void assert_valid() const {
        CHECK((atomic_word.load(acquire) & VALID_BIT) != 0) << "cannot edit ownership of invalid hot metadata";
    }

    void assert_unlocked() const {
        CHECK((atomic_word.load(acquire) & LOCK_BIT) == 0) << "cannot edit ownership of locked hot metadata";
    }
};

struct GradusHotEntry {
    GradusHotEntry() = default;
    explicit GradusHotEntry(void* value) : value(value) {}
    explicit GradusHotEntry(uint64_t value_address) : value(reinterpret_cast<void*>(value_address)) {}
    GradusHotEntry(GradusHotMetadata* metadata, void* value) : metadata(metadata), value(value) {
        CHECK(metadata != nullptr);
    }
    GradusHotEntry(const GradusHotEntry& other)
        : metadata(other.metadata), value(other.value) {}

    GradusHotEntry& operator=(const GradusHotEntry& other) {
        metadata = other.metadata;
        value = other.value;
        return *this;
    }

    GradusHotMetadata& hot_metadata() const {
        CHECK(metadata != nullptr);
        return *metadata;
    }

    GradusHotMetadata* metadata = nullptr;
    void* value = nullptr;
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

    void clear() {
        for (std::size_t i = 0; i < width * depth; ++i) {
            counters[i].store(0, std::memory_order_relaxed);
        }
    }

    void decay(double factor) {
        CHECK(factor >= 0 && factor <= 1);
        if (factor == 0) {
            clear();
            return;
        }
        for (std::size_t i = 0; i < width * depth; ++i) {
            const auto current = counters[i].load(std::memory_order_relaxed);
            counters[i].store(static_cast<uint64_t>(static_cast<double>(current) * factor),
                              std::memory_order_relaxed);
        }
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
    uint64_t partition_id;
    uint64_t counter;

    GradusHotSample() : key(), partition_id(0), counter(0) {}
    GradusHotSample(const GradusHotKey& key, uint64_t partition_id, uint64_t counter)
        : key(key), partition_id(partition_id), counter(counter) {}
};

class GradusHotSampler {
  public:
    GradusHotSampler(std::size_t capacity, std::size_t sketch_width, std::size_t sketch_depth,
                     std::size_t heap_shard_count = 1)
        : capacity(capacity), heap_shard_count(std::max<std::size_t>(1, heap_shard_count)) {
        shards.reserve(this->heap_shard_count);
        const auto base_capacity = capacity / this->heap_shard_count;
        const auto extra_capacity = capacity % this->heap_shard_count;
        const auto base_sketch_width = sketch_width / this->heap_shard_count;
        const auto extra_sketch_width = sketch_width % this->heap_shard_count;
        for (std::size_t i = 0; i < this->heap_shard_count; ++i) {
            const auto shard_capacity = base_capacity + (i < extra_capacity ? 1 : 0);
            const auto shard_sketch_width =
                std::max<std::size_t>(1, base_sketch_width + (i < extra_sketch_width ? 1 : 0));
            shards.emplace_back(std::make_unique<Shard>(shard_capacity, shard_sketch_width, sketch_depth));
        }
    }

    uint64_t record_sample(const GradusHotKey& key, uint64_t partition_id) {
        return shard_for(key).record_sample(key, partition_id);
    }

    [[nodiscard]] std::vector<GradusHotSample> snapshot() const {
        std::vector<GradusHotSample> copy;
        copy.reserve(capacity);
        for (const auto& shard : shards) {
            auto shard_entries = shard->snapshot();
            copy.insert(copy.end(), shard_entries.begin(), shard_entries.end());
        }
        return copy;
    }

    [[nodiscard]] std::vector<GradusHotSample> snapshot_and_decay(double factor) {
        CHECK(factor >= 0 && factor <= 1);
        std::vector<GradusHotSample> copy;
        copy.reserve(capacity);
        for (const auto& shard : shards) {
            auto shard_entries = shard->snapshot_and_decay(factor);
            copy.insert(copy.end(), shard_entries.begin(), shard_entries.end());
        }
        return copy;
    }

    [[nodiscard]] std::vector<GradusHotSample> snapshot_and_clear() { return snapshot_and_decay(0); }

    [[nodiscard]] std::vector<GradusHotSample> get_entries() const { return snapshot(); }

    [[nodiscard]] std::size_t size() const {
        std::size_t total_size = 0;
        for (const auto& shard : shards) {
            total_size += shard->size();
        }
        return total_size;
    }

    void clear() {
        for (const auto& shard : shards) {
            shard->clear();
        }
    }

  private:
    class Shard {
      public:
        Shard(std::size_t capacity, std::size_t sketch_width, std::size_t sketch_depth)
            : capacity(capacity), sketch(sketch_width, sketch_depth) {
            entries.reserve(capacity);
        }

        uint64_t record_sample(const GradusHotKey& key, uint64_t partition_id) {
            std::lock_guard lock(mtx);
            const auto counter = sketch.record(key);

            if (capacity == 0) {
                return counter;
            }

            auto position_it = positions.find(key);
            if (position_it != positions.end()) {
                entries[position_it->second].counter = counter;
                entries[position_it->second].partition_id = partition_id;
                sift_down(position_it->second);
                return counter;
            }

            if (entries.size() < capacity) {
                entries.emplace_back(key, partition_id, counter);
                positions[key] = entries.size() - 1;
                sift_up(entries.size() - 1);
                return counter;
            }

            if (counter <= entries.front().counter) {
                return counter;
            }

            positions.erase(entries.front().key);
            entries.front() = GradusHotSample(key, partition_id, counter);
            positions[key] = 0;
            sift_down(0);
            return counter;
        }

        [[nodiscard]] std::vector<GradusHotSample> snapshot() const {
            std::lock_guard lock(mtx);
            return entries;
        }

        [[nodiscard]] std::vector<GradusHotSample> snapshot_and_decay(double factor) {
            std::lock_guard lock(mtx);
            auto copy = entries;
            if (factor == 0) {
                entries.clear();
                positions.clear();
                sketch.clear();
                return copy;
            }

            for (auto& entry : entries) {
                entry.counter = static_cast<uint64_t>(static_cast<double>(entry.counter) * factor);
            }
            sketch.decay(factor);
            return copy;
        }

        [[nodiscard]] std::size_t size() const {
            std::lock_guard lock(mtx);
            return entries.size();
        }

        void clear() {
            std::lock_guard lock(mtx);
            entries.clear();
            positions.clear();
            sketch.clear();
        }

      private:
        static bool less_than(const GradusHotSample& lhs, const GradusHotSample& rhs) {
            return lhs.counter < rhs.counter;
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
        mutable std::mutex mtx;
    };

    [[nodiscard]] Shard& shard_for(const GradusHotKey& key) {
        return *shards[GradusHotKeyHash{}(key) % heap_shard_count];
    }

    [[nodiscard]] const Shard& shard_for(const GradusHotKey& key) const {
        return *shards[GradusHotKeyHash{}(key) % heap_shard_count];
    }

  private:
    std::size_t capacity;
    std::size_t heap_shard_count;
    std::vector<std::unique_ptr<Shard>> shards;
};

class GradusHotSet {
  public:
    GradusHotSet() : GradusHotSet(0) {}

    explicit GradusHotSet(const std::size_t capacity_hint) : max_size_(capacity_hint) {
        const auto total_capacity = next_power_of_two(std::max(kShardCount, std::max(1ul, capacity_hint) * 2));
        const auto shard_capacity = std::max(1ul, total_capacity / kShardCount);
        for (auto& shard : shards) {
            shard.init(shard_capacity);
        }
    }

    ~GradusHotSet() {
        for (auto& shard : shards) {
            shard.destroy();
        }
    }

    GradusHotEntry* find(const GradusHotKey& key) { return shard_for(key).find(key); }

    bool insert(const GradusHotKey& key, const GradusHotEntry& entry) {
        return shard_for(key).insert(key, entry, size_, max_size_);
    }

    [[nodiscard]] std::size_t size() const { return size_.load(std::memory_order_acquire); }

  private:
    static constexpr std::size_t kShardCount = 64;
    static constexpr std::size_t kShardHashBits = std::countr_zero(kShardCount);
    static constexpr std::uint8_t kEmpty = 0;
    static constexpr std::uint8_t kFull = 1;
    static_assert((1ul << kShardHashBits) == kShardCount);

    struct Bucket {
        std::atomic<std::uint8_t> state{kEmpty};
        GradusHotKey key;
        GradusHotEntry entry;
    };

    class Shard {
      public:
        Shard() = default;
        Shard(const Shard&) = delete;
        Shard& operator=(const Shard&) = delete;

        void init(const std::size_t capacity) {
            CHECK(capacity > 0);
            CHECK((capacity & (capacity - 1)) == 0); // capacity must be a power of two
            capacity_ = capacity;
            buckets = std::make_unique<Bucket[]>(capacity_);
        }

        void destroy() {
            buckets.reset();
            capacity_ = 0;
            size_.store(0, std::memory_order_relaxed);
        }

        GradusHotEntry* find(const GradusHotKey& key) {
            if (buckets == nullptr) {
                return nullptr;
            }

            const auto start = bucket_index(key);
            for (std::size_t probe = 0; probe < capacity_; ++probe) {
                auto& bucket = buckets[(start + probe) & (capacity_ - 1)];
                const auto state = bucket.state.load(std::memory_order_acquire);
                if (state == kEmpty) {
                    return nullptr;
                }
                if (state == kFull && bucket.key == key) {
                    return &bucket.entry;
                }
            }
            return nullptr;
        }

        bool insert(const GradusHotKey& key, const GradusHotEntry& entry, std::atomic<std::size_t>& total_size,
                    const std::size_t max_size) {
            std::lock_guard<SpinLock> guard(lock);
            if (buckets == nullptr || max_size == 0 || size_.load(std::memory_order_relaxed) == capacity_) {
                return false;
            }

            const auto start = bucket_index(key);
            for (std::size_t probe = 0; probe < capacity_; ++probe) {
                auto& bucket = buckets[(start + probe) & (capacity_ - 1)];
                const auto state = bucket.state.load(std::memory_order_acquire);
                if (state == kFull) {
                    if (bucket.key == key) {
                        return false;
                    }
                    continue;
                }

                auto current_size = total_size.load(std::memory_order_relaxed);
                while (true) {
                    if (current_size >= max_size) {
                        return false;
                    }
                    if (total_size.compare_exchange_weak(current_size, current_size + 1, std::memory_order_acq_rel,
                                                         std::memory_order_relaxed)) {
                        break;
                    }
                }

                bucket.key = key;
                bucket.entry = entry;
                bucket.state.store(kFull, std::memory_order_release);
                size_.fetch_add(1, std::memory_order_relaxed);
                return true;
            }
            return false;
        }

        [[nodiscard]] std::size_t size() const { return size_.load(std::memory_order_acquire); }

      private:
        [[nodiscard]] std::size_t bucket_index(const GradusHotKey& key) const {
            return (GradusHotKeyHash{}(key) >> kShardHashBits) & (capacity_ - 1);
        }

      private:
        std::unique_ptr<Bucket[]> buckets;
        std::size_t capacity_{0};
        std::atomic<std::size_t> size_{0};
        SpinLock lock;
    };

    static std::size_t next_power_of_two(std::size_t value) {
        CHECK(value > 0);
        value--;
        for (std::size_t shift = 1; shift < sizeof(std::size_t) * 8; shift <<= 1) {
            value |= value >> shift;
        }
        return value + 1;
    }

    Shard& shard_for(const GradusHotKey& key) { return shards[GradusHotKeyHash{}(key) & (kShardCount - 1)]; }

    const Shard& shard_for(const GradusHotKey& key) const {
        return shards[GradusHotKeyHash{}(key) & (kShardCount - 1)];
    }

    std::array<Shard, kShardCount> shards;
    std::size_t max_size_{0};
    std::atomic<std::size_t> size_{0};
};

class GradusHotSharedState {
  public:
    static constexpr std::size_t MAX_HOSTS = 64;

    GradusHotSharedState(std::size_t host_num, std::size_t sample_capacity)
        : host_num(host_num), sample_capacity(sample_capacity) {
        CHECK(host_num > 0 && host_num <= MAX_HOSTS);
        for (std::size_t i = 0; i < MAX_HOSTS; ++i) {
            sample_offsets[i].store(0, std::memory_order_relaxed);
            metadata_offsets[i].store(0, std::memory_order_relaxed);
            value_offset_offsets[i].store(0, std::memory_order_relaxed);
            sample_counts[i].store(0, std::memory_order_relaxed);
            sample_reuses[i].store(false, std::memory_order_relaxed);
            barrier_epochs[i].store(0, std::memory_order_relaxed);
        }
        for (std::size_t host = 0; host < host_num; ++host) {
            auto* samples = CXLSWccAllocator<GradusHotSample>::allocate(sample_capacity).get();
            auto* metadata = CXLHWccAllocator<GradusHotMetadata>::allocate(sample_capacity).get();
            auto* value_offsets = CXLSWccAllocator<uint64_t>::allocate(sample_capacity).get();
            for (std::size_t i = 0; i < this->sample_capacity; ++i) {
                new (&samples[i]) GradusHotSample();
                new (&metadata[i]) GradusHotMetadata();
                value_offsets[i] = 0;
            }
            set_sample_buffer(host, samples);
            set_metadata_buffer(host, metadata);
            set_value_offset_buffer(host, value_offsets);
        }
    }

    void set_sample_buffer(std::size_t host_id, GradusHotSample* samples) {
        CHECK(host_id < host_num);
        sample_offsets[host_id].store(cxl_pointer_to_offset(samples), std::memory_order_release);
    }

    GradusHotSample* sample_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = sample_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotSample*>(cxl_offset_to_pointer(offset));
    }

    void set_metadata_buffer(std::size_t host_id, GradusHotMetadata* metadata) {
        CHECK(host_id < host_num);
        metadata_offsets[host_id].store(cxl_pointer_to_offset(metadata), std::memory_order_release);
    }

    GradusHotMetadata* metadata_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = metadata_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotMetadata*>(cxl_offset_to_pointer(offset));
    }

    GradusHotMetadata* metadata_slot(std::size_t host_id, std::size_t slot) const {
        CHECK(slot < sample_capacity);
        return &metadata_buffer(host_id)[slot];
    }

    void set_value_offset_buffer(std::size_t host_id, uint64_t* value_offsets) {
        CHECK(host_id < host_num);
        value_offset_offsets[host_id].store(cxl_pointer_to_offset(value_offsets), std::memory_order_release);
    }

    uint64_t* value_offset_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = value_offset_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<uint64_t*>(cxl_offset_to_pointer(offset));
    }

    uint64_t* value_offset_slot(std::size_t host_id, std::size_t slot) const {
        CHECK(slot < sample_capacity);
        return &value_offset_buffer(host_id)[slot];
    }

    void publish_hot_slot(std::size_t host_id, std::size_t slot, bool valid, uint16_t ownership,
                          uint64_t value_offset) {
        auto* metadata = metadata_slot(host_id, slot);
        *metadata = GradusHotMetadata(valid, valid ? ownership : 0);
        clflush(metadata, sizeof(*metadata));

        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        *value_offset_ptr = valid ? value_offset : 0;
        clflush(value_offset_ptr, sizeof(*value_offset_ptr));
    }

    uint64_t hot_value_offset(std::size_t host_id, std::size_t slot) const {
        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        clflush(value_offset_ptr, sizeof(*value_offset_ptr));
        return *value_offset_ptr;
    }

    void publish_samples(std::size_t host_id, const std::vector<GradusHotSample>& samples) {
        CHECK(host_id < host_num);
        auto* buffer = sample_buffer(host_id);
        const auto count = std::min(samples.size(), sample_capacity);
        for (std::size_t i = 0; i < count; ++i) {
            buffer[i] = samples[i];
        }
        if (count > 0) {
            clflush(buffer, sizeof(GradusHotSample) * count);
        }
        sample_counts[host_id].store(count, std::memory_order_release);
        clflush(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        sample_reuses[host_id].store(false, std::memory_order_release);
        clflush(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
    }

    bool publish_samples_or_reuse(std::size_t host_id, GradusHotSet* hotset, const std::vector<GradusHotSample>& samples,
                                  double reuse_difference_rate) {
        CHECK(host_id < host_num);
        if (samples_are_close_to_hotset(host_id, hotset, samples, reuse_difference_rate)) {
            sample_reuses[host_id].store(true, std::memory_order_release);
            clflush(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
            return true;
        }
        publish_samples(host_id, samples);
        return false;
    }

    std::size_t sample_count(std::size_t host_id) const {
        CHECK(host_id < host_num);
        clflush(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        return sample_counts[host_id].load(std::memory_order_acquire);
    }

    bool all_hosts_reused_samples() const {
        for (std::size_t host = 0; host < host_num; ++host) {
            clflush(&sample_reuses[host], sizeof(sample_reuses[host]));
            if (!sample_reuses[host].load(std::memory_order_acquire)) {
                return false;
            }
        }
        return true;
    }

    template <typename Callback> void barrier(std::size_t host_id, uint64_t epoch, Callback&& while_waiting) {
        CHECK(host_id < host_num);
        barrier_epochs[host_id].store(epoch, std::memory_order_release);
        clflush(&barrier_epochs[host_id], sizeof(barrier_epochs[host_id]));
        bool done = false;
        while (!done) {
            done = true;
            for (std::size_t i = 0; i < host_num; ++i) {
                clflush(&barrier_epochs[i], sizeof(barrier_epochs[i]));
                if (barrier_epochs[i].load(std::memory_order_acquire) < epoch) {
                    done = false;
                    break;
                }
            }
            if (!done) {
                while_waiting();
                std::this_thread::yield();
            }
        }
        return;
    }

    std::size_t hosts() const { return host_num; }

    std::size_t capacity() const { return sample_capacity; }

  private:
    bool samples_are_close_to_hotset(std::size_t host_id, GradusHotSet* hotset,
                                     const std::vector<GradusHotSample>& samples,
                                     double reuse_difference_rate) const {
        CHECK(host_id < host_num);
        if (reuse_difference_rate <= 0 || hotset == nullptr) {
            return false;
        }

        const auto sample_count = std::min(samples.size(), sample_capacity);
        if (sample_count == 0) {
            return false;
        }

        std::size_t hotset_hits = 0;
        for (std::size_t i = 0; i < sample_count; ++i) {
            if (hotset->find(samples[i].key) != nullptr) {
                ++hotset_hits;
            }
        }

        return static_cast<double>(hotset_hits) / static_cast<double>(sample_count) >= (1 - reuse_difference_rate);
    }

    static void clflush(const void* addr, uint64_t len) {
        constexpr uint64_t cacheline_size = 64;
        for (uint64_t ptr = reinterpret_cast<uint64_t>(addr) & ~(cacheline_size - 1);
             ptr < reinterpret_cast<uint64_t>(addr) + len; ptr += cacheline_size) {
            _mm_clflushopt(reinterpret_cast<void*>(ptr));
        }
        _mm_sfence();
    }

    std::size_t host_num;
    std::size_t sample_capacity;
    std::atomic<uint64_t> sample_offsets[MAX_HOSTS];
    std::atomic<uint64_t> metadata_offsets[MAX_HOSTS];
    std::atomic<uint64_t> value_offset_offsets[MAX_HOSTS];
    std::atomic<uint64_t> sample_counts[MAX_HOSTS];
    std::atomic<bool> sample_reuses[MAX_HOSTS];
    std::atomic<uint64_t> barrier_epochs[MAX_HOSTS];
};

class GradusHotRuntime {
  public:
    static void clflush(const void* addr, uint64_t len) {
        constexpr uint64_t cacheline_size = 64;
        for (uint64_t ptr = reinterpret_cast<uint64_t>(addr) & ~(cacheline_size - 1);
             ptr < reinterpret_cast<uint64_t>(addr) + len; ptr += cacheline_size) {
            _mm_clflushopt(reinterpret_cast<void*>(ptr));
        }
        _mm_sfence();
    }

    GradusHotRuntime(std::size_t worker_num, std::size_t sample_capacity, std::size_t sketch_width,
                     std::size_t sketch_depth, std::size_t heap_shard_count,
                     GradusHotSharedState* gradus_hot_shared_state)
        : worker_num(worker_num), sampler(sample_capacity, sketch_width, sketch_depth, heap_shard_count),
          last_rebuild_time(std::chrono::steady_clock::now()), gradus_hot_shared_state(gradus_hot_shared_state) {
        CHECK(worker_num <= MAX_WORKERS);
    }

    GradusHotRuntime(std::size_t worker_num, std::size_t sample_capacity, std::size_t sketch_width,
                     std::size_t sketch_depth, GradusHotSharedState* gradus_hot_shared_state)
        : GradusHotRuntime(worker_num, sample_capacity, sketch_width, sketch_depth, 1, gradus_hot_shared_state) {}

    void record_sample(const GradusHotKey& key, uint64_t partition_id) { sampler.record_sample(key, partition_id); }

    template <typename ContextType, typename DatabaseType, typename PartitionerType, typename WaitCallback>
    void maybe_rebuild_hotset(const ContextType& context, const DatabaseType& db, const PartitionerType& partitioner,
                              WaitCallback&& while_waiting) {
        if (gradus_hot_shared_state == nullptr || context.gradus_hotset_window_ms == 0
            || context.gradus_hotset_size == 0) {
            return;
        }

        const auto now = std::chrono::steady_clock::now();
        if (last_rebuild_time.time_since_epoch().count() != 0
            && std::chrono::duration_cast<std::chrono::milliseconds>(now - last_rebuild_time).count()
                   < static_cast<int64_t>(context.gradus_hotset_window_ms)) {
            return;
        }
        last_rebuild_time = now;

        GradusHotSet* old_hotset = current_hotset.load(std::memory_order_acquire);

        // stage1: all samplers publish their samples and wait for each other
        auto samples = sampler.snapshot_and_decay(context.gradus_hotset_sample_decay_factor);
        auto* shared_state = gradus_hot_shared_state;
        shared_state->publish_samples_or_reuse(context.coordinator_id, old_hotset, samples,
                                               context.gradus_hotset_reuse_difference_rate);

        const auto samples_published_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, samples_published_epoch, while_waiting);
        if (shared_state->all_hosts_reused_samples()) {
            return;
        }

        struct HotCandidate {
            GradusHotKey key;
            uint64_t partition_id;
            uint64_t score;
            std::size_t owner;
            std::size_t slot;
        };

        struct HotSlotSnapshot {
            std::size_t owner;
            std::size_t slot;
            bool valid;
            uint16_t ownership;
            uint64_t value_offset;
        };

        // stage2: collect published samples and choose the deterministic hot-key set H
        auto candidates = [&shared_state, &partitioner, &context]() {
            std::unordered_map<GradusHotKey, std::pair<uint64_t, uint64_t>, GradusHotKeyHash> key_partitions;
            key_partitions.reserve(shared_state->hosts() * shared_state->capacity());
            for (std::size_t host = 0; host < shared_state->hosts(); ++host) {
                const GradusHotSample* buffer = shared_state->sample_buffer(host);
                const auto count = std::min(shared_state->sample_count(host), shared_state->capacity());
                for (std::size_t i = 0; i < count; ++i) {
                    const auto& sample = buffer[i];
                    auto [it, inserted] =
                        key_partitions.try_emplace(sample.key, std::make_pair(sample.partition_id, 0));
                    CHECK(inserted || it->second.first == sample.partition_id);
                    it->second.second += sample.counter;
                }
            }

            std::vector<HotCandidate> candidates;
            candidates.reserve(key_partitions.size());
            for (const auto& [key, partition_info] : key_partitions) {
                const auto owner = partitioner.master_coordinator(partition_info.first);
                CHECK(owner < shared_state->hosts());
                candidates.push_back(HotCandidate{key, partition_info.first, partition_info.second, owner, 0});
            }

            std::sort(candidates.begin(), candidates.end(), [](const auto& lhs, const auto& rhs) {
                if (lhs.score != rhs.score) {
                    return lhs.score > rhs.score;
                }
                return lhs.key < rhs.key;
            });
            if (candidates.size() > context.gradus_hotset_size) {
                candidates.resize(context.gradus_hotset_size);
            }

            std::array<std::size_t, GradusHotSharedState::MAX_HOSTS> next_slots{};
            for (auto& candidate : candidates) {
                candidate.slot = next_slots[candidate.owner]++;
                CHECK(candidate.slot < shared_state->capacity());
            }
            return candidates;
        }();

        // stage3: all samplers block workers before touching table metadata for the new hotset
        blocked_workers.store(0, std::memory_order_release);
        blocking.store(true, std::memory_order_release);
        while (blocked_workers.load(std::memory_order_acquire) < worker_num - 1) {
            while_waiting();
        }

        const auto workers_blocked_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, workers_blocked_epoch, while_waiting);

        auto make_hot_slot_snapshot_from_owner = [&](const HotCandidate& candidate) {
            CHECK(candidate.owner == context.coordinator_id);

            bool valid = false;
            uint16_t ownership = 0;
            uint64_t value_offset = 0;

            if (old_hotset != nullptr) {
                if (GradusHotEntry* old_entry = old_hotset->find(candidate.key); old_entry != nullptr) {
                    auto& old_metadata = old_entry->hot_metadata();
                    std::shared_lock latch(old_metadata);
                    valid = old_metadata.is_valid();
                    ownership = valid ? old_metadata.get_ownership() : 0;
                    if (valid && old_entry->value != nullptr) {
                        value_offset = cxl_pointer_to_offset(old_entry->value);
                    }
                    return HotSlotSnapshot{candidate.owner, candidate.slot, valid, ownership, value_offset};
                }
            }

            auto* table = db.find_table(candidate.key.table_id, candidate.partition_id);
            CHECK(table != nullptr);
            auto [meta, data] = table->search(candidate.key.key_buffer.data());
            if (meta == nullptr || data == nullptr) {
                return HotSlotSnapshot{candidate.owner, candidate.slot, false, 0, 0};
            }

            auto& lmeta = *static_cast<GradusMetadataLocal*>(meta);
            std::unique_lock lg(lmeta);
            if (lmeta.is_valid()) {
                valid = true;
                value_offset = cxl_pointer_to_offset(data);
                clflush(data, table->value_size());
            }
            for (auto i = 0u; i < context.coordinator_num; ++i) {
                if (lmeta.has_ownership(i)) {
                    ownership |= (1 << i);
                    lmeta.reset_ownership(i);
                }
                lmeta.set_shared();
            }
            return HotSlotSnapshot{candidate.owner, candidate.slot, valid, ownership, value_offset};
        };

        auto release_remote_cached_ownership = [&](const GradusHotKey& key, uint64_t partition_id) {
            auto* table = db.find_table(key.table_id, partition_id);
            CHECK(table != nullptr);
            auto [meta, data] = table->search(key.key_buffer.data());
            if (meta == nullptr) {
                return;
            }

            auto& rmeta = *static_cast<GradusMetadataRemote*>(meta);
            std::unique_lock latch(rmeta);
            if (!rmeta.is_valid()) {
                return;
            }

            const auto ownership = rmeta.get_ownership();
            if (ownership >= GradusMetadataRemote::Ownership::SHARED) {
                if (data != nullptr) {
                    clflush(data, table->value_size());
                }
                rmeta.set_ownership(GradusMetadataRemote::Ownership::NONE);
            }
        };

        // stage4: initialize the shared metadata/value-offset slots before any local hash table is built
        std::vector<HotSlotSnapshot> owned_slot_snapshots;
        owned_slot_snapshots.reserve(candidates.size());
        for (const auto& candidate : candidates) {
            if (candidate.owner == context.coordinator_id) {
                owned_slot_snapshots.push_back(make_hot_slot_snapshot_from_owner(candidate));
            } else {
                release_remote_cached_ownership(candidate.key, candidate.partition_id);
            }
        }
        for (const auto& slot : owned_slot_snapshots) {
            shared_state->publish_hot_slot(slot.owner, slot.slot, slot.valid, slot.ownership, slot.value_offset);
        }

        const auto hot_slots_initialized_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, hot_slots_initialized_epoch, while_waiting);

        // stage5: every coordinator constructs its own local hotset from the initialized shared slots
        auto* new_hotset = new GradusHotSet(context.gradus_hotset_size);
        for (const auto& candidate : candidates) {
            auto* metadata = shared_state->metadata_slot(candidate.owner, candidate.slot);
            void* value = nullptr;
            const auto value_offset = shared_state->hot_value_offset(candidate.owner, candidate.slot);
            if (value_offset != 0) {
                value = cxl_offset_to_pointer(value_offset);
            }
            if (!new_hotset->insert(candidate.key, GradusHotEntry(metadata, value))) {
                delete new_hotset;
                CHECK(false) << "failed to insert deterministic hot candidate";
            }
        }

        const auto hotset_populated_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, hotset_populated_epoch, while_waiting);

        // stage6: the initialized local hotset is published and workers are unblocked
        current_hotset.store(new_hotset, std::memory_order_release);
        if (old_hotset != nullptr) {
            delete old_hotset;
        }

        blocking.store(false, std::memory_order_release);
        return;
    }

    template <typename WaitCallback> void wait_if_rebuilding(std::size_t worker_id, WaitCallback&& while_waiting) {
        CHECK(worker_id < MAX_WORKERS);
        if (worker_id == 0 || !blocking.load(std::memory_order_acquire)) {
            return;
        }

        blocked_workers.fetch_add(1, std::memory_order_acq_rel);

        while (blocking.load(std::memory_order_acquire)) {
            while_waiting();
        }
    }

    GradusHotSet* hotset() const { return current_hotset.load(std::memory_order_acquire); }

  private:
    static constexpr std::size_t MAX_WORKERS = 256;

    std::size_t worker_num;
    GradusHotSampler sampler;
    std::chrono::steady_clock::time_point last_rebuild_time{};
    std::atomic<uint64_t> current_epoch{0};
    std::atomic<bool> blocking{false};
    std::atomic<std::size_t> blocked_workers{0};
    std::atomic<GradusHotSet*> current_hotset{nullptr};
    GradusHotSharedState* gradus_hot_shared_state = nullptr;
};

} // namespace star

namespace std {
template <> struct hash<star::GradusHotKey> {
    size_t operator()(const star::GradusHotKey& k) const { return star::GradusHotKeyHash{}(k); }
};
} // namespace std
