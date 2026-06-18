#pragma once

#include "common/CXLMemory.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "common/parallel_hashmap/phmap.h"
#include "core/Partitioner.h"
#include "protocol/Gradus/GradusHelper.h"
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
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string_view>
#include <thread>
#include <tuple>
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

    [[nodiscard]] uint64_t load_tid() const { return tid_from_word(atomic_word.load(acquire)); }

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
    static constexpr uint64_t VALID_BIT = 1ULL << 25;
    static constexpr uint64_t LOCK_BIT = 1ULL << 24;
    static constexpr uint64_t LATCH_OFFSET = 16;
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
    GradusHotEntry(GradusHotMetadata* metadata, void* value) : metadata(metadata), value(value) {
        CHECK(metadata != nullptr);
    }
    GradusHotEntry(const GradusHotEntry& other) : metadata(other.metadata), value(other.value) {}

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
            counters[i].store(static_cast<uint64_t>(static_cast<double>(current) * factor), std::memory_order_relaxed);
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

struct GradusHotSampleCandidate {
    GradusHotKey key;
    uint64_t partition_id;

    GradusHotSampleCandidate() : key(), partition_id(0) {}
    GradusHotSampleCandidate(const GradusHotKey& key, uint64_t partition_id) : key(key), partition_id(partition_id) {}
};

class GradusHotSampleRingBuffer {
  private:
    enum class SlotState : uint64_t {
        Consumed = 0,
        Full = 1,
        Reading = 2,
        Writing = 3,
    };

    static constexpr uint64_t STATE_BITS = 2;
    static constexpr uint64_t STATE_MASK = (uint64_t{1} << STATE_BITS) - 1;

    struct Slot {
        GradusHotSampleCandidate sample;
        std::atomic<uint64_t> state;

        Slot() : sample(), state(make_state(0, SlotState::Consumed)) {}
        Slot(const Slot&) = delete;
        Slot& operator=(const Slot&) = delete;
    };

  public:
    explicit GradusHotSampleRingBuffer(std::size_t capacity) : capacity(capacity), entries(capacity) {}

    void push(const GradusHotKey& key, uint64_t partition_id) {
        if (capacity == 0) {
            return;
        }

        const auto index = tail.load(std::memory_order_relaxed);
        auto& slot = entries[index % capacity];
        auto observed = slot.state.load(std::memory_order_acquire);
        if (state_kind(observed) == SlotState::Reading) {
            return;
        }

        if (!slot.state.compare_exchange_strong(observed, make_state(index, SlotState::Writing),
                                                std::memory_order_acq_rel, std::memory_order_acquire)) {
            return;
        }

        slot.sample = GradusHotSampleCandidate(key, partition_id);
        slot.state.store(make_state(index, SlotState::Full), std::memory_order_release);
        tail.store(index + 1, std::memory_order_release);
    }

    template <typename Callback> void drain(Callback&& callback) {
        if (capacity == 0) {
            return;
        }

        std::vector<GradusHotSampleCandidate> drained;
        const auto end = tail.load(std::memory_order_acquire);
        const auto head_snapshot = head.load(std::memory_order_relaxed);
        const auto window = std::min<uint64_t>(end, capacity);
        const auto start = std::max<uint64_t>(head_snapshot, end - window);
        drained.reserve(static_cast<std::size_t>(end - start));

        for (uint64_t index = start; index < end; ++index) {
            auto& slot = entries[index % capacity];
            auto expected = make_state(index, SlotState::Full);
            if (!slot.state.compare_exchange_strong(expected, make_state(index, SlotState::Reading),
                                                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                continue;
            }

            drained.push_back(slot.sample);
            slot.state.store(make_state(index, SlotState::Consumed), std::memory_order_release);
        }

        head.store(end, std::memory_order_release);

        for (const auto& sample : drained) {
            callback(sample);
        }
    }

  private:
    static uint64_t make_state(uint64_t index, SlotState state) {
        return (index << STATE_BITS) | static_cast<uint64_t>(state);
    }

    static SlotState state_kind(uint64_t state) { return static_cast<SlotState>(state & STATE_MASK); }

  private:
    const std::size_t capacity;
    std::vector<Slot> entries;
    std::atomic<uint64_t> head{0};
    std::atomic<uint64_t> tail{0};
};

class GradusHotSampler {
  public:
    GradusHotSampler(GradusHotSample* sample_buffer, std::size_t capacity, std::size_t sketch_width,
                     std::size_t sketch_depth)
        : capacity(capacity), sketch(sketch_width, sketch_depth), entries(sample_buffer) {
        CHECK(capacity == 0 || entries != nullptr);
    }

    uint64_t record_sample(const GradusHotKey& key, uint64_t partition_id) {
        const auto counter = sketch.record(key);

        if (capacity == 0) {
            return counter;
        }

        auto position_it = positions.find(key);
        if (position_it != positions.end()) {
            entries[position_it->second] = GradusHotSample(key, partition_id, counter);
            sift_down(position_it->second);
            return counter;
        }

        if (entry_count < capacity) {
            entries[entry_count] = GradusHotSample(key, partition_id, counter);
            positions[key] = entry_count;
            sift_up(entry_count);
            ++entry_count;
            return counter;
        }

        if (counter <= entries[0].counter) {
            return counter;
        }

        positions.erase(entries[0].key);
        entries[0] = GradusHotSample(key, partition_id, counter);
        positions[key] = 0;
        sift_down(0);
        return counter;
    }

    [[nodiscard]] std::size_t size() const { return entry_count; }

    [[nodiscard]] const GradusHotSample* samples() const { return entries; }

    void decay(double factor) {
        CHECK(factor >= 0 && factor <= 1);
        if (factor == 0) {
            entry_count = 0;
            positions.clear();
            sketch.clear();
            return;
        }
        for (std::size_t i = 0; i < entry_count; ++i) {
            entries[i].counter = static_cast<uint64_t>(static_cast<double>(entries[i].counter) * factor);
        }
        sketch.decay(factor);
    }

  private:
    static bool less_than(const GradusHotSample& lhs, const GradusHotSample& rhs) { return lhs.counter < rhs.counter; }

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

            if (left < entry_count && less_than(entries[left], entries[smallest])) {
                smallest = left;
            }
            if (right < entry_count && less_than(entries[right], entries[smallest])) {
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
    GradusHotSample* entries = nullptr;
    std::size_t entry_count{0};
    std::unordered_map<GradusHotKey, std::size_t, GradusHotKeyHash> positions;
};

class GradusHotSet {
  public:
    explicit GradusHotSet(const std::size_t capacity_hint) : max_size_(capacity_hint) {
        if (capacity_hint > 0) {
            entries.reserve(capacity_hint);
        }
    }

    GradusHotEntry* find(const GradusHotKey& key) {
        auto it = entries.find(key);
        if (it == entries.end()) {
            return nullptr;
        }
        return &it->second;
    }

    bool insert(const GradusHotKey& key, const GradusHotEntry& entry) {
        if (max_size_ == 0 || entries.size() >= max_size_) {
            return false;
        }
        auto [_, inserted] = entries.emplace(key, entry);
        if (!inserted) {
            return false;
        }
        return true;
    }

    [[nodiscard]] std::size_t size() const { return entries.size(); }

  private:
    phmap::flat_hash_map<GradusHotKey, GradusHotEntry, GradusHotKeyHash> entries;
    std::size_t max_size_{0};
};

struct GradusHotCandidate {
    static constexpr std::size_t UNASSIGNED_SLOT = static_cast<std::size_t>(-1);

    GradusHotKey key;
    uint64_t partition_id;
    uint64_t score;
    std::size_t owner;
    std::size_t slot;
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

    GradusHotSample* sample_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = sample_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotSample*>(cxl_offset_to_pointer(offset));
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
        GradusHelper::clwb_no_fence(metadata, sizeof(*metadata));

        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        *value_offset_ptr = valid ? value_offset : 0;
        GradusHelper::clwb_no_fence(value_offset_ptr, sizeof(*value_offset_ptr));
    }

    uint64_t hot_value_offset(std::size_t host_id, std::size_t slot) const {
        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        GradusHelper::clflush(value_offset_ptr, sizeof(*value_offset_ptr));
        return *value_offset_ptr;
    }

    void publish_sample_buffer(std::size_t host_id, std::size_t count) {
        CHECK(host_id < host_num);
        CHECK(count <= sample_capacity);
        auto* buffer = sample_buffer(host_id);
        GradusHelper::clwb_no_fence(buffer, sizeof(GradusHotSample) * count);
        sample_counts[host_id].store(count, std::memory_order_release);
        GradusHelper::clwb_no_fence(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        sample_reuses[host_id].store(false, std::memory_order_release);
        GradusHelper::clwb_no_fence(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
        GradusHelper::sfence();
    }

    bool publish_samples_or_reuse(std::size_t host_id, GradusHotSet* hotset, const GradusHotSample* samples,
                                  std::size_t count, double reuse_difference_rate) {
        CHECK(host_id < host_num);
        CHECK(count <= sample_capacity);
        CHECK(samples == sample_buffer(host_id));
        const bool can_reuse = samples_are_close_to_hotset(host_id, hotset, samples, count, reuse_difference_rate);
        publish_sample_buffer(host_id, count);
        if (can_reuse) {
            sample_reuses[host_id].store(true, std::memory_order_release);
            GradusHelper::clwb(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
        }
        return can_reuse;
    }

    std::size_t sample_count(std::size_t host_id) const {
        CHECK(host_id < host_num);
        GradusHelper::clflush(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        return sample_counts[host_id].load(std::memory_order_acquire);
    }

    bool all_hosts_reused_samples() const {
        for (std::size_t host = 0; host < host_num; ++host) {
            GradusHelper::clflush(&sample_reuses[host], sizeof(sample_reuses[host]));
            if (!sample_reuses[host].load(std::memory_order_acquire)) {
                return false;
            }
        }
        return true;
    }

    template <typename Callback> void barrier(std::size_t host_id, uint64_t epoch, Callback&& while_waiting) {
        CHECK(host_id < host_num);
        barrier_epochs[host_id].store(epoch, std::memory_order_release);
        GradusHelper::clwb_no_fence(&barrier_epochs[host_id], sizeof(barrier_epochs[host_id]));
        GradusHelper::sfence();
        bool done = false;
        while (!done) {
            done = true;
            for (std::size_t i = 0; i < host_num; ++i) {
                GradusHelper::clflush(&barrier_epochs[i], sizeof(barrier_epochs[i]));
                if (barrier_epochs[i].load(std::memory_order_acquire) < epoch) {
                    done = false;
                    break;
                }
            }
            if (!done) {
                while_waiting();
            }
        }
        return;
    }

    std::size_t hosts() const { return host_num; }

    std::size_t capacity() const { return sample_capacity; }

  private:
    void set_sample_buffer(std::size_t host_id, GradusHotSample* samples) {
        CHECK(host_id < host_num);
        sample_offsets[host_id].store(cxl_pointer_to_offset(samples), std::memory_order_release);
    }

    void set_metadata_buffer(std::size_t host_id, GradusHotMetadata* metadata) {
        CHECK(host_id < host_num);
        metadata_offsets[host_id].store(cxl_pointer_to_offset(metadata), std::memory_order_release);
    }

    void set_value_offset_buffer(std::size_t host_id, uint64_t* value_offsets) {
        CHECK(host_id < host_num);
        value_offset_offsets[host_id].store(cxl_pointer_to_offset(value_offsets), std::memory_order_release);
    }

    bool samples_are_close_to_hotset(std::size_t host_id, GradusHotSet* hotset, const GradusHotSample* samples,
                                     std::size_t count, double reuse_difference_rate) const {
        CHECK(host_id < host_num);
        if (reuse_difference_rate <= 0 || hotset == nullptr) {
            return false;
        }

        const auto sample_count = std::min(count, sample_capacity);
        if (sample_count == 0) {
            return true;
        }

        std::size_t hotset_hits = 0;
        for (std::size_t i = 0; i < sample_count; ++i) {
            if (hotset->find(samples[i].key) != nullptr) {
                ++hotset_hits;
            }
        }

        return static_cast<double>(hotset_hits) / static_cast<double>(sample_count) >= (1 - reuse_difference_rate);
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
    GradusHotRuntime(std::size_t worker_num, std::size_t sample_capacity, std::size_t sketch_width,
                     std::size_t sketch_depth, std::size_t sample_ring_capacity,
                     GradusHotSharedState* gradus_hot_shared_state, std::size_t host_id)
        : worker_num(worker_num),
          sampler(sample_buffer_for(gradus_hot_shared_state, host_id), sample_capacity, sketch_width, sketch_depth),
          last_rebuild_time(std::chrono::steady_clock::now()), gradus_hot_shared_state(gradus_hot_shared_state) {
        CHECK(worker_num <= MAX_WORKERS);
        sample_rings.reserve(worker_num);
        for (std::size_t i = 0; i < worker_num; ++i) {
            sample_rings.emplace_back(std::make_unique<GradusHotSampleRingBuffer>(sample_ring_capacity));
        }
    }

    void enqueue_sample(std::size_t worker_id, const GradusHotKey& key, uint64_t partition_id) {
        CHECK(worker_id < sample_rings.size());
        sample_rings[worker_id]->push(key, partition_id);
    }

    template <typename ContextType, typename DatabaseType, typename PartitionerType>
    void maybe_rebuild_hotset(const ContextType& context, const DatabaseType& db, const PartitionerType& partitioner) {
        if (gradus_hot_shared_state == nullptr || context.gradus_hotset_window_ms == 0
            || context.gradus_hotset_size == 0) {
            return;
        }
        drain_worker_sample_buffers();

        const auto now = std::chrono::steady_clock::now();
        if (last_rebuild_time.time_since_epoch().count() != 0
            && std::chrono::duration_cast<std::chrono::milliseconds>(now - last_rebuild_time).count()
                   < static_cast<int64_t>(context.gradus_hotset_window_ms)) {
            return;
        }
        last_rebuild_time = now;

        auto* shared_state = gradus_hot_shared_state;
        auto busy_wait = [] { __builtin_ia32_pause(); };
        auto drain_while_waiting = [this] {
            drain_worker_sample_buffers();
            __builtin_ia32_pause();
        };

        const auto rebuild_enter_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, rebuild_enter_epoch, drain_while_waiting);
        drain_worker_sample_buffers();

        GradusHotSet* old_hotset = current_hotset.load(std::memory_order_acquire);

        // stage1: all samplers publish their samples and wait for each other
        shared_state->publish_samples_or_reuse(context.coordinator_id, old_hotset, sampler.samples(), sampler.size(),
                                               context.gradus_hotset_reuse_difference_rate);

        const auto samples_published_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, samples_published_epoch, busy_wait);
        if (shared_state->all_hosts_reused_samples()) {
            sampler.decay(context.gradus_hotset_sample_decay_factor);
            return;
        }

        struct HotSlotSnapshot {
            std::size_t owner;
            std::size_t slot;
            bool valid;
            uint16_t ownership;
            uint64_t value_offset;
        };

        // stage2: collect published samples and choose the deterministic hot-key set H
        auto [candidates, inserted_candidates, insert_only] = [&shared_state, &partitioner, &context, old_hotset,
                                                               this]() {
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

            const auto hotset_capacity =
                std::min(context.gradus_hotset_size, shared_state->hosts() * shared_state->capacity());

            std::vector<GradusHotCandidate> sampled_candidates;
            sampled_candidates.reserve(key_partitions.size());
            for (const auto& [key, partition_info] : key_partitions) {
                const auto owner = partitioner.master_coordinator(partition_info.first);
                CHECK(owner < shared_state->hosts());
                sampled_candidates.push_back(GradusHotCandidate{key, partition_info.first, partition_info.second, owner,
                                                                GradusHotCandidate::UNASSIGNED_SLOT});
            }

            std::sort(sampled_candidates.begin(), sampled_candidates.end(), [](const auto& lhs, const auto& rhs) {
                if (lhs.score != rhs.score) {
                    return lhs.score > rhs.score;
                }
                return lhs.key < rhs.key;
            });
            if (sampled_candidates.size() > hotset_capacity) {
                sampled_candidates.resize(hotset_capacity);
            }

            std::unordered_map<GradusHotKey, std::size_t, GradusHotKeyHash> sampled_positions;
            sampled_positions.reserve(sampled_candidates.size());
            for (std::size_t i = 0; i < sampled_candidates.size(); ++i) {
                sampled_positions.emplace(sampled_candidates[i].key, i);
            }

            std::unordered_map<GradusHotKey, std::size_t, GradusHotKeyHash> cached_positions;
            cached_positions.reserve(cached_hot_candidates.size());
            std::array<std::size_t, GradusHotSharedState::MAX_HOSTS> next_slot_by_owner{};
            for (std::size_t i = 0; i < cached_hot_candidates.size(); ++i) {
                const auto& candidate = cached_hot_candidates[i];
                CHECK(candidate.owner < shared_state->hosts());
                CHECK(candidate.slot < shared_state->capacity());
                cached_positions.emplace(candidate.key, i);
                next_slot_by_owner[candidate.owner] = std::max(next_slot_by_owner[candidate.owner], candidate.slot + 1);
            }

            std::vector<GradusHotCandidate> retained_candidates;
            std::vector<GradusHotCandidate> inserted_candidates;
            retained_candidates.reserve(sampled_candidates.size());
            inserted_candidates.reserve(sampled_candidates.size());
            for (const auto& sampled_candidate : sampled_candidates) {
                auto cached_it = cached_positions.find(sampled_candidate.key);
                if (cached_it == cached_positions.end()) {
                    inserted_candidates.push_back(sampled_candidate);
                    continue;
                }

                auto retained_candidate = cached_hot_candidates[cached_it->second];
                CHECK(retained_candidate.owner == sampled_candidate.owner);
                retained_candidate.partition_id = sampled_candidate.partition_id;
                retained_candidate.score = sampled_candidate.score;
                retained_candidates.push_back(retained_candidate);
            }

            std::vector<GradusHotCandidate> removed_candidates;
            removed_candidates.reserve(cached_hot_candidates.size());
            for (const auto& cached_candidate : cached_hot_candidates) {
                if (sampled_positions.find(cached_candidate.key) == sampled_positions.end()) {
                    removed_candidates.push_back(cached_candidate);
                }
            }
            std::sort(removed_candidates.begin(), removed_candidates.end(), [](const auto& lhs, const auto& rhs) {
                if (lhs.owner != rhs.owner) {
                    return lhs.owner < rhs.owner;
                }
                return lhs.slot < rhs.slot;
            });

            const auto union_size = retained_candidates.size() + inserted_candidates.size() + removed_candidates.size();
            bool insert_only = (old_hotset != nullptr) && (union_size < hotset_capacity);
            for (std::size_t owner = 0; owner < shared_state->hosts(); ++owner) {
                std::size_t inserted_count = 0;
                for (const auto& candidate : inserted_candidates) {
                    if (candidate.owner == owner) {
                        ++inserted_count;
                    }
                }
                if (next_slot_by_owner[owner] + inserted_count > shared_state->capacity()) {
                    insert_only = false;
                }
            }

            if (insert_only) {
                for (auto& candidate : inserted_candidates) {
                    CHECK(candidate.slot == GradusHotCandidate::UNASSIGNED_SLOT);
                    candidate.slot = next_slot_by_owner[candidate.owner]++;
                    CHECK(candidate.slot < shared_state->capacity());
                }

                std::vector<GradusHotCandidate> candidates = cached_hot_candidates;
                candidates.reserve(union_size);
                candidates.insert(candidates.end(), inserted_candidates.begin(), inserted_candidates.end());
                return std::make_tuple(std::move(candidates), std::move(inserted_candidates), true);
            }

            std::array<std::vector<GradusHotCandidate>, GradusHotSharedState::MAX_HOSTS> removed_by_owner;
            for (const auto& candidate : removed_candidates) {
                removed_by_owner[candidate.owner].push_back(candidate);
            }
            std::array<std::size_t, GradusHotSharedState::MAX_HOSTS> recycled_position_by_owner{};

            std::vector<GradusHotCandidate> candidates;
            candidates.reserve(hotset_capacity);
            candidates.insert(candidates.end(), retained_candidates.begin(), retained_candidates.end());
            for (auto& candidate : inserted_candidates) {
                CHECK(candidate.slot == GradusHotCandidate::UNASSIGNED_SLOT);
                auto& removed_for_owner = removed_by_owner[candidate.owner];
                auto& recycled_position = recycled_position_by_owner[candidate.owner];
                if (recycled_position < removed_for_owner.size()) {
                    candidate.slot = removed_for_owner[recycled_position++].slot;
                } else {
                    candidate.slot = next_slot_by_owner[candidate.owner]++;
                }
                CHECK(candidate.slot < shared_state->capacity());
                candidates.push_back(candidate);
            }

            for (std::size_t owner = 0; owner < shared_state->hosts() && candidates.size() < hotset_capacity; ++owner) {
                const auto& removed_for_owner = removed_by_owner[owner];
                for (std::size_t i = recycled_position_by_owner[owner];
                     i < removed_for_owner.size() && candidates.size() < hotset_capacity; ++i) {
                    candidates.push_back(removed_for_owner[i]);
                }
            }

            return std::make_tuple(std::move(candidates), std::move(inserted_candidates), false);
        }();

        // stage3: all samplers block workers before touching table metadata for the new hotset
        blocked_workers.store(0, std::memory_order_release);
        blocking.store(true, std::memory_order_release);
        while (blocked_workers.load(std::memory_order_acquire) < worker_num) {
            busy_wait();
        }

        const auto workers_blocked_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, workers_blocked_epoch, busy_wait);
        sampler.decay(context.gradus_hotset_sample_decay_factor);

        auto make_hot_slot_snapshot_from_owner = [&](const GradusHotCandidate& candidate) {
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
                GradusHelper::clwb(data, table->value_size());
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
                    GradusHelper::clwb(data, table->value_size());
                }
                rmeta.set_ownership(GradusMetadataRemote::Ownership::NONE);
            }
        };

        // stage4: initialize the shared metadata/value-offset slots before any local hash table is built
        std::vector<HotSlotSnapshot> owned_slot_snapshots;
        owned_slot_snapshots.reserve(inserted_candidates.size());
        for (const auto& candidate : inserted_candidates) {
            if (candidate.owner == context.coordinator_id) {
                owned_slot_snapshots.push_back(make_hot_slot_snapshot_from_owner(candidate));
            } else {
                release_remote_cached_ownership(candidate.key, candidate.partition_id);
            }
        }
        for (const auto& slot : owned_slot_snapshots) {
            shared_state->publish_hot_slot(slot.owner, slot.slot, slot.valid, slot.ownership, slot.value_offset);
        }
        GradusHelper::sfence();

        const auto hot_slots_initialized_epoch = current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1;
        shared_state->barrier(context.coordinator_id, hot_slots_initialized_epoch, busy_wait);

        // stage5: every coordinator constructs its own local hotset from the initialized shared slots
        GradusHotSet* new_hotset = nullptr;
        if (insert_only) {
            CHECK(old_hotset != nullptr);
            new_hotset = old_hotset;
        } else {
            new_hotset = new GradusHotSet(context.gradus_hotset_size);
        }

        const auto insert_shared_slot = [&](GradusHotSet* hotset, const GradusHotCandidate& candidate) {
            auto* metadata = shared_state->metadata_slot(candidate.owner, candidate.slot);
            const auto value_offset = shared_state->hot_value_offset(candidate.owner, candidate.slot);
            void* value = value_offset != 0 ? cxl_offset_to_pointer(value_offset) : nullptr;
            return hotset->insert(candidate.key, GradusHotEntry(metadata, value));
        };

        if (insert_only) {
            for (const auto& candidate : inserted_candidates) {
                if (!insert_shared_slot(new_hotset, candidate)) {
                    CHECK(false) << "failed to insert new hot candidate into existing hotset";
                }
            }
        } else {
            for (const auto& candidate : candidates) {
                if (old_hotset != nullptr) {
                    if (auto* old_entry = old_hotset->find(candidate.key); old_entry != nullptr) {
                        if (!new_hotset->insert(candidate.key, *old_entry)) {
                            delete new_hotset;
                            CHECK(false) << "failed to insert reused hot candidate";
                        }
                        continue;
                    }
                }

                if (!insert_shared_slot(new_hotset, candidate)) {
                    delete new_hotset;
                    CHECK(false) << "failed to insert deterministic hot candidate";
                }
            }
        }
        
        // stage6: the initialized local hotset is published and workers are unblocked
        current_hotset.store(new_hotset, std::memory_order_release);
        blocking.store(false, std::memory_order_release);
        if (old_hotset != nullptr && old_hotset != new_hotset) {
            delete old_hotset;
        }
        cached_hot_candidates = std::move(candidates);
        return;
    }

    template <typename WaitCallback> void wait_if_rebuilding(std::size_t worker_id, WaitCallback&& while_waiting) {
        CHECK(worker_id < MAX_WORKERS);
        if (!blocking.load(std::memory_order_acquire)) {
            return;
        }

        blocked_workers.fetch_add(1, std::memory_order_acq_rel);

        while (blocking.load(std::memory_order_acquire)) {
            while_waiting();
        }
    }

    GradusHotSet* hotset() const { return current_hotset.load(std::memory_order_acquire); }

    void shutdown_rebuild_thread(std::size_t coordinator_id) {
        if (gradus_hot_shared_state == nullptr) {
            return;
        }
        gradus_hot_shared_state->barrier(coordinator_id, std::numeric_limits<uint64_t>::max(),
                                         [] { __builtin_ia32_pause(); });
    }

  private:
    static constexpr std::size_t MAX_WORKERS = 256;

    void record_sample(const GradusHotKey& key, uint64_t partition_id) { sampler.record_sample(key, partition_id); }

    void drain_worker_sample_buffers() {
        for (auto& ring : sample_rings) {
            ring->drain([this](const GradusHotSampleCandidate& sample) {
                this->record_sample(sample.key, sample.partition_id);
            });
        }
    }

    static GradusHotSample* sample_buffer_for(GradusHotSharedState* gradus_hot_shared_state, std::size_t host_id) {
        CHECK(gradus_hot_shared_state != nullptr);
        return gradus_hot_shared_state->sample_buffer(host_id);
    }

    std::size_t worker_num;
    GradusHotSampler sampler;
    std::vector<std::unique_ptr<GradusHotSampleRingBuffer>> sample_rings;
    std::chrono::steady_clock::time_point last_rebuild_time{};
    std::atomic<uint64_t> current_epoch{0};
    std::atomic<bool> blocking{false};
    std::atomic<std::size_t> blocked_workers{0};
    std::atomic<GradusHotSet*> current_hotset{nullptr};
    GradusHotSharedState* gradus_hot_shared_state = nullptr;
    std::vector<GradusHotCandidate> cached_hot_candidates;
};

class GradusHotRebuildThread {
  public:
    template <typename DatabaseType, typename ContextType>
    GradusHotRebuildThread(std::size_t coordinator_id, DatabaseType& db, ContextType& context) {
        const auto thread_id = context.worker_num + context.io_thread_num + 1;
        const auto coordinator_num = context.coordinator_num;
        auto partitioner = std::shared_ptr<Partitioner>(
            PartitionerFactory::create_partitioner(context.partitioner, coordinator_id, context.coordinator_num)
                .release());
        run_loop = [this, &db, &context, partitioner, thread_id, coordinator_num, coordinator_id] {
            init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 2, thread_id, coordinator_num,
                                           coordinator_id);
            LOG(INFO) << "Gradus hotset rebuild thread starts.";

            while (!stop_requested.load(std::memory_order_acquire)) {
                auto* runtime = context.gradus_hot_runtime;
                if (runtime != nullptr && !partitioner->is_backup()) {
                    runtime->maybe_rebuild_hotset(context, db, *partitioner);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            if (auto* runtime = context.gradus_hot_runtime; runtime != nullptr) {
                runtime->shutdown_rebuild_thread(coordinator_id);
            }

            LOG(INFO) << "Gradus hotset rebuild thread exits.";
        };
    }

    GradusHotRebuildThread(const GradusHotRebuildThread&) = delete;
    GradusHotRebuildThread& operator=(const GradusHotRebuildThread&) = delete;

    ~GradusHotRebuildThread() {
        stop();
        join();
    }

    void start() {
        CHECK(run_loop != nullptr);
        CHECK(!thread.joinable());
        stop_requested.store(false, std::memory_order_release);
        thread = std::thread(run_loop);
    }

    void stop() { stop_requested.store(true, std::memory_order_release); }

    void join() {
        if (thread.joinable()) {
            thread.join();
        }
    }

    std::thread& native_thread() { return thread; }

  private:
    std::atomic<bool> stop_requested{false};
    std::thread thread;
    std::function<void()> run_loop;
};

} // namespace star

namespace std {
template <> struct hash<star::GradusHotKey> {
    size_t operator()(const star::GradusHotKey& k) const { return star::GradusHotKeyHash{}(k); }
};
} // namespace std
