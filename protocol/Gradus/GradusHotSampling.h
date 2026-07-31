#pragma once

#include "protocol/Gradus/GradusHotKey.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <unordered_map>
#include <utility>
#include <vector>

namespace star {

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
            const auto& counter = counters[row * width + bucket(key, row)];
            min_counter = std::min(min_counter, counter.load(std::memory_order_relaxed));
        }
        return min_counter;
    }

    void clear() {
        for (std::size_t i = 0; i < width * depth; ++i) {
            counters[i].store(0, std::memory_order_relaxed);
        }
    }

    void decay_by_shift(uint64_t shift) {
        CHECK_LT(shift, 64);
        if (shift == 0) {
            return;
        }
        for (std::size_t i = 0; i < width * depth; ++i) {
            auto current = counters[i].load(std::memory_order_relaxed);
            while (!counters[i].compare_exchange_weak(current, current >> shift, std::memory_order_relaxed,
                                                       std::memory_order_relaxed)) {
            }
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

    template <typename Callback> std::size_t drain_bounded(std::size_t max_items, Callback&& callback) {
        if (capacity == 0 || max_items == 0) {
            return 0;
        }

        std::vector<GradusHotSampleCandidate> drained;
        const auto end = tail.load(std::memory_order_acquire);
        const auto head_snapshot = head.load(std::memory_order_relaxed);
        const auto window = std::min<uint64_t>(end, capacity);
        const auto start = std::max<uint64_t>(head_snapshot, end - window);
        const auto bounded_end = std::min<uint64_t>(end, start + static_cast<uint64_t>(max_items));
        drained.reserve(static_cast<std::size_t>(bounded_end - start));
        uint64_t next_head = head_snapshot;

        for (uint64_t index = start; index < bounded_end; ++index) {
            auto& slot = entries[index % capacity];
            auto expected = make_state(index, SlotState::Full);
            if (!slot.state.compare_exchange_strong(expected, make_state(index, SlotState::Reading),
                                                    std::memory_order_acq_rel, std::memory_order_acquire)) {
                continue;
            }

            drained.push_back(slot.sample);
            slot.state.store(make_state(index, SlotState::Consumed), std::memory_order_release);
            next_head = index + 1;
        }

        head.store(next_head, std::memory_order_release);

        for (const auto& sample : drained) {
            callback(sample);
        }
        return drained.size();
    }

    template <typename Callback> void drain(Callback&& callback) {
        drain_bounded(capacity, std::forward<Callback>(callback));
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
    GradusHotSampler(GradusHotSample* sample_buffer, std::size_t capacity, std::size_t sketch_width, std::size_t sketch_depth)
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

    void clear() {
        entry_count = 0;
        positions.clear();
        sketch.clear();
    }

    void decay_by_shift(uint64_t shift) {
        CHECK_LT(shift, 64);
        if (shift == 0) {
            return;
        }
        for (std::size_t i = 0; i < entry_count; ++i) {
            entries[i].counter >>= shift;
        }
        sketch.decay_by_shift(shift);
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

} // namespace star
