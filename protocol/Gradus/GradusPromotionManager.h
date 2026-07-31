#pragma once

#include "protocol/Gradus/GradusHotSampling.h"
#include "protocol/Gradus/GradusPromotionTypes.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

namespace star {

struct GradusPromotionConfig {
    std::size_t host_id{0};
    std::size_t local_memory_bytes{0};
    std::size_t max_slots{0};
    std::size_t local_sketch_width{2048};
    std::size_t local_sketch_depth{4};
    std::size_t remote_sketch_width{2048};
    std::size_t remote_sketch_depth{4};
    std::size_t sketch_decay_interval_ms{1000};
    uint64_t sketch_decay_shift{1};
    std::size_t clock_scan_limit{1024};
};

using GradusPromotionValueSizes = std::array<std::size_t, GradusHotKey::TABLE_ID_LIMIT>;

struct GradusPromotionStatsSnapshot {
    uint64_t promotion_count{0};
    uint64_t promoted_bytes{0};
    uint64_t demotion_count{0};
    uint64_t demoted_bytes{0};
};

class GradusPromotionStats {
  public:
    GradusPromotionStatsSnapshot snapshot() const {
        return GradusPromotionStatsSnapshot{
            promotion_count.load(std::memory_order_relaxed),
            promoted_bytes.load(std::memory_order_relaxed),
            demotion_count.load(std::memory_order_relaxed),
            demoted_bytes.load(std::memory_order_relaxed),
        };
    }

  private:
    template <typename MetadataLocal> friend class GradusPromotionManager;

    std::atomic_uint64_t promotion_count{0};
    std::atomic_uint64_t promoted_bytes{0};
    std::atomic_uint64_t demotion_count{0};
    std::atomic_uint64_t demoted_bytes{0};
};

template <typename MetadataLocal> class GradusPromotionManager {
  public:
    using Clock = std::chrono::steady_clock;
    using Slot = GradusPromotionSlot<MetadataLocal>;
    using SlotState = GradusPromotionSlotState;

    GradusPromotionManager(const GradusPromotionConfig& config, const GradusPromotionValueSizes& value_sizes)
        : config(config), local_sketch(config.local_sketch_width, config.local_sketch_depth),
          remote_sketch(config.remote_sketch_width, config.remote_sketch_depth), slots(config.max_slots),
          slot_states(std::make_unique<std::atomic<SlotState>[]>(config.max_slots)), value_sizes(value_sizes) {
        CHECK(config.host_id < 16);
        CHECK_LT(config.sketch_decay_shift, 64);
        CHECK(config.clock_scan_limit > 0);
        CHECK(config.local_memory_bytes == 0 || config.max_slots > 0);

        for (std::size_t i = 0; i < slots.size(); ++i) {
            slot_states[i].store(SlotState::FREE, std::memory_order_relaxed);
        }
    }

    bool enabled() const { return config.local_memory_bytes > 0 && !slots.empty(); }

    uint64_t record_local_sample(const GradusHotKey& key, Clock::time_point now = Clock::now()) {
        maybe_decay_sketches(now);
        return local_sketch.record(key);
    }

    uint64_t local_frequency(const GradusHotKey& key) const { return local_sketch.estimate(key); }

    void record_remote_access(const GradusHotKey& key, Clock::time_point now = Clock::now()) {
        maybe_decay_sketches(now);
        remote_sketch.record(key);
    }

    bool remotely_cold(const GradusHotKey& key, Clock::time_point now = Clock::now()) {
        maybe_decay_sketches(now);
        return remote_sketch.estimate(key) == 0;
    }

    bool try_promote(MetadataLocal& metadata, void* cxl_value, const GradusHotKey& key, bool in_hotset) {
        if (!enabled() || cxl_value == nullptr || in_hotset) {
            return false;
        }
        const auto value_size = table_value_size(key.table_id);
        if (value_size > config.local_memory_bytes) {
            return false;
        }
        const auto candidate_frequency = local_sketch.estimate(key);
        if (candidate_frequency == 0 || !remotely_cold(key)) {
            return false;
        }

        std::unique_ptr<void, decltype(&std::free)> local_value(std::malloc(value_size), &std::free);
        if (local_value == nullptr) {
            return false;
        }

        std::unique_lock candidate_latch(metadata, std::try_to_lock);
        if (!candidate_latch.owns_lock() || !eligible_locked(metadata) || !remotely_cold(key)) {
            return false;
        }

        std::vector<ClaimedVictim> victims;
        victims.reserve(std::min(config.clock_scan_limit, slots.size()));
        std::size_t victim_bytes = 0;
        std::size_t candidate_slot = INVALID_SLOT;
        bool budget_reserved = false;
        const auto scan_limit = std::min(config.clock_scan_limit, slots.size());

        for (std::size_t scanned = 0; scanned < scan_limit; ++scanned) {
            const auto slot_id = next_clock_slot();
            auto state = slot_states[slot_id].load(std::memory_order_acquire);
            if (state == SlotState::FREE && candidate_slot == INVALID_SLOT) {
                if (slot_states[slot_id].compare_exchange_strong(
                        state, SlotState::CHECKED_OUT, std::memory_order_acq_rel, std::memory_order_acquire)) {
                    candidate_slot = slot_id;
                }
            } else if (state == SlotState::OCCUPIED) {
                claim_clock_slot(slot_id, candidate_frequency, value_size, candidate_slot, victim_bytes, victims);
            }

            if ((candidate_slot != INVALID_SLOT || !victims.empty()) && try_transfer_budget(victim_bytes, value_size)) {
                budget_reserved = true;
                break;
            }
        }

        if (!budget_reserved) {
            rollback_claims(candidate_slot, victims);
            return false;
        }

        if (candidate_slot == INVALID_SLOT) {
            CHECK(!victims.empty());
            candidate_slot = victims.front().slot_id;
        }
        demote_claimed_victims(candidate_slot, victims);

        std::memcpy(local_value.get(), cxl_value, value_size);
        slots[candidate_slot] = Slot{&metadata, cxl_value, key};
        metadata.publish_local_ptr(local_value.release(), static_cast<uint32_t>(candidate_slot));
        slot_states[candidate_slot].store(SlotState::OCCUPIED, std::memory_order_release);
        stats.promotion_count.fetch_add(1, std::memory_order_relaxed);
        stats.promoted_bytes.fetch_add(value_size, std::memory_order_relaxed);
        return true;
    }

    bool demote_for_publication(MetadataLocal& metadata) {
        void* local_value = metadata.get_local_ptr();
        if (local_value == nullptr) {
            return false;
        }
        CHECK(!metadata.is_row_locked());
        CHECK(metadata.is_promotion_registered());
        const auto slot_id = static_cast<std::size_t>(metadata.get_promotion_slot());
        CHECK(slot_id < slots.size());
        auto& slot = slots[slot_id];
        CHECK(slot.metadata == &metadata);
        const auto value_size = table_value_size(slot.key.table_id);
        if (metadata.is_dirty()) {
            std::memcpy(slot.cxl_value, local_value, value_size);
        }
        CHECK(metadata.clear_local_ptr() == local_value);
        subtract_local_bytes(value_size);
        std::free(local_value);
        record_demotion(value_size);
        return true;
    }

    void detach_for_delete(MetadataLocal& metadata) {
        if (!metadata.is_promotion_registered()) {
            CHECK(metadata.get_local_ptr() == nullptr);
            return;
        }

        const auto slot_id = static_cast<std::size_t>(metadata.get_promotion_slot());
        CHECK(slot_id < slots.size());
        claim_registered_slot(slot_id);
        auto& slot = slots[slot_id];
        CHECK(slot.metadata == &metadata);
        if (void* local_value = metadata.get_local_ptr(); local_value != nullptr) {
            const auto value_size = table_value_size(slot.key.table_id);
            CHECK(metadata.clear_local_ptr() == local_value);
            subtract_local_bytes(value_size);
            std::free(local_value);
            record_demotion(value_size);
        }
        metadata.clear_promotion_slot(static_cast<uint32_t>(slot_id));
        slot.clear();
        slot_states[slot_id].store(SlotState::FREE, std::memory_order_release);
    }

    void shutdown() {
        for (std::size_t slot_id = 0; slot_id < slots.size(); ++slot_id) {
            auto expected = SlotState::OCCUPIED;
            if (!slot_states[slot_id].compare_exchange_strong(expected, SlotState::EVICTING, std::memory_order_acq_rel,
                                                              std::memory_order_acquire)) {
                CHECK(expected == SlotState::FREE);
                continue;
            }
            auto& slot = slots[slot_id];
            CHECK(slot.metadata != nullptr);
            std::unique_lock latch(*slot.metadata);
            CHECK(slot.metadata->get_promotion_slot() == slot_id)
                << " slot_id=" << slot_id << " metadata_slot=" << slot.metadata->get_promotion_slot()
                << " local_ptr=" << slot.metadata->get_local_ptr() << " valid=" << slot.metadata->is_valid();
            demote_for_publication(*slot.metadata);
            slot.metadata->clear_promotion_slot(static_cast<uint32_t>(slot_id));
            slot.clear();
            slot_states[slot_id].store(SlotState::FREE, std::memory_order_release);
        }
    }

    GradusPromotionStatsSnapshot stats_snapshot() const { return stats.snapshot(); }

    std::size_t resident_bytes() const { return current_local_bytes.load(std::memory_order_acquire); }

    std::size_t occupied_slots() const {
        std::size_t result = 0;
        for (std::size_t i = 0; i < slots.size(); ++i) {
            result += slot_states[i].load(std::memory_order_acquire) == SlotState::OCCUPIED;
        }
        return result;
    }

    SlotState slot_state(std::size_t slot_id) const {
        CHECK(slot_id < slots.size());
        return slot_states[slot_id].load(std::memory_order_acquire);
    }

  private:
    static constexpr std::size_t INVALID_SLOT = std::numeric_limits<std::size_t>::max();

    struct ClaimedVictim {
        std::size_t slot_id;
        std::size_t value_size;
        std::unique_lock<MetadataLocal> latch;

        ClaimedVictim(std::size_t slot_id, std::size_t value_size, std::unique_lock<MetadataLocal>&& latch)
            : slot_id(slot_id), value_size(value_size), latch(std::move(latch)) {}

        ClaimedVictim(ClaimedVictim&&) = default;
        ClaimedVictim& operator=(ClaimedVictim&&) = default;
        ClaimedVictim(const ClaimedVictim&) = delete;
        ClaimedVictim& operator=(const ClaimedVictim&) = delete;
    };

    bool eligible_locked(MetadataLocal& metadata) const {
        return metadata.is_valid() && !metadata.is_row_locked() && metadata.get_pending() == 0
               && metadata.get_local_ptr() == nullptr && !metadata.is_promotion_registered()
               && metadata.ownership_count() == 1 && metadata.has_ownership(config.host_id);
    }

    static bool density_greater(uint64_t candidate_frequency, std::size_t candidate_size, uint64_t victim_frequency,
                                std::size_t victim_size) {
        return static_cast<long double>(candidate_frequency) / static_cast<long double>(candidate_size)
               > static_cast<long double>(victim_frequency) / static_cast<long double>(victim_size);
    }

    void claim_clock_slot(std::size_t slot_id, uint64_t candidate_frequency, std::size_t candidate_size,
                          std::size_t& candidate_slot, std::size_t& victim_bytes, std::vector<ClaimedVictim>& victims) {
        auto expected = SlotState::OCCUPIED;
        if (!slot_states[slot_id].compare_exchange_strong(expected, SlotState::EVICTING, std::memory_order_acq_rel,
                                                          std::memory_order_acquire)) {
            return;
        }

        auto* metadata = slots[slot_id].metadata;
        CHECK(metadata != nullptr);

        std::unique_lock latch(*metadata, std::try_to_lock);
        if (!latch.owns_lock()) {
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }
        CHECK(metadata->get_promotion_slot() == slot_id);
        if (metadata->get_local_ptr() == nullptr) {
            metadata->clear_promotion_slot(static_cast<uint32_t>(slot_id));
            slots[slot_id].clear();
            reserve_or_free_slot(slot_id, candidate_slot);
            return;
        }
        if (metadata->clear_referenced()) {
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }
        if (!metadata->is_valid() || metadata->is_row_locked() || metadata->get_pending() != 0
            || metadata->ownership_count() != 1 || !metadata->has_ownership(config.host_id)) {
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }

        const auto value_size = table_value_size(slots[slot_id].key.table_id);
        if (!density_greater(candidate_frequency, candidate_size, local_sketch.estimate(slots[slot_id].key),
                             value_size)) {
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }
        victim_bytes += value_size;
        victims.emplace_back(slot_id, value_size, std::move(latch));
    }

    void reserve_or_free_slot(std::size_t slot_id, std::size_t& candidate_slot) {
        if (candidate_slot == INVALID_SLOT) {
            candidate_slot = slot_id;
            slot_states[slot_id].store(SlotState::CHECKED_OUT, std::memory_order_release);
        } else {
            slot_states[slot_id].store(SlotState::FREE, std::memory_order_release);
        }
    }

    bool try_transfer_budget(std::size_t victim_bytes, std::size_t candidate_size) {
        auto current = current_local_bytes.load(std::memory_order_acquire);
        while (true) {
            CHECK(current >= victim_bytes);
            const auto retained_bytes = current - victim_bytes;
            if (candidate_size > config.local_memory_bytes - retained_bytes) {
                return false;
            }
            const auto desired = retained_bytes + candidate_size;
            if (current_local_bytes.compare_exchange_weak(current, desired, std::memory_order_acq_rel,
                                                          std::memory_order_acquire)) {
                return true;
            }
        }
    }

    void rollback_claims(std::size_t candidate_slot, std::vector<ClaimedVictim>& victims) {
        for (auto& victim : victims) {
            slot_states[victim.slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            victim.latch.unlock();
        }
        if (candidate_slot != INVALID_SLOT) {
            slots[candidate_slot].clear();
            slot_states[candidate_slot].store(SlotState::FREE, std::memory_order_release);
        }
    }

    void demote_claimed_victims(std::size_t candidate_slot, std::vector<ClaimedVictim>& victims) {
        for (auto& victim : victims) {
            auto& slot = slots[victim.slot_id];
            void* local_value = slot.metadata->get_local_ptr();
            CHECK(local_value != nullptr);
            if (slot.metadata->is_dirty()) {
                std::memcpy(slot.cxl_value, local_value, victim.value_size);
            }
            CHECK(slot.metadata->clear_local_ptr() == local_value);
            slot.metadata->clear_promotion_slot(static_cast<uint32_t>(victim.slot_id));
            std::free(local_value);
            record_demotion(victim.value_size);
            slot.clear();
            slot_states[victim.slot_id].store(
                victim.slot_id == candidate_slot ? SlotState::CHECKED_OUT : SlotState::FREE, std::memory_order_release);
            victim.latch.unlock();
        }
    }

    void claim_registered_slot(std::size_t slot_id) {
        while (true) {
            auto expected = SlotState::OCCUPIED;
            if (slot_states[slot_id].compare_exchange_weak(expected, SlotState::EVICTING, std::memory_order_acq_rel,
                                                           std::memory_order_acquire)) {
                return;
            }
            CHECK(expected == SlotState::EVICTING);
            std::this_thread::yield();
        }
    }

    std::size_t table_value_size(std::size_t table_id) const {
        CHECK(table_id < value_sizes.size());
        const auto result = value_sizes[table_id];
        CHECK(result > 0);
        return result;
    }

    std::size_t next_clock_slot() {
        CHECK(!slots.empty());
        return clock_hand.fetch_add(1, std::memory_order_relaxed) % slots.size();
    }

    void maybe_decay_sketches(Clock::time_point now) {
        if (config.sketch_decay_interval_ms == 0) {
            return;
        }
        const auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();
        auto last_ms = last_sketch_decay_ms.load(std::memory_order_acquire);
        if (last_ms == UNINITIALIZED_DECAY_TIME
            && last_sketch_decay_ms.compare_exchange_strong(last_ms, now_ms, std::memory_order_release,
                                                             std::memory_order_acquire)) {
            return;
        }

        while (true) {
            if (now_ms - last_ms < static_cast<int64_t>(config.sketch_decay_interval_ms)) {
                return;
            }
            const auto next_ms = last_ms + static_cast<int64_t>(config.sketch_decay_interval_ms);
            if (last_sketch_decay_ms.compare_exchange_weak(last_ms, next_ms, std::memory_order_acq_rel,
                                                            std::memory_order_acquire)) {
                local_sketch.decay_by_shift(config.sketch_decay_shift);
                remote_sketch.decay_by_shift(config.sketch_decay_shift);
                return;
            }
        }
    }

    void subtract_local_bytes(std::size_t bytes) {
        const auto previous = current_local_bytes.fetch_sub(bytes, std::memory_order_acq_rel);
        CHECK(previous >= bytes);
    }

    void record_demotion(std::size_t bytes) {
        stats.demotion_count.fetch_add(1, std::memory_order_relaxed);
        stats.demoted_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }

  private:
    GradusPromotionConfig config;
    GradusCountMinSketch local_sketch;
    GradusCountMinSketch remote_sketch;
    static constexpr int64_t UNINITIALIZED_DECAY_TIME = std::numeric_limits<int64_t>::min();
    std::atomic<int64_t> last_sketch_decay_ms{UNINITIALIZED_DECAY_TIME};
    std::vector<Slot> slots;
    std::unique_ptr<std::atomic<SlotState>[]> slot_states;
    GradusPromotionValueSizes value_sizes;
    std::atomic_size_t clock_hand{0};
    std::atomic_size_t current_local_bytes{0};
    GradusPromotionStats stats;
};

} // namespace star
