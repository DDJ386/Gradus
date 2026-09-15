#pragma once

#include "protocol/Gradus/GradusPromotionTypes.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace star {

struct GradusPromotionConfig {
    std::size_t host_id{0};
    std::size_t local_memory_bytes{0};
    std::size_t max_slots{0};
    std::size_t clock_scan_limit{16};
};

using GradusPromotionValueSizes = std::array<std::size_t, GradusHotKey::TABLE_ID_LIMIT>;

struct GradusPromotionStatsSnapshot {
    uint64_t promotion_count{0};
    uint64_t promoted_bytes{0};
    uint64_t demotion_count{0};
    uint64_t demoted_bytes{0};
    uint64_t local_value_accesses{0};
    uint64_t cxl_value_accesses{0};
};

class GradusPromotionStats {
  public:
    GradusPromotionStatsSnapshot snapshot() const {
        return GradusPromotionStatsSnapshot{
            promotion_count.load(std::memory_order_relaxed),
            promoted_bytes.load(std::memory_order_relaxed),
            demotion_count.load(std::memory_order_relaxed),
            demoted_bytes.load(std::memory_order_relaxed),
            local_value_accesses.load(std::memory_order_relaxed),
            cxl_value_accesses.load(std::memory_order_relaxed),
        };
    }

    void record_promotion(std::size_t bytes) {
        promotion_count.fetch_add(1, std::memory_order_relaxed);
        promoted_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }

    void record_demotion(std::size_t bytes) {
        demotion_count.fetch_add(1, std::memory_order_relaxed);
        demoted_bytes.fetch_add(bytes, std::memory_order_relaxed);
    }

    void record_value_access(bool local) {
        (local ? local_value_accesses : cxl_value_accesses).fetch_add(1, std::memory_order_relaxed);
    }

  private:
    template <typename MetadataLocal, typename MetadataRemote> friend class GradusPromotionManager;

    std::atomic_uint64_t promotion_count{0};
    std::atomic_uint64_t promoted_bytes{0};
    std::atomic_uint64_t demotion_count{0};
    std::atomic_uint64_t demoted_bytes{0};
    std::atomic_uint64_t local_value_accesses{0};
    std::atomic_uint64_t cxl_value_accesses{0};
};

template <typename MetadataLocal, typename MetadataRemote> class GradusPromotionManager {
  public:
    using Slot = GradusPromotionSlot;
    using SlotState = GradusPromotionSlotState;

    GradusPromotionManager(const GradusPromotionConfig& config, const GradusPromotionValueSizes& value_sizes)
        : config(config), slots(config.max_slots),
          slot_states(std::make_unique<std::atomic<SlotState>[]>(config.max_slots)), value_sizes(value_sizes) {
        CHECK(config.host_id < 16);
        CHECK(config.clock_scan_limit > 0);
        CHECK(config.local_memory_bytes == 0 || config.max_slots > 0);

        for (std::size_t i = 0; i < slots.size(); ++i) {
            slot_states[i].store(SlotState::FREE, std::memory_order_relaxed);
        }
    }

    bool enabled() const { return config.local_memory_bytes > 0 && !slots.empty(); }

    void record_value_access(bool local) { stats.record_value_access(local); }

    template <typename Metadata> bool try_promote(Metadata& metadata, void* cxl_value, const GradusHotKey& key) {
        std::unique_lock latch(metadata, std::try_to_lock);
        if (!latch.owns_lock()) return false;
        return try_promote_locked(metadata, cxl_value, key);
    }

    template <typename Metadata> bool try_promote_locked(Metadata& metadata, void* cxl_value, const GradusHotKey& key) {
        static_assert(std::is_same_v<Metadata, MetadataLocal> || std::is_same_v<Metadata, MetadataRemote>);
        if (!enabled() || cxl_value == nullptr) {
            return false;
        }
        const auto value_size = table_value_size(key.table_id);
        if (value_size > config.local_memory_bytes) {
            return false;
        }
        std::unique_ptr<void, decltype(&std::free)> local_value(std::malloc(value_size), &std::free);
        if (local_value == nullptr) {
            return false;
        }

        if (!eligible_locked(metadata)) {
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
                claim_clock_slot(slot_id, candidate_slot, victim_bytes, victims);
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
        slots[candidate_slot] = Slot{&metadata, cxl_value, key, source_for<Metadata>()};
        metadata.publish_local_ptr(local_value.release(), static_cast<uint32_t>(candidate_slot));
        slot_states[candidate_slot].store(SlotState::OCCUPIED, std::memory_order_release);
        stats.record_promotion(value_size);
        return true;
    }

    template <typename Metadata> bool demote_for_publication(Metadata& metadata) {
        void* local_value = metadata.get_local_ptr();
        if (local_value == nullptr) {
            metadata.clear_referenced();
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

    template <typename Metadata> bool sync_for_shared_ownership(Metadata& metadata) {
        void* local_value = metadata.get_local_ptr();
        if (local_value == nullptr) {
            metadata.clear_referenced();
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
            metadata.clear_dirty();
        }
        return true;
    }

    template <typename Metadata> void detach_for_delete(Metadata& metadata) {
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
            lock_slot(slot);
            CHECK(slot_promotion_slot(slot) == slot_id);
            demote_slot_value(slot);
            clear_slot_registration(slot, static_cast<uint32_t>(slot_id));
            unlock_slot(slot);
            slot.clear();
            slot_states[slot_id].store(SlotState::FREE, std::memory_order_release);
        }
    }

    GradusPromotionStatsSnapshot stats_snapshot() const { return stats.snapshot(); }

    std::size_t resident_bytes() const { return current_local_bytes.load(std::memory_order_acquire); }

    bool try_reserve_hot_bytes(std::size_t bytes) {
        if (!enabled() || bytes == 0 || bytes > config.local_memory_bytes) return false;
        auto current = current_local_bytes.load(std::memory_order_acquire);
        while (current <= config.local_memory_bytes - bytes) {
            if (current_local_bytes.compare_exchange_weak(current, current + bytes, std::memory_order_acq_rel,
                                                          std::memory_order_acquire)) return true;
        }

        std::vector<ClaimedVictim> victims;
        victims.reserve(std::min(config.clock_scan_limit, slots.size()));
        std::size_t victim_bytes = 0;
        std::size_t unused_candidate_slot = INVALID_SLOT;
        const auto scan_limit = std::min(config.clock_scan_limit, slots.size());
        for (std::size_t scanned = 0; scanned < scan_limit; ++scanned) {
            const auto slot_id = next_clock_slot();
            if (slot_states[slot_id].load(std::memory_order_acquire) == SlotState::OCCUPIED) {
                claim_clock_slot(slot_id, unused_candidate_slot, victim_bytes, victims, false);
            }
            if (!victims.empty() && try_transfer_budget(victim_bytes, bytes)) {
                demote_claimed_victims(INVALID_SLOT, victims);
                return true;
            }
        }
        rollback_claims(INVALID_SLOT, victims);
        return false;
    }

    void release_hot_bytes(std::size_t bytes) { subtract_local_bytes(bytes); }

    void record_hot_promotion(std::size_t value_size) {
        CHECK_GT(value_size, 0U);
        stats.record_promotion(value_size);
    }

    void demote_hot_value(std::size_t value_size) {
        CHECK_GT(value_size, 0U);
        subtract_local_bytes(value_size);
        stats.record_demotion(value_size);
    }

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
    };

    template <typename Metadata> static constexpr GradusPromotionSource source_for() {
        return std::is_same_v<Metadata, MetadataLocal> ? GradusPromotionSource::LOCAL : GradusPromotionSource::REMOTE;
    }

    template <typename Metadata> bool eligible_locked(Metadata& metadata) const {
        if constexpr (std::is_same_v<Metadata, MetadataLocal>) {
            return metadata.is_valid() && !metadata.is_row_locked() && metadata.get_pending() == 0
                   && metadata.get_local_ptr() == nullptr && !metadata.is_promotion_registered()
                   && metadata.ownership_count() > 0 && metadata.has_ownership(config.host_id);
        } else {
            return metadata.is_valid() && !metadata.is_row_locked() && metadata.get_local_ptr() == nullptr
                   && !metadata.is_promotion_registered()
                   && static_cast<uint8_t>(metadata.get_ownership()) != 0;
        }
    }

    template <typename Fn> decltype(auto) visit_slot(Slot& slot, Fn&& fn) {
        CHECK(slot.metadata != nullptr);
        if (slot.source == GradusPromotionSource::LOCAL) {
            return fn(*static_cast<MetadataLocal*>(slot.metadata));
        }
        return fn(*static_cast<MetadataRemote*>(slot.metadata));
    }

    bool try_lock_slot(Slot& slot) { return visit_slot(slot, [](auto& metadata) { return metadata.try_lock(); }); }
    void lock_slot(Slot& slot) { visit_slot(slot, [](auto& metadata) { metadata.lock(); }); }
    void unlock_slot(Slot& slot) { visit_slot(slot, [](auto& metadata) { metadata.unlock(); }); }
    void* slot_local_ptr(Slot& slot) { return visit_slot(slot, [](auto& metadata) { return metadata.get_local_ptr(); }); }
    uint32_t slot_promotion_slot(Slot& slot) {
        return visit_slot(slot, [](auto& metadata) { return metadata.get_promotion_slot(); });
    }
    bool clear_slot_referenced(Slot& slot) {
        return visit_slot(slot, [](auto& metadata) { return metadata.clear_referenced(); });
    }
    bool slot_dirty(Slot& slot) { return visit_slot(slot, [](auto& metadata) { return metadata.is_dirty(); }); }
    void* clear_slot_local_ptr(Slot& slot) {
        return visit_slot(slot, [](auto& metadata) { return metadata.clear_local_ptr(); });
    }
    void clear_slot_registration(Slot& slot, uint32_t slot_id) {
        visit_slot(slot, [slot_id](auto& metadata) { metadata.clear_promotion_slot(slot_id); });
    }
    bool slot_evictable_locked(Slot& slot) {
        return visit_slot(slot, [this](auto& metadata) {
            using Metadata = std::remove_reference_t<decltype(metadata)>;
            if constexpr (std::is_same_v<Metadata, MetadataLocal>) {
                return metadata.is_valid() && !metadata.is_row_locked() && metadata.get_pending() == 0
                       && metadata.ownership_count() > 0 && metadata.has_ownership(config.host_id);
            } else {
                return metadata.is_valid() && !metadata.is_row_locked()
                       && static_cast<uint8_t>(metadata.get_ownership()) != 0;
            }
        });
    }
    void demote_slot_value(Slot& slot) {
        const auto value_size = table_value_size(slot.key.table_id);
        void* local_value = slot_local_ptr(slot);
        if (local_value == nullptr) return;
        if (slot_dirty(slot)) std::memcpy(slot.cxl_value, local_value, value_size);
        CHECK(clear_slot_local_ptr(slot) == local_value);
        subtract_local_bytes(value_size);
        std::free(local_value);
        record_demotion(value_size);
    }

    void claim_clock_slot(std::size_t slot_id, std::size_t& candidate_slot, std::size_t& victim_bytes,
                          std::vector<ClaimedVictim>& victims, bool reserve_reclaimed_slot = true) {
        auto expected = SlotState::OCCUPIED;
        if (!slot_states[slot_id].compare_exchange_strong(expected, SlotState::EVICTING, std::memory_order_acq_rel,
                                                          std::memory_order_acquire)) {
            return;
        }

        auto& slot = slots[slot_id];
        CHECK(slot.metadata != nullptr);
        if (!try_lock_slot(slot)) {
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }
        CHECK(slot_promotion_slot(slot) == slot_id);
        if (slot_local_ptr(slot) == nullptr) {
            clear_slot_registration(slot, static_cast<uint32_t>(slot_id));
            unlock_slot(slot);
            slot.clear();
            if (reserve_reclaimed_slot) {
                reserve_or_free_slot(slot_id, candidate_slot);
            } else {
                slot_states[slot_id].store(SlotState::FREE, std::memory_order_release);
            }
            return;
        }
        if (clear_slot_referenced(slot)) {
            unlock_slot(slot);
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }
        if (!slot_evictable_locked(slot)) {
            unlock_slot(slot);
            slot_states[slot_id].store(SlotState::OCCUPIED, std::memory_order_release);
            return;
        }

        const auto value_size = table_value_size(slots[slot_id].key.table_id);
        victim_bytes += value_size;
        victims.push_back({slot_id, value_size});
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
            unlock_slot(slots[victim.slot_id]);
        }
        if (candidate_slot != INVALID_SLOT) {
            slots[candidate_slot].clear();
            slot_states[candidate_slot].store(SlotState::FREE, std::memory_order_release);
        }
    }

    void demote_claimed_victims(std::size_t candidate_slot, std::vector<ClaimedVictim>& victims) {
        for (auto& victim : victims) {
            auto& slot = slots[victim.slot_id];
            void* local_value = slot_local_ptr(slot);
            CHECK(local_value != nullptr);
            if (slot_dirty(slot)) {
                std::memcpy(slot.cxl_value, local_value, victim.value_size);
            }
            CHECK(clear_slot_local_ptr(slot) == local_value);
            clear_slot_registration(slot, static_cast<uint32_t>(victim.slot_id));
            std::free(local_value);
            record_demotion(victim.value_size);
            unlock_slot(slot);
            slot.clear();
            slot_states[victim.slot_id].store(
                victim.slot_id == candidate_slot ? SlotState::CHECKED_OUT : SlotState::FREE, std::memory_order_release);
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

    void subtract_local_bytes(std::size_t bytes) {
        const auto previous = current_local_bytes.fetch_sub(bytes, std::memory_order_acq_rel);
        CHECK(previous >= bytes);
    }

    void record_demotion(std::size_t bytes) { stats.record_demotion(bytes); }

  private:
    GradusPromotionConfig config;
    std::vector<Slot> slots;
    std::unique_ptr<std::atomic<SlotState>[]> slot_states;
    GradusPromotionValueSizes value_sizes;
    std::atomic_size_t clock_hand{0};
    std::atomic_size_t current_local_bytes{0};
    GradusPromotionStats stats;
};

} // namespace star
