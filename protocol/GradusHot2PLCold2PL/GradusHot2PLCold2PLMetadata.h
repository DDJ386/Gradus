#pragma once

#include "protocol/Gradus/GradusReplica.h"

#include "common/CXLMemory.h"
#include "common/RWLock.h"
#include "common/SpinLock.h"

#include <glog/logging.h>

#include <bit>
#include <bitset>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <utility>
namespace star {

struct GradusHot2PLCold2PLTSWord {
    void set_tid(uint64_t new_tid) { store_tid(new_tid); }

    uint64_t load_tid() const { return tid.load(acquire); }

    void store_tid(uint64_t new_tid) { tid.store(new_tid, release); }

    void update_if_newer_tid(uint64_t new_tid) {
        auto expected = tid.load(acquire);
        while (new_tid > expected) {
            if (tid.compare_exchange_weak(expected, new_tid, acq_rel, relaxed)) {
                return;
            }
        }
    }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    std::atomic_uint64_t tid{0};
};
static_assert(sizeof(GradusHot2PLCold2PLTSWord) == sizeof(std::atomic_uint64_t));

struct GradusHot2PLCold2PLMetadataLocal {
    GradusHot2PLCold2PLMetadataLocal(bool is_valid = false)
        : atomic_word(((static_cast<uint64_t>(is_valid) & IS_VALID_MASK) << IS_VALID_OFFSET)
                      | (PROMOTION_SLOT_MASK << PROMOTION_SLOT_OFFSET)) {}

    ///////////////////////////////////////////////////////////////////////////////
    // Lock
    ///////////////////////////////////////////////////////////////////////////////

    [[nodiscard]] bool try_lock_row() {
        assert_write_latched();
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0) {
                // already locked
                return false;
            }
            const auto desired = expected | (ROW_WRITTER_BIT << ROW_LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                CHECK(std::popcount((desired >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK) == 1);
                return true;
            }
        }
        // is already locked or the ownership is shared, we fail to acquire the lock
        return false;
    }

    [[nodiscard]] bool try_lock_row_read() {
        assert_write_latched();
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0) {
                return false;
            }
            if ((expected & (ROW_READER_MASK << ROW_LOCK_OFFSET)) == (ROW_READER_MASK << ROW_LOCK_OFFSET)) {
                return false;
            }
            const auto desired = expected + (uint64_t{1} << ROW_LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock_row() {
        while (!try_lock_row()) {
            while ((atomic_word.load(relaxed) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void lock_row_read() {
        while (!try_lock_row_read()) {
            while ((atomic_word.load(relaxed) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_row() { atomic_word.fetch_and(~(ROW_WRITTER_BIT << ROW_LOCK_OFFSET), release); }

    void unlock_row_read() { atomic_word.fetch_sub(uint64_t{1} << ROW_LOCK_OFFSET, release); }

    bool is_row_locked() const { return (atomic_word.load(relaxed) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0; }

    bool is_row_read_locked() const { return (atomic_word.load(relaxed) & (ROW_READER_MASK << ROW_LOCK_OFFSET)) != 0; }

    bool is_row_write_locked() const { return (atomic_word.load(relaxed) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Latch
    ///////////////////////////////////////////////////////////////////////////////
    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (LATCH_MASK << LATCH_OFFSET)) != 0) {
                // already latched
                return false;
            }

            const auto desired = expected | (LATCH_MASK << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock() {
        while (!try_lock()) {
            while ((atomic_word.load(relaxed) & (LATCH_MASK << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock() { atomic_word.fetch_and(~(LATCH_MASK << LATCH_OFFSET), release); }

    [[nodiscard]] bool try_lock_shared() { return try_lock(); }

    void lock_shared() { lock(); }

    void unlock_shared() { unlock(); }

    [[nodiscard]] bool is_exclusive_locked() const { return (atomic_word.load(relaxed) & (LATCH_MASK << LATCH_OFFSET)) != 0; }

    [[nodiscard]] bool is_shared_locked() const { return false; }

    [[nodiscard]] bool is_locked() const { return (atomic_word.load(relaxed) & (LATCH_MASK << LATCH_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Ownership
    ///////////////////////////////////////////////////////////////////////////////

    std::size_t get_pending() const { return (atomic_word.load(acquire) >> PENDING_OFFSET) & 0x0f; }

    void inc_pending() { atomic_word.fetch_add(uint64_t{1} << PENDING_OFFSET, acq_rel); }

    void dec_pending() { atomic_word.fetch_sub(uint64_t{1} << PENDING_OFFSET, acq_rel); }

    void clear_pending() { atomic_word.fetch_and(~(PENDING_MASK << PENDING_OFFSET), acq_rel); }

    void set_pending(std::size_t pending) {
        while (true) {
            auto expected = atomic_word.load(relaxed);
            CHECK((expected & (PENDING_MASK << PENDING_OFFSET)) == 0);
            const auto desired =
                (expected & ~(PENDING_MASK << PENDING_OFFSET)) | ((pending & PENDING_MASK) << PENDING_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                break;
            }
        }
    }

    [[nodiscard]] bool is_valid() const { return (atomic_word.load(acquire) >> IS_VALID_OFFSET) & IS_VALID_MASK; }

    void set_valid(bool is_valid) {
        if (!is_valid) discard_replica();
        if (is_valid) {
            atomic_word.fetch_or(IS_VALID_MASK << IS_VALID_OFFSET, acq_rel);
        } else {
            atomic_word.fetch_and(~(IS_VALID_MASK << IS_VALID_OFFSET), acq_rel);
        }
    }

    [[nodiscard]] bool is_shared() const {
        assert_read_latched();
        return !((atomic_word.load(acquire) >> OWNERSHIP_TYPE_OFFSET) & OWNERSHIP_TYPE_MASK);
    }

    [[nodiscard]] bool is_exclusive() const {
        assert_read_latched();
        return ((atomic_word.load(acquire) >> OWNERSHIP_TYPE_OFFSET) & OWNERSHIP_TYPE_MASK);
    }

    void set_shared() {
        assert_write_latched();
        assert_valid();
        assert_unlocked();
        GradusReplica::sync_cold(*this);

        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK((expected & (PENDING_MASK << PENDING_OFFSET)) == 0);
            if ((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) == 0) {
                return;
            }
            const auto desired = expected & ~(OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    void set_exclusive() {
        assert_write_latched();
        assert_valid();
        assert_unlocked();

        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK((expected & (PENDING_MASK << PENDING_OFFSET)) == 0);
            CHECK(std::popcount((expected >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK) <= 1);
            if ((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) != 0) {
                return;
            }
            const auto desired = expected | (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    uint64_t load_tid() const {
        return ts_word.load_tid();
    }

    void store_tid(uint64_t tid) {
        ts_word.store_tid(tid);
    }

    // Used when hydrating metadata state from incoming messages.
    void set_tid_from_message(uint64_t tid) { ts_word.store_tid(tid); }

    std::size_t ownership_count() const {
        assert_read_latched();
        return std::popcount(get_ownership());
    }

    std::size_t ownership_size() const { return ownership_capacity; }

    uint16_t get_ownership() const {
        assert_read_latched();
        return (atomic_word.load(acquire) >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK;
    }

    [[nodiscard]] bool has_ownership(std::size_t node_id) const {
        assert_read_latched();
        return get_ownership() & (uint64_t{1} << node_id);
    }

    void set_ownership(std::size_t node_id) {
        CHECK(node_id < ownership_capacity);
        assert_write_latched();

        auto expected = atomic_word.load(acquire);
        while (true) {
            assert_valid();
            assert_write_unlocked();
            if (expected & (uint64_t{1} << (OWNERSHIP_BITS_OFFSET + node_id))) {
                return;
            }
            CHECK(!((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) != 0
                    && std::popcount((expected >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK) == 1))
                << "cannot add a second owner while ownership is exclusive";
            const auto desired = expected | (uint64_t{1} << (OWNERSHIP_BITS_OFFSET + node_id));
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    void reset_ownership(std::size_t node_id) {
        CHECK(node_id < ownership_capacity);
        assert_write_latched();

        auto expected = atomic_word.load(acquire);
        while (true) {
            assert_valid();
            assert_unlocked();
            if ((expected & (uint64_t{1} << (OWNERSHIP_BITS_OFFSET + node_id))) == 0) {
                return;
            }
            const auto desired = expected & ~(uint64_t{1} << (OWNERSHIP_BITS_OFFSET + node_id));
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    void clear_ownership() {
        discard_replica();
        assert_write_latched();
        assert_valid();
        assert_unlocked();
        atomic_word.fetch_and(~(OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET), acq_rel);
    }

    std::size_t get_owner() const {
        assert_read_latched();
        auto ownership = get_ownership();
        CHECK(std::popcount(ownership) == 1) << ownership;
        return std::countr_zero(ownership);
    }

    ///////////////////////////////////////////////////////////////////////////////
    // Promotion
    ///////////////////////////////////////////////////////////////////////////////

    static constexpr uint32_t INVALID_PROMOTION_SLOT = 0x7fffffff;

    void* replica(void* data, size_t bytes) {
        assert_write_latched();
        return GradusReplica::acquire(local_ptr, data, bytes);
    }

    void discard_replica() {
        if (SwccRegion::copies) {
            GradusReplica::sync_cold(*this);
            GradusReplica::discard(local_ptr);
        }
    }

    void* get_local_ptr() const { return local_ptr; }

    void publish_local_ptr(void* ptr, uint32_t slot_id) {
        assert_write_latched();
        CHECK(ptr != nullptr);
        CHECK(slot_id != INVALID_PROMOTION_SLOT);
        CHECK(local_ptr == nullptr);

        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK(((expected >> PROMOTION_SLOT_OFFSET) & PROMOTION_SLOT_MASK) == INVALID_PROMOTION_SLOT);
            auto desired = expected & ~PROMOTION_STATE_MASK;
            desired |= (static_cast<uint64_t>(slot_id) & PROMOTION_SLOT_MASK) << PROMOTION_SLOT_OFFSET;
            desired |= REFERENCED_MASK << REFERENCED_OFFSET;
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                local_ptr = ptr;
                return;
            }
        }
    }

    void* clear_local_ptr() {
        assert_write_latched();
        void* ptr = local_ptr;
        local_ptr = nullptr;
        atomic_word.fetch_and(~((DIRTY_MASK << DIRTY_OFFSET) | (REFERENCED_MASK << REFERENCED_OFFSET)), acq_rel);
        return ptr;
    }

    uint32_t get_promotion_slot() const {
        return static_cast<uint32_t>((atomic_word.load(acquire) >> PROMOTION_SLOT_OFFSET) & PROMOTION_SLOT_MASK);
    }

    void clear_promotion_slot(uint32_t expected_slot) {
        assert_write_latched();
        CHECK(local_ptr == nullptr);
        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK(((expected >> PROMOTION_SLOT_OFFSET) & PROMOTION_SLOT_MASK) == expected_slot);
            const auto desired = (expected & ~(PROMOTION_SLOT_MASK << PROMOTION_SLOT_OFFSET))
                                 | (PROMOTION_SLOT_MASK << PROMOTION_SLOT_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    bool is_promotion_registered() const { return get_promotion_slot() != INVALID_PROMOTION_SLOT; }

    void set_dirty() { atomic_word.fetch_or(DIRTY_MASK << DIRTY_OFFSET, release); }
    bool is_dirty() const { return (atomic_word.load(acquire) >> DIRTY_OFFSET) & DIRTY_MASK; }
    void clear_dirty() { atomic_word.fetch_and(~(DIRTY_MASK << DIRTY_OFFSET), acq_rel); }

    bool set_referenced() {
        return (atomic_word.fetch_or(REFERENCED_MASK << REFERENCED_OFFSET, relaxed) >> REFERENCED_OFFSET)
               & REFERENCED_MASK;
    }
    bool clear_referenced() {
        return (atomic_word.fetch_and(~(REFERENCED_MASK << REFERENCED_OFFSET), relaxed) >> REFERENCED_OFFSET)
               & REFERENCED_MASK;
    }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    // bit 63 - 33: promotion slot id
    // bit 32 - 32: referenced
    // bit 31 - 31: dirty
    // bit 30 - 30: latch
    // bit 29 - 22: RWLock-like row lock
    // bit 21 - 21: is_valid
    // bit 20 - 17: pending response
    // bit 16 - 16: ownership type (shared or exclusive)
    // bit 15 - 0: ownership of up to 16 nodes
    std::atomic_uint64_t atomic_word;
    GradusHot2PLCold2PLTSWord ts_word;
    void* local_ptr{nullptr};

    static constexpr uint64_t PROMOTION_SLOT_OFFSET = 33;
    static constexpr uint64_t PROMOTION_SLOT_MASK = 0x7fffffff;
    static constexpr uint64_t REFERENCED_OFFSET = 32;
    static constexpr uint64_t REFERENCED_MASK = 0x01;
    static constexpr uint64_t DIRTY_OFFSET = 31;
    static constexpr uint64_t DIRTY_MASK = 0x01;
    static constexpr uint64_t PROMOTION_STATE_MASK = (PROMOTION_SLOT_MASK << PROMOTION_SLOT_OFFSET)
                                                     | (REFERENCED_MASK << REFERENCED_OFFSET)
                                                     | (DIRTY_MASK << DIRTY_OFFSET);
    static constexpr uint64_t LATCH_OFFSET = 30;
    static constexpr uint64_t LATCH_MASK = 0x01;
    static constexpr uint64_t ROW_LOCK_OFFSET = 22;
    static constexpr uint64_t ROW_LOCK_MASK = 0xff;
    static constexpr uint64_t IS_VALID_OFFSET = 21;
    static constexpr uint64_t IS_VALID_MASK = 0x01;
    static constexpr uint64_t PENDING_OFFSET = 17;
    static constexpr uint64_t PENDING_MASK = 0x0f;
    static constexpr uint64_t OWNERSHIP_TYPE_OFFSET = 16;
    static constexpr uint64_t OWNERSHIP_TYPE_MASK = 0x01;
    static constexpr uint64_t OWNERSHIP_BITS_OFFSET = 0;
    static constexpr uint64_t OWNERSHIP_BITS_MASK = 0xffff;

    static constexpr uint64_t ROW_WRITTER_BIT = 0x80;
    static constexpr uint64_t ROW_READER_MASK = 0x7f;

    static constexpr std::size_t ownership_capacity = 16;
    static_assert(ownership_capacity == std::popcount(OWNERSHIP_BITS_MASK));

    void assert_write_latched() const {
        CHECK((atomic_word.load(acquire) & (LATCH_MASK << LATCH_OFFSET)) != 0)
            << "ownership update requires write latch";
    }

    void assert_read_latched() const {
        CHECK((atomic_word.load(acquire) & (LATCH_MASK << LATCH_OFFSET)) != 0)
            << "ownership read requires latch";
    }

    void assert_valid() const {
        CHECK((atomic_word.load(acquire) & (IS_VALID_MASK << IS_VALID_OFFSET)) != 0) << "cannot edit ownership of invalid metadata";
    }

    void assert_unlocked() const {
        CHECK((atomic_word.load(acquire) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) == 0)
            << "cannot edit ownership of locked metadata";
    }

    void assert_write_unlocked() const {
        CHECK((atomic_word.load(acquire) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) == 0)
            << "cannot edit ownership of write-locked metadata";
    }

    void assert_read_unlocked() const {
        CHECK((atomic_word.load(acquire) & (ROW_READER_MASK << ROW_LOCK_OFFSET)) == 0)
            << "cannot edit ownership of read-locked metadata";
    }
};
static_assert(sizeof(GradusHot2PLCold2PLMetadataLocal) == 24);

struct GradusHot2PLCold2PLMetadataRemote {
    enum class Ownership : uint8_t { NONE = 0, SHARED, EXCLUSIVE };
    enum class RangeTag : uint8_t { NONE = 0, START, INNER, END };
    enum class State : uint8_t { GROWING = 0, SHRINK_FOR_SHARED, SHRINK_FOR_WRITE, SHRINK_FOR_DELETE };

    // RWLock latch;

    // SpinLock lock;

    // // concurrency control
    // CCMetadata* cc_meta{nullptr};

    // // ownership
    // Ownership ownership{Ownership::NONE};
    // State state{State::GROWING};
    // // ownership for scan
    // RangeTag range_tag{RangeTag::NONE};

    GradusHot2PLCold2PLMetadataRemote(bool is_valid = true)
        : atomic_word((static_cast<uint64_t>(is_valid) << IS_VALID_OFFSET)
                      | (uint64_t{0x7fffffff} << 32)){};

    ///////////////////////////////////////////////////////////////////////////////
    // Lock
    ///////////////////////////////////////////////////////////////////////////////
    bool try_lock_row() {
        assert_write_latched();
        auto expected = atomic_word.load(acquire);
        while (true) {
            if ((expected & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0) {
                // already locked
                return false;
            }
            const auto desired = expected | (ROW_WRITTER_BIT << ROW_LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    bool try_lock_row_read() {
        assert_write_latched();
        auto expected = atomic_word.load(acquire);
        while (true) {
            if ((expected & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0) {
                return false;
            }
            if ((expected & (ROW_READER_MASK << ROW_LOCK_OFFSET)) == (ROW_READER_MASK << ROW_LOCK_OFFSET)) {
                return false;
            }
            const auto desired = expected + (1U << ROW_LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock_row() {
        while (!try_lock_row()) {
            while ((atomic_word.load(acquire) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void lock_row_read() {
        while (!try_lock_row_read()) {
            while ((atomic_word.load(acquire) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_row() { atomic_word.fetch_and(~(ROW_WRITTER_BIT << ROW_LOCK_OFFSET), release); }

    void unlock_row_read() { atomic_word.fetch_sub(1U << ROW_LOCK_OFFSET, release); }

    bool is_row_locked() const { return (atomic_word.load(acquire) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0; }

    bool is_row_read_locked() const { return (atomic_word.load(acquire) & (ROW_READER_MASK << ROW_LOCK_OFFSET)) != 0; }

    bool is_row_write_locked() const { return (atomic_word.load(acquire) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Latch
    ///////////////////////////////////////////////////////////////////////////////
    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (LATCH_MASK << LATCH_OFFSET)) != 0) {
                // already latched
                return false;
            }

            const auto desired = expected | (LATCH_MASK << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock() {
        while (!try_lock()) {
            while ((atomic_word.load(relaxed) & (LATCH_MASK << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock() { atomic_word.fetch_and(~(LATCH_MASK << LATCH_OFFSET), release); }

    bool try_lock_shared() { return try_lock(); }

    void lock_shared() { lock(); }

    void unlock_shared() { unlock(); }

    bool is_exclusive_locked() const { return (atomic_word.load(acquire) & (LATCH_MASK << LATCH_OFFSET)) != 0; }

    bool is_shared_locked() const { return false; }

    bool is_locked() const { return (atomic_word.load(acquire) & (LATCH_MASK << LATCH_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Ownership
    ///////////////////////////////////////////////////////////////////////////////
    bool is_valid() const { return (atomic_word.load(acquire) >> IS_VALID_OFFSET) & IS_VALID_MASK; }

    void set_valid(bool is_valid) {
        if (!is_valid) discard_replica();
        if (is_valid) {
            atomic_word.fetch_or(IS_VALID_MASK << IS_VALID_OFFSET, acq_rel);
        } else {
            atomic_word.fetch_and(~(IS_VALID_MASK << IS_VALID_OFFSET), acq_rel);
        }
    }

    uint64_t load_tid() const {
        return ts_word.load_tid();
    }

    void store_tid(uint64_t tid) {
        ts_word.store_tid(tid);
    }

    // Used when hydrating metadata state from incoming messages.
    void set_tid_from_message(uint64_t tid) { ts_word.store_tid(tid); }

    State get_state() const { return static_cast<State>((atomic_word.load(acquire) >> STATE_OFFSET) & STATE_MASK); }

    void set_state(State state) {
        auto expected = atomic_word.load(acquire);
        while (true) {
            const auto desired = (expected & ~(STATE_MASK << STATE_OFFSET))
                                 | ((static_cast<uint32_t>(state) & STATE_MASK) << STATE_OFFSET);
            if (atomic_word.compare_exchange_weak(expected, desired, acq_rel, relaxed)) {
                return;
            }
        }
    }

    Ownership get_ownership() const {
        assert_read_latched();
        return static_cast<Ownership>((atomic_word.load(acquire) >> OWNERSHIP_OFFSET) & OWNERSHIP_MASK);
    }

    void set_ownership(Ownership ownership) {
        assert_write_latched();
        assert_valid();
        assert_unlocked();
        if (ownership == Ownership::SHARED) GradusReplica::sync_cold(*this);
        if (ownership == Ownership::NONE) discard_replica();

        auto expected = atomic_word.load(acquire);
        while (true) {
            if ((expected & (OWNERSHIP_MASK << OWNERSHIP_OFFSET)) == static_cast<int>(ownership)) {
                return;
            }
            const auto desired = (expected & ~(OWNERSHIP_MASK << OWNERSHIP_OFFSET))
                                 | (static_cast<uint32_t>(ownership) << OWNERSHIP_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return;
            }
        }
    }

    // Promotion state for remote cached rows.  The layout is independent from
    // MetadataLocal; only this interface is shared with the promotion manager.
    static constexpr uint32_t INVALID_PROMOTION_SLOT = 0x7fffffff;
    void* replica(void* data, size_t bytes) {
        assert_write_latched();
        return GradusReplica::acquire(local_ptr, data, bytes);
    }

    void discard_replica() {
        if (SwccRegion::copies) {
            GradusReplica::sync_cold(*this);
            GradusReplica::discard(local_ptr);
        }
    }

    void* get_local_ptr() const { return local_ptr; }
    void publish_local_ptr(void* ptr, uint32_t slot_id) {
        assert_write_latched(); CHECK(ptr != nullptr); CHECK(local_ptr == nullptr);
        local_ptr = ptr;
        auto expected = atomic_word.load(relaxed);
        while (true) {
            const auto desired = (expected & ~((uint64_t{0x7fffffff} << PROMOTION_SLOT_OFFSET)
                                               | (uint64_t{1} << REFERENCED_OFFSET)))
                                 | (uint64_t{slot_id} << PROMOTION_SLOT_OFFSET) | (uint64_t{1} << REFERENCED_OFFSET);
            if (atomic_word.compare_exchange_weak(expected, desired, acq_rel, relaxed)) break;
        }
    }
    void* clear_local_ptr() { assert_write_latched(); auto* ptr = local_ptr; local_ptr = nullptr; atomic_word.fetch_and(~(uint64_t{0x3} << DIRTY_OFFSET), acq_rel); return ptr; }
    uint32_t get_promotion_slot() const { return static_cast<uint32_t>((atomic_word.load(acquire) >> PROMOTION_SLOT_OFFSET) & 0x7fffffff); }
    void clear_promotion_slot(uint32_t expected) { assert_write_latched(); CHECK(get_promotion_slot() == expected); atomic_word.fetch_or(uint64_t{0x7fffffff} << PROMOTION_SLOT_OFFSET, acq_rel); }
    bool is_promotion_registered() const { return get_promotion_slot() != INVALID_PROMOTION_SLOT; }
    bool is_dirty() const { return (atomic_word.load(acquire) >> DIRTY_OFFSET) & 1; }
    void set_dirty() { atomic_word.fetch_or(uint64_t{1} << DIRTY_OFFSET, release); }
    void clear_dirty() { atomic_word.fetch_and(~(uint64_t{1} << DIRTY_OFFSET), acq_rel); }
    bool set_referenced() { return (atomic_word.fetch_or(uint64_t{1} << REFERENCED_OFFSET, relaxed) >> REFERENCED_OFFSET) & 1; }
    bool clear_referenced() { return (atomic_word.fetch_and(~(uint64_t{1} << REFERENCED_OFFSET), relaxed) >> REFERENCED_OFFSET) & 1; }

  private:
    // bit 13 - 13: latch
    // bit 12 - 5: RWLock-like row lock
    // bit 4 - 4: is_valid
    // bit 3 - 2: state (00: Growing, 01: Shrink for shared, 10: Shrink for exclusive)
    // bit 1 - 0: ownership (00: none, 01: shared, 10: exclusive)
    std::atomic_uint64_t atomic_word;
    GradusHot2PLCold2PLTSWord ts_word;
    void* local_ptr{nullptr};

    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    static constexpr uint32_t LATCH_OFFSET = 13;
    static constexpr uint64_t LATCH_MASK = 0x01;
    static constexpr uint32_t ROW_LOCK_OFFSET = 5;
    static constexpr uint64_t ROW_LOCK_MASK = 0xff;
    static constexpr uint32_t IS_VALID_OFFSET = 4;
    static constexpr uint64_t IS_VALID_MASK = 0x01;
    static constexpr uint32_t STATE_OFFSET = 2;
    static constexpr uint64_t STATE_MASK = 0x03;
    static constexpr uint32_t OWNERSHIP_OFFSET = 0;
    static constexpr uint64_t OWNERSHIP_MASK = 0x03;
    static constexpr uint32_t PROMOTION_SLOT_OFFSET = 32;
    static constexpr uint32_t REFERENCED_OFFSET = 31;
    static constexpr uint32_t DIRTY_OFFSET = 30;

    static constexpr uint64_t ROW_WRITTER_BIT = 0x80;
    static constexpr uint64_t ROW_READER_MASK = 0x7f;

    void assert_write_latched() const {
        CHECK((atomic_word.load(acquire) & (LATCH_MASK << LATCH_OFFSET)) != 0)
            << "ownership update requires write latch";
    }

    void assert_read_latched() const {
        CHECK((atomic_word.load(acquire) & (LATCH_MASK << LATCH_OFFSET)) != 0)
            << "ownership read requires latch";
    }

    void assert_valid() const {
        CHECK((atomic_word.load(acquire) & (IS_VALID_MASK << IS_VALID_OFFSET)) != 0) << "cannot edit ownership of invalid metadata";
    }

    void assert_unlocked() const {
        CHECK((atomic_word.load(acquire) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) == 0)
            << "cannot edit ownership of locked metadata";
    }
};

template <typename Metadata> struct GradusPromotionMetadataPair;
template <> struct GradusPromotionMetadataPair<GradusHot2PLCold2PLMetadataLocal> {
    using Local = GradusHot2PLCold2PLMetadataLocal;
    using Remote = GradusHot2PLCold2PLMetadataRemote;
};
template <> struct GradusPromotionMetadataPair<GradusHot2PLCold2PLMetadataRemote>
    : GradusPromotionMetadataPair<GradusHot2PLCold2PLMetadataLocal> {};

} // namespace star
