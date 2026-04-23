#pragma once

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

struct TSWord {
    ///////////////////////////////////////////////////////////////////////////////
    // Concurrency control
    ///////////////////////////////////////////////////////////////////////////////

    uint64_t get_rts() const { return ((rwts.load(acquire) >> RTS_DELTA_OFFSET) & RTS_DELTA_MASK) + get_wts(); }

    uint64_t get_wts() const { return (rwts.load(acquire) >> WTS_OFFSET) & WTS_MASK; }

    uint64_t get_rts_delta() const { return (rwts.load(acquire) >> RTS_DELTA_OFFSET) & RTS_DELTA_MASK; }

    uint64_t get_pack() const { return rwts.load(acquire); }

    uint64_t pack(uint64_t wts, uint64_t rts) const {
        CHECK(wts <= WTS_MASK);
        CHECK(rts >= wts);
        uint64_t rts_delta = rts - wts;
        CHECK(rts_delta <= RTS_DELTA_MASK);
        return (wts << WTS_OFFSET) | (rts_delta << RTS_DELTA_OFFSET);
    }

    static std::pair<uint64_t, uint64_t> unpack(uint64_t packed) {
        uint64_t wts = (packed >> WTS_OFFSET) & WTS_MASK;
        uint64_t rts_delta = (packed >> RTS_DELTA_OFFSET) & RTS_DELTA_MASK;
        return {wts + rts_delta, wts};
    }

    std::pair<uint64_t, uint64_t> get_rwts() const {
        auto ts = rwts.load(acquire);
        return unpack(ts);
    }

    void set_wts(uint64_t wts) {
        CHECK(wts <= WTS_MASK);
        rwts.store((wts << WTS_OFFSET), std::memory_order_release);
    }

    void set_packed(uint64_t packed) { rwts.store(packed, std::memory_order_release); }

    void update_if_newer(uint64_t packed) {
        auto expected = rwts.load(acquire);
        while (packed > expected) {
            if (rwts.compare_exchange_weak(expected, packed, acq_rel, relaxed)) {
                return;
            }
        }
    }

    [[nodiscard]] bool renew(uint64_t new_rts) {
        auto expected = rwts.load(acquire);
        while (true) {
            auto [rts, wts] = unpack(expected);
            if (new_rts < wts) {
                return false;
            }
            if (new_rts <= rts) {
                return true;
            }
            if (new_rts - wts >= RTS_DELTA_MASK) {
                wts = new_rts;
            }
            auto desired = pack(wts, new_rts);
            if (rwts.compare_exchange_weak(expected, desired, acq_rel, relaxed)) {
                return true;
            }
        }
        return false;
    }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    static constexpr uint64_t WTS_OFFSET = 20;
    static constexpr uint64_t WTS_MASK = 0xfffffffffff;
    static constexpr uint64_t RTS_DELTA_OFFSET = 1;
    static constexpr uint64_t RTS_DELTA_MASK = 0xffff;

    // bit 63 - 20: wts
    // bit 19 - 0: rts delta
    std::atomic_uint64_t rwts{0};
};
static_assert(sizeof(TSWord) == sizeof(std::atomic_uint64_t));

struct GradusMetadataLocal {
    GradusMetadataLocal(bool is_valid = false)
        : atomic_word((static_cast<uint32_t>(is_valid) & IS_VALID_MASK) << IS_VALID_OFFSET) {
        ts_word = std::to_address(CXLHWccAllocator<TSWord>{}.create());
    }

    ///////////////////////////////////////////////////////////////////////////////
    // Lock
    ///////////////////////////////////////////////////////////////////////////////

    [[nodiscard]] bool try_lock_row() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                // already locked
                return false;
            }
            if ((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) == 0) {
                // no ownership, cannot acquire lock
                return false;
            }
            if ((expected & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
                // invalid, cannot acquire lock
                return false;
            }
            CHECK(ownership_count() == 1);
            const auto desired = expected | (LOCK_MASK << LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        // is already locked or the ownership is shared, we fail to acquire the lock
        return false;
    }

    void lock_row() {
        while (!try_lock_row()) {
            while ((atomic_word.load(relaxed) & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_row() { atomic_word.fetch_and(~(LOCK_MASK << LOCK_OFFSET), release); }

    bool is_row_locked() const { return (atomic_word.load(relaxed) & (LOCK_MASK << LOCK_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Latch
    ///////////////////////////////////////////////////////////////////////////////
    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                // locked, cannot acquire latch
                return false;
            }
            if ((expected & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                // already latched
                return false;
            }
            if ((expected & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
                // invalid, cannot acquire latch
                return false;
            }
            if ((expected & (PENDING_MASK << PENDING_OFFSET)) != 0) {
                // there is already pending requests, latch cannot be acquired
                return false;
            }

            // we acquire the write lock first and wait for all readers to exit the critical section.
            const auto desired = expected | (WRITTER_BIT << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                while ((atomic_word.load(acquire) & (READER_MASK << LATCH_OFFSET)) != 0) {
                    __builtin_ia32_pause();
                }
                return true;
            }
        }
    }

    void lock() {
        while (!try_lock()) {
            while ((atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock() { atomic_word.fetch_and(~(WRITTER_BIT << LATCH_OFFSET), release); }

    [[nodiscard]] bool try_lock_shared() {
        auto expected = atomic_word.load(relaxed);

        while (true) {
            if ((expected & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                // already exclusive locked, cannot acquire shared latch
                return false;
            }
            if ((expected & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
                // invalid, cannot acquire latch
                return false;
            }
            if ((expected & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                // the record is locked, cannot acquire shared latch
                return false;
            }
            if ((expected & (PENDING_MASK << PENDING_OFFSET)) != 0) {
                // there is already pending requests, latch cannot be acquired
                return false;
            }
            if ((expected & (READER_MASK << LATCH_OFFSET)) == (READER_MASK << LATCH_OFFSET)) {
                // already has max shared latch, cannot acquire shared latch
                return false;
            }
            const auto desired = expected + (1U << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    void lock_shared() {
        while (!try_lock_shared()) {
            while ((atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_shared() { atomic_word.fetch_sub(1U << LATCH_OFFSET, release); }

    [[nodiscard]] bool is_exclusive_locked() const {
        return (atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0;
    }

    [[nodiscard]] bool is_shared_locked() const {
        return (atomic_word.load(relaxed) & (READER_MASK << LATCH_OFFSET)) != 0;
    }

    [[nodiscard]] bool is_locked() const {
        return (atomic_word.load(relaxed) & ((WRITTER_BIT | READER_MASK) << LATCH_OFFSET)) != 0;
    }

    ///////////////////////////////////////////////////////////////////////////////
    // Ownership
    ///////////////////////////////////////////////////////////////////////////////

    std::size_t get_pending() const { return (atomic_word.load(acquire) >> PENDING_OFFSET) & 0x0f; }

    void inc_pending() { atomic_word.fetch_add(1U << PENDING_OFFSET, acq_rel); }

    void dec_pending() { atomic_word.fetch_sub(1U << PENDING_OFFSET, acq_rel); }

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
        if (is_valid) {
            atomic_word.fetch_or(IS_VALID_MASK << IS_VALID_OFFSET, acq_rel);
        } else {
            atomic_word.fetch_and(~(IS_VALID_MASK << IS_VALID_OFFSET), acq_rel);
        }
    }

    [[nodiscard]] bool is_shared() const { return !is_exclusive(); }

    [[nodiscard]] bool is_exclusive() const {
        return ((atomic_word.load(acquire) >> OWNERSHIP_TYPE_OFFSET) & OWNERSHIP_TYPE_MASK);
    }

    [[nodiscard]] bool try_set_shared() {
        auto expected = atomic_word.load(relaxed);
        while ((expected & (LOCK_MASK << LOCK_OFFSET)) == 0) {
            if ((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) == 0) {
                // unlocked and the ownership is shared;
                return true;
            }
            if (!is_ownership_editable(expected)) {
                return false;
            }
            if (expected & (PENDING_MASK << PENDING_OFFSET)) {
                // there is already a pending request, cannot set ownership to shared
                return false;
            }
            const auto desired = expected & ~(OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool try_set_exclusive() {
        auto expected = atomic_word.load(relaxed);
        while (std::popcount(expected & (OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET)) <= 1) {
            if ((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) != 0) {
                // already exclusive
                return true;
            }
            if (!is_ownership_editable(expected)) {
                return false;
            }
            if (expected & (PENDING_MASK << PENDING_OFFSET)) {
                // there is already a pending request, cannot set ownership to exclusive
                return false;
            }
            const auto desired = expected | (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    TSWord* get_ts_word() {
        CHECK(ts_word != nullptr);
        return ts_word;
    }

    std::size_t ownership_count() const { return std::popcount(get_ownership()); }

    std::size_t ownership_size() const { return ownership_capacity; }

    uint16_t get_ownership() const {
        return (atomic_word.load(acquire) >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK;
    }

    [[nodiscard]] bool has_ownership(std::size_t node_id) const { return get_ownership() & (1U << node_id); }

    [[nodiscard]] bool try_set_ownership(std::size_t node_id) {
        CHECK(node_id < ownership_capacity);
        auto expected = atomic_word.load(acquire);
        while (true) {
            if (expected & (1U << (OWNERSHIP_BITS_OFFSET + node_id))) {
                // already has the ownership
                return true;
            }
            if (!is_ownership_editable(expected)) {
                return false;
            }
            if ((expected & (OWNERSHIP_TYPE_MASK << OWNERSHIP_TYPE_OFFSET)) != 0
                && std::popcount(expected & (OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET)) == 1) {
                // already exclusive, cannot set ownership
                return false;
            }
            const auto desired = expected | (1U << (OWNERSHIP_BITS_OFFSET + node_id));
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool try_reset_ownership(std::size_t node_id) {
        CHECK(node_id < ownership_capacity);
        auto expected = atomic_word.load(acquire);
        while (true) {
            if ((expected & (1U << (OWNERSHIP_BITS_OFFSET + node_id))) == 0) {
                // already does not have the ownership
                return true;
            }
            if (!is_ownership_editable(expected)) {
                return false;
            }
            const auto desired = expected & ~(1U << (OWNERSHIP_BITS_OFFSET + node_id));
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    std::size_t get_owner() const {
        std::chrono::steady_clock::time_point start_time = std::chrono::steady_clock::now();
        while (ownership_count() == 0) {
            __builtin_ia32_pause();
            if (std::chrono::steady_clock::now() - start_time > std::chrono::milliseconds(100)) {
                break;
            }
        }
        CHECK(ownership_count() == 1) << get_ownership();
        return std::countr_zero(get_ownership());
    }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    // bit 30 - 30: lock
    // bit 29 - 22: RWLock-like latch
    // bit 21 - 21: is_valid
    // bit 20 - 17: pending response
    // bit 16 - 16: ownership type (shared or exclusive)
    // bit 15 - 0: ownership of up to 16 nodes
    std::atomic_uint32_t atomic_word;
    TSWord* ts_word;

    static constexpr uint32_t LOCK_OFFSET = 30;
    static constexpr uint32_t LOCK_MASK = 0x01;
    static constexpr uint32_t LATCH_OFFSET = 22;
    static constexpr uint32_t LATCH_MASK = 0xff;
    static constexpr uint32_t IS_VALID_OFFSET = 21;
    static constexpr uint32_t IS_VALID_MASK = 0x01;
    static constexpr uint32_t PENDING_OFFSET = 17;
    static constexpr uint32_t PENDING_MASK = 0x0f;
    static constexpr uint32_t OWNERSHIP_TYPE_OFFSET = 16;
    static constexpr uint32_t OWNERSHIP_TYPE_MASK = 0x01;
    static constexpr uint32_t OWNERSHIP_BITS_OFFSET = 0;
    static constexpr uint32_t OWNERSHIP_BITS_MASK = 0xffff;

    static constexpr uint32_t WRITTER_BIT = 0x80;
    static constexpr uint32_t READER_MASK = 0x7f;

    static constexpr std::size_t ownership_capacity = 16;
    static_assert(ownership_capacity == std::popcount(OWNERSHIP_BITS_MASK));

    bool is_ownership_editable(uint32_t word) const {
        if ((word & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
            // invalid, cannot edit ownership
            return false;
        }
        if ((word & (LOCK_MASK << LOCK_OFFSET)) != 0) {
            // locked, cannot edit ownership
            return false;
        }
        return true;
    }
};

struct GradusMetadataRemote {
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

    GradusMetadataRemote(bool is_valid = true)
        : atomic_word((static_cast<uint32_t>(is_valid) & IS_VALID_MASK) << IS_VALID_OFFSET){};

    ///////////////////////////////////////////////////////////////////////////////
    // Lock
    ///////////////////////////////////////////////////////////////////////////////
    bool try_lock_row() {
        auto expected = atomic_word.load(acquire);
        while (true) {
            if ((expected & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                // already locked
                return false;
            }
            if ((expected & (OWNERSHIP_MASK << OWNERSHIP_OFFSET)) != static_cast<int>(Ownership::EXCLUSIVE)) {
                // not exclusive, cannot acquire lock
                return false;
            }
            if ((expected & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
                // invalid, cannot acquire lock
                return false;
            }
            const auto desired = expected | (LOCK_MASK << LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    void lock_row() {
        while (!try_lock_row()) {
            while ((atomic_word.load(acquire) & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_row() { atomic_word.fetch_and(~(LOCK_MASK << LOCK_OFFSET), release); }

    bool is_row_locked() const { return (atomic_word.load(acquire) & (LOCK_MASK << LOCK_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Latch
    ///////////////////////////////////////////////////////////////////////////////
    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                // locked, cannot acquire latch
                return false;
            }
            if ((expected & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                // already latched
                return false;
            }
            if ((expected & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
                // invalid, cannot acquire latch
                return false;
            }

            // we acquire the write lock first and wait for all readers to exit the critical section.
            const auto desired = expected | (WRITTER_BIT << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                while ((atomic_word.load(acquire) & (READER_MASK << LATCH_OFFSET)) != 0) {
                    __builtin_ia32_pause();
                }
                return true;
            }
        }
    }

    void lock() {
        while (!try_lock()) {
            while ((atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock() { atomic_word.fetch_and(~(WRITTER_BIT << LATCH_OFFSET), release); }

    bool try_lock_shared() {
        auto expected = atomic_word.load(acquire);

        while (true) {
            if ((expected & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                // exclusively locked, cannot acquire shared latch
                return false;
            }
            if ((expected & (IS_VALID_MASK << IS_VALID_OFFSET)) == 0) {
                // invalid, cannot acquire latch
                return false;
            }
            if ((expected & (LOCK_MASK << LOCK_OFFSET)) != 0) {
                // the record is locked, cannot acquire shared latch
                return false;
            }
            if ((expected & (READER_MASK << LATCH_OFFSET)) == (READER_MASK << LATCH_OFFSET)) {
                // too many shared latch, cannot acquire shared latch
                return false;
            }

            const auto desired = expected + (1U << LATCH_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

    void lock_shared() {
        while (!try_lock_shared()) {
            while ((atomic_word.load(relaxed) & (WRITTER_BIT << LATCH_OFFSET)) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_shared() { atomic_word.fetch_sub(1U << LATCH_OFFSET, release); }

    bool is_exclusive_locked() const { return (atomic_word.load(acquire) & (WRITTER_BIT << LATCH_OFFSET)) != 0; }

    bool is_shared_locked() const { return (atomic_word.load(acquire) & (READER_MASK << LATCH_OFFSET)) != 0; }

    bool is_locked() const { return (atomic_word.load(acquire) & ((WRITTER_BIT | READER_MASK) << LATCH_OFFSET)) != 0; }

    ///////////////////////////////////////////////////////////////////////////////
    // Ownership
    ///////////////////////////////////////////////////////////////////////////////
    bool is_valid() const { return (atomic_word.load(acquire) >> IS_VALID_OFFSET) & IS_VALID_MASK; }

    void set_valid(bool is_valid) {
        if (is_valid) {
            atomic_word.fetch_or(IS_VALID_MASK << IS_VALID_OFFSET, acq_rel);
        } else {
            atomic_word.fetch_and(~(IS_VALID_MASK << IS_VALID_OFFSET), acq_rel);
        }
    }

    TSWord* get_ts_word() const {
        CHECK(ts_word != nullptr);
        return ts_word;
    }

    void set_ts_word(TSWord* new_ts_word) { ts_word = new_ts_word; }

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
        return static_cast<Ownership>((atomic_word.load(acquire) >> OWNERSHIP_OFFSET) & OWNERSHIP_MASK);
    }

    [[nodiscard]] bool try_set_ownership(Ownership ownership) {
        auto expected = atomic_word.load(acquire);
        while (true) {
            if ((expected & (OWNERSHIP_MASK << OWNERSHIP_OFFSET)) == static_cast<int>(ownership)) {
                // already has the ownership
                return true;
            }
            if (expected & (LOCK_MASK << LOCK_OFFSET)) {
                // locked, cannot edit ownership
                return false;
            }
            const auto desired = (expected & ~(OWNERSHIP_MASK << OWNERSHIP_OFFSET))
                                 | (static_cast<uint32_t>(ownership) << OWNERSHIP_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
        return false;
    }

  private:
    // bit 13 - 13: lock
    // bit 12 - 5: RWLock-like latch
    // bit 4 - 4: is_valid
    // bit 3 - 2: state (00: Growing, 01: Shrink for shared, 10: Shrink for exclusive)
    // bit 1 - 0: ownership (00: none, 01: shared, 10: exclusive)
    std::atomic_uint32_t atomic_word;
    TSWord* ts_word{nullptr};

    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    static constexpr uint32_t LOCK_OFFSET = 13;
    static constexpr uint32_t LOCK_MASK = 0x01;
    static constexpr uint32_t LATCH_OFFSET = 5;
    static constexpr uint32_t LATCH_MASK = 0xff;
    static constexpr uint32_t IS_VALID_OFFSET = 4;
    static constexpr uint32_t IS_VALID_MASK = 0x01;
    static constexpr uint32_t STATE_OFFSET = 2;
    static constexpr uint32_t STATE_MASK = 0x03;
    static constexpr uint32_t OWNERSHIP_OFFSET = 0;
    static constexpr uint32_t OWNERSHIP_MASK = 0x03;

    static constexpr uint32_t WRITTER_BIT = 0x80;
    static constexpr uint32_t READER_MASK = 0x7f;
};

} // namespace star
