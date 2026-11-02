#pragma once

#include "common/CXLMemory.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "common/parallel_hashmap/phmap.h"
#include "core/Partitioner.h"
#include "protocol/Gradus/GradusHotKey.h"
#include "protocol/Gradus/GradusHotRuntime.h"
#include "protocol/Gradus/GradusHotSampling.h"
#include "protocol/Gradus/GradusHotSet.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLMetadata.h"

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
#include <utility>
#include <vector>

namespace star {

class GradusHot2PLCold2PLHotMetadata;
using GradusHot2PLCold2PLHotKey = GradusHotKey;
using GradusHot2PLCold2PLHotKeyHash = GradusHotKeyHash;
using GradusHot2PLCold2PLHotEntry = GradusHotEntry<GradusHot2PLCold2PLHotMetadata>;
using GradusHot2PLCold2PLCountMinSketch = GradusCountMinSketch;
using GradusHot2PLCold2PLHotSample = GradusHotSample;
using GradusHot2PLCold2PLHotSampleCandidate = GradusHotSampleCandidate;
using GradusHot2PLCold2PLHotSampleRingBuffer = GradusHotSampleRingBuffer;
using GradusHot2PLCold2PLHotSampler = GradusHotSampler;
using GradusHot2PLCold2PLHotSet = GradusHotSet<GradusHot2PLCold2PLHotMetadata>;
using GradusHot2PLCold2PLHotCandidate = GradusHotCandidate;

class GradusHot2PLCold2PLHotMetadata {
  public:
    GradusHot2PLCold2PLHotMetadata() : atomic_word(0) {}
    GradusHot2PLCold2PLHotMetadata(bool valid, uint16_t ownership) : atomic_word(make_initial_word(valid, ownership)) {}

    GradusHot2PLCold2PLHotMetadata(const GradusHot2PLCold2PLHotMetadata& other) : atomic_word(other.atomic_word.load(relaxed)) {}

    GradusHot2PLCold2PLHotMetadata& operator=(const GradusHot2PLCold2PLHotMetadata& other) {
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
            if ((expected & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0) {
                // already locked
                return false;
            }

            const auto desired = expected | (ROW_WRITTER_BIT << ROW_LOCK_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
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

            const auto desired = expected + (1ULL << ROW_LOCK_OFFSET);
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

    void unlock_row_read() { atomic_word.fetch_sub(1ULL << ROW_LOCK_OFFSET, release); }

    void commit_and_unlock_row(bool valid, std::size_t owner, uint64_t tid) {
        CHECK(tid <= TID_MASK);
        CHECK(!valid || owner < ownership_capacity);

        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK((expected & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0);
            CHECK((expected & (ROW_READER_MASK << ROW_LOCK_OFFSET)) == 0);
            CHECK(tid > tid_from_word(expected));

            auto desired = expected & ~((TID_MASK << TID_OFFSET) | VALID_BIT
                                        | (ROW_LOCK_MASK << ROW_LOCK_OFFSET)
                                        | (OWNERSHIP_BITS_MASK << OWNERSHIP_BITS_OFFSET));
            desired |= tid << TID_OFFSET;
            if (valid) {
                desired |= VALID_BIT | (1ULL << (OWNERSHIP_BITS_OFFSET + owner));
            }
            if (atomic_word.compare_exchange_strong(expected, desired, release, relaxed)) {
                return;
            }
        }
    }

    [[nodiscard]] bool is_row_locked() const {
        return (atomic_word.load(relaxed) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0;
    }

    [[nodiscard]] bool is_row_read_locked() const {
        return (atomic_word.load(relaxed) & (ROW_READER_MASK << ROW_LOCK_OFFSET)) != 0;
    }

    [[nodiscard]] bool is_row_write_locked() const {
        return (atomic_word.load(relaxed) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) != 0;
    }

    ///////////////////////////////////////////////////////////////////////////////
    // Latch
    ///////////////////////////////////////////////////////////////////////////////

    [[nodiscard]] bool try_lock() {
        auto expected = atomic_word.load(relaxed);
        while (true) {
            if ((expected & LATCH_BIT) != 0) {
                return false;
            }

            const auto desired = expected | LATCH_BIT;
            if (atomic_word.compare_exchange_strong(expected, desired, acq_rel)) {
                return true;
            }
        }
    }

    void lock() {
        while (!try_lock()) {
            while ((atomic_word.load(relaxed) & LATCH_BIT) != 0) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock() { atomic_word.fetch_and(~LATCH_BIT, release); }

    [[nodiscard]] bool try_lock_shared() { return try_lock(); }

    void lock_shared() { lock(); }

    void unlock_shared() { unlock(); }

    [[nodiscard]] bool is_exclusive_locked() const { return (atomic_word.load(relaxed) & LATCH_BIT) != 0; }

    [[nodiscard]] bool is_shared_locked() const { return false; }

    [[nodiscard]] bool is_locked() const { return (atomic_word.load(relaxed) & LATCH_BIT) != 0; }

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

    void store_tid(uint64_t tid) {
        CHECK(tid <= TID_MASK);
        auto expected = atomic_word.load(relaxed);
        while (true) {
            CHECK(tid > tid_from_word(expected));
            const auto desired = (expected & ~(TID_MASK << TID_OFFSET)) | (tid << TID_OFFSET);
            if (atomic_word.compare_exchange_strong(expected, desired, release, relaxed)) {
                return;
            }
        }
    }

    uint16_t get_ownership() const {
        assert_read_latched();
        return (atomic_word.load(acquire) >> OWNERSHIP_BITS_OFFSET) & OWNERSHIP_BITS_MASK;
    }

    static bool has_ownership(uint64_t word, std::size_t node) {
        CHECK(node < ownership_capacity);
        return word & (1ULL << (OWNERSHIP_BITS_OFFSET + node));
    }

    static bool is_locked_word(uint64_t word) { return (word & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) != 0; }

    static bool is_valid_word(uint64_t word) { return (word & VALID_BIT) != 0; }

    static bool is_readable_word(uint64_t word) {
        return (word & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) == 0 && is_valid_word(word);
    }

    static uint64_t tid_from_word(uint64_t word) { return (word >> TID_OFFSET) & TID_MASK; }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    // bit 63 - 26: hot tid
    // bit 25 - 25: valid bit
    // bit 24 - 24: latch
    // bit 23 - 16: RWLock-like row lock
    // bit 15 - 0: ownership of up to 16 nodes
    std::atomic_uint64_t atomic_word{0};

    static constexpr uint64_t TID_OFFSET = 26;
    static constexpr uint64_t TID_MASK = (1ULL << (64 - TID_OFFSET)) - 1;
    static constexpr uint64_t VALID_BIT = 1ULL << 25;
    static constexpr uint64_t LATCH_BIT = 1ULL << 24;
    static constexpr uint64_t ROW_LOCK_OFFSET = 16;
    static constexpr uint64_t ROW_LOCK_MASK = 0xff;
    static constexpr uint64_t OWNERSHIP_BITS_OFFSET = 0;
    static constexpr uint64_t OWNERSHIP_BITS_MASK = 0xffff;

    static constexpr uint64_t ROW_WRITTER_BIT = 0x80;
    static constexpr uint64_t ROW_READER_MASK = 0x7f;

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
        CHECK((atomic_word.load(acquire) & LATCH_BIT) != 0)
            << "hot metadata update requires write latch";
    }

    void assert_read_latched() const {
        CHECK((atomic_word.load(acquire) & LATCH_BIT) != 0)
            << "hot metadata read requires latch";
    }

    void assert_valid() const {
        CHECK((atomic_word.load(acquire) & VALID_BIT) != 0) << "cannot edit ownership of invalid hot metadata";
    }

    void assert_unlocked() const {
        CHECK((atomic_word.load(acquire) & (ROW_LOCK_MASK << ROW_LOCK_OFFSET)) == 0)
            << "cannot edit ownership of locked hot metadata";
    }

    void assert_write_unlocked() const {
        CHECK((atomic_word.load(acquire) & (ROW_WRITTER_BIT << ROW_LOCK_OFFSET)) == 0)
            << "cannot edit ownership of write-locked hot metadata";
    }
};

using GradusHot2PLCold2PLHotSharedState = GradusHotSharedState<GradusHot2PLCold2PLHotMetadata>;
using GradusHot2PLCold2PLHotRuntime =
    GradusHotRuntime<GradusHot2PLCold2PLHotMetadata, GradusHot2PLCold2PLMetadataLocal, GradusHot2PLCold2PLMetadataRemote>;
using GradusHot2PLCold2PLHotRebuildThread = GradusHotRebuildThread<GradusHot2PLCold2PLHotRuntime>;
} // namespace star
