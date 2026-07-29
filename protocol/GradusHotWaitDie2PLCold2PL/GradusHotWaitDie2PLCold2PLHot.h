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
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLMetadata.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLTransaction.h"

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

class GradusHotWaitDie2PLCold2PLHotMetadata;
using GradusHotWaitDie2PLCold2PLHotKey = GradusHotKey;
using GradusHotWaitDie2PLCold2PLHotKeyHash = GradusHotKeyHash;
using GradusHotWaitDie2PLCold2PLHotEntry = GradusHotEntry<GradusHotWaitDie2PLCold2PLHotMetadata>;
using GradusHotWaitDie2PLCold2PLCountMinSketch = GradusCountMinSketch;
using GradusHotWaitDie2PLCold2PLHotSample = GradusHotSample;
using GradusHotWaitDie2PLCold2PLHotSampleCandidate = GradusHotSampleCandidate;
using GradusHotWaitDie2PLCold2PLHotSampleRingBuffer = GradusHotSampleRingBuffer;
using GradusHotWaitDie2PLCold2PLHotSampler = GradusHotSampler;
using GradusHotWaitDie2PLCold2PLHotSet = GradusHotSet<GradusHotWaitDie2PLCold2PLHotMetadata>;
using GradusHotWaitDie2PLCold2PLHotCandidate = GradusHotCandidate;

enum class GradusHotWaitDie2PLCold2PLHotLockMode : uint8_t { READ = 0, WRITE = 1 };

enum class GradusHotWaitDie2PLCold2PLHotLockStatus : uint8_t { WAITING = 0, GRANTED = 1, FAILED = 2 };

struct GradusHotWaitDie2PLCold2PLHotWaitNode {
    GradusHotWaitDie2PLCold2PLHotWaitNode(uint64_t commit_tid, GradusHotWaitDie2PLCold2PLHotLockMode lock_mode)
        : commit_tid(commit_tid), next_offset(0), lock_mode(static_cast<uint8_t>(lock_mode)),
          status(static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockStatus::WAITING)) {}

    bool is_write() const { return lock_mode == static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockMode::WRITE); }

    bool is_read() const { return lock_mode == static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockMode::READ); }

    bool is_granted() const {
        return status.load(std::memory_order_acquire)
               == static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockStatus::GRANTED);
    }

    bool is_failed() const {
        return status.load(std::memory_order_acquire)
               == static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockStatus::FAILED);
    }

    bool is_waiting() const {
        return status.load(std::memory_order_acquire)
               == static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockStatus::WAITING);
    }

    void grant() {
        status.store(static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockStatus::GRANTED),
                     std::memory_order_release);
    }

    void fail() {
        status.store(static_cast<uint8_t>(GradusHotWaitDie2PLCold2PLHotLockStatus::FAILED),
                     std::memory_order_release);
    }

    uint64_t commit_tid;
    uint64_t next_offset;
    uint8_t lock_mode;
    std::atomic_uint8_t status;
};

class GradusHotWaitDie2PLCold2PLHotMetadata {
  public:
    GradusHotWaitDie2PLCold2PLHotMetadata() : atomic_word(0) {}
    GradusHotWaitDie2PLCold2PLHotMetadata(bool valid, uint16_t ownership) : atomic_word(make_initial_word(valid, ownership)) {}

    GradusHotWaitDie2PLCold2PLHotMetadata(const GradusHotWaitDie2PLCold2PLHotMetadata& other) : atomic_word(other.atomic_word.load(relaxed)) {}

    GradusHotWaitDie2PLCold2PLHotMetadata& operator=(const GradusHotWaitDie2PLCold2PLHotMetadata& other) {
        atomic_word.store(other.atomic_word.load(relaxed), relaxed);
        return *this;
    }

    ///////////////////////////////////////////////////////////////////////////////
    // Row lock
    ///////////////////////////////////////////////////////////////////////////////

    [[nodiscard]] bool try_lock_row(GradusHotWaitDie2PLCold2PLTransaction& txn,
                                    std::unique_lock<GradusHotWaitDie2PLCold2PLHotMetadata>& latch) {
        return try_lock_row_wait_die(txn, latch, GradusHotWaitDie2PLCold2PLHotLockMode::WRITE);
    }

    [[nodiscard]] bool try_lock_row_read(GradusHotWaitDie2PLCold2PLTransaction& txn,
                                         std::unique_lock<GradusHotWaitDie2PLCold2PLHotMetadata>& latch) {
        return try_lock_row_wait_die(txn, latch, GradusHotWaitDie2PLCold2PLHotLockMode::READ);
    }

    void lock_row() = delete;

    void lock_row_read() = delete;

    void unlock_row() {
        assert_write_latched();
        CHECK(is_row_write_locked());
        atomic_word.fetch_and(~(ROW_WRITTER_BIT << ROW_LOCK_OFFSET), release);
        remove_granted_wait_nodes(GradusHotWaitDie2PLCold2PLHotLockMode::WRITE);
        grant_waiters();
    }

    void unlock_row_read() {
        assert_write_latched();
        CHECK(is_row_read_locked());
        const auto word = atomic_word.load(relaxed);
        const auto reader_count = (word >> ROW_LOCK_OFFSET) & ROW_READER_MASK;
        CHECK(reader_count > 0);
        atomic_word.fetch_sub(1ULL << ROW_LOCK_OFFSET, release);
        if (reader_count == 1) {
            remove_granted_wait_nodes(GradusHotWaitDie2PLCold2PLHotLockMode::READ);
            grant_waiters();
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

    [[nodiscard]] uint64_t load_wait_list_head_offset() const { return wait_list_head_from_word(atomic_word.load(acquire)); }

    void store_wait_list_head_offset(uint64_t offset) {
        CHECK(offset <= WAIT_LIST_HEAD_MASK);
        auto expected = atomic_word.load(relaxed);
        while (true) {
            const auto desired = (expected & ~(WAIT_LIST_HEAD_MASK << WAIT_LIST_HEAD_OFFSET))
                                 | (offset << WAIT_LIST_HEAD_OFFSET);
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

    static uint64_t wait_list_head_from_word(uint64_t word) {
        return (word >> WAIT_LIST_HEAD_OFFSET) & WAIT_LIST_HEAD_MASK;
    }

  private:
    static constexpr auto& acquire = std::memory_order_acquire;
    static constexpr auto& release = std::memory_order_release;
    static constexpr auto& acq_rel = std::memory_order_acq_rel;
    static constexpr auto& relaxed = std::memory_order_relaxed;

    // bit 63 - 26: wait-list head CXL offset
    // bit 25 - 25: valid bit
    // bit 24 - 24: latch
    // bit 23 - 16: RWLock-like row lock
    // bit 15 - 0: ownership of up to 16 nodes
    std::atomic_uint64_t atomic_word{0};

    static constexpr uint64_t WAIT_LIST_HEAD_OFFSET = 26;
    static constexpr uint64_t WAIT_LIST_HEAD_MASK = (1ULL << (64 - WAIT_LIST_HEAD_OFFSET)) - 1;
    static constexpr uint64_t VALID_BIT = 1ULL << 25;
    static constexpr uint64_t LATCH_BIT = 1ULL << 24;
    static constexpr uint64_t ROW_LOCK_OFFSET = 16;
    static constexpr uint64_t ROW_LOCK_MASK = 0xff;
    static constexpr uint64_t OWNERSHIP_BITS_OFFSET = 0;
    static constexpr uint64_t OWNERSHIP_BITS_MASK = 0xffff;

    static constexpr uint64_t ROW_WRITTER_BIT = 0x80;
    static constexpr uint64_t ROW_READER_MASK = 0x7f;
    static constexpr std::size_t WAIT_RECHECK_PAUSE_COUNT = 1024;

    static constexpr std::size_t ownership_capacity = 16;
    static_assert(ownership_capacity == std::popcount(OWNERSHIP_BITS_MASK));

    static uint64_t wait_node_offset(const GradusHotWaitDie2PLCold2PLHotWaitNode* node) {
        const auto offset = cxl_pointer_to_offset(node);
        CHECK(offset <= WAIT_LIST_HEAD_MASK);
        return offset;
    }

    static GradusHotWaitDie2PLCold2PLHotWaitNode* wait_node_from_offset(uint64_t offset) {
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotWaitDie2PLCold2PLHotWaitNode*>(cxl_offset_to_pointer(offset));
    }

    static const char* lock_mode_name(GradusHotWaitDie2PLCold2PLHotLockMode lock_mode) {
        return lock_mode == GradusHotWaitDie2PLCold2PLHotLockMode::WRITE ? "WRITE" : "READ";
    }

    static const char* node_mode_name(const GradusHotWaitDie2PLCold2PLHotWaitNode& node) {
        return node.is_write() ? "WRITE" : "READ";
    }

    static const char* node_status_name(const GradusHotWaitDie2PLCold2PLHotWaitNode& node) {
        if (node.is_granted()) {
            return "GRANTED";
        }
        return node.is_failed() ? "FAILED" : "WAITING";
    }

    static GradusHotWaitDie2PLCold2PLHotWaitNode* allocate_wait_node(
        uint64_t commit_tid, GradusHotWaitDie2PLCold2PLHotLockMode lock_mode) {
        auto* node = CXLHWccAllocator<GradusHotWaitDie2PLCold2PLHotWaitNode>::allocate(1).get();
        new (node) GradusHotWaitDie2PLCold2PLHotWaitNode(commit_tid, lock_mode);
        return node;
    }

    static void deallocate_wait_node(GradusHotWaitDie2PLCold2PLHotWaitNode* node) {
        if (node == nullptr) {
            return;
        }
        node->~GradusHotWaitDie2PLCold2PLHotWaitNode();
        CXLHWccAllocator<GradusHotWaitDie2PLCold2PLHotWaitNode>::deallocate(
            CXLOffsetPtr<GradusHotWaitDie2PLCold2PLHotWaitNode>(node), 1);
    }

    static bool modes_conflict(const GradusHotWaitDie2PLCold2PLHotWaitNode& node,
                               GradusHotWaitDie2PLCold2PLHotLockMode request_mode) {
        return node.is_write() || request_mode == GradusHotWaitDie2PLCold2PLHotLockMode::WRITE;
    }

    bool should_die_on_existing_queue(uint64_t requester_tid, GradusHotWaitDie2PLCold2PLHotLockMode request_mode) const {
        auto offset = load_wait_list_head_offset();
        while (offset != 0) {
            const auto* node = wait_node_from_offset(offset);
            if (!node->is_failed() && modes_conflict(*node, request_mode) && requester_tid >= node->commit_tid) {
                return true;
            }
            offset = node->next_offset;
        }
        return false;
    }

    void append_wait_node(uint64_t node_offset) {
        CHECK(node_offset != 0);
        auto head = load_wait_list_head_offset();
        if (head == 0) {
            store_wait_list_head_offset(node_offset);
            auto* node = wait_node_from_offset(node_offset);
            return;
        }
        auto offset = head;
        while (true) {
            auto* node = wait_node_from_offset(offset);
            if (node->next_offset == 0) {
                node->next_offset = node_offset;
                auto* new_node = wait_node_from_offset(node_offset);
                return;
            }
            offset = node->next_offset;
        }
    }

    void remove_wait_node(uint64_t target_offset) {
        CHECK(target_offset != 0);
        uint64_t prev_offset = 0;
        auto offset = load_wait_list_head_offset();
        while (offset != 0) {
            auto* node = wait_node_from_offset(offset);
            if (offset == target_offset) {
                if (prev_offset == 0) {
                    store_wait_list_head_offset(node->next_offset);
                } else {
                    wait_node_from_offset(prev_offset)->next_offset = node->next_offset;
                }
                node->next_offset = 0;
                deallocate_wait_node(node);
                return;
            }
            prev_offset = offset;
            offset = node->next_offset;
        }
        CHECK(false) << "hot wait node not found: " << target_offset;
    }

    void remove_granted_wait_nodes(GradusHotWaitDie2PLCold2PLHotLockMode lock_mode) {
        auto offset = load_wait_list_head_offset();
        while (offset != 0) {
            auto* node = wait_node_from_offset(offset);
            const auto next_offset = node->next_offset;
            const bool same_mode =
                lock_mode == GradusHotWaitDie2PLCold2PLHotLockMode::WRITE ? node->is_write() : node->is_read();
            if (node->is_granted() && same_mode) {
                remove_wait_node(offset);
            }
            offset = next_offset;
        }
    }

    void fail_conflicting_younger_successors(const GradusHotWaitDie2PLCold2PLHotWaitNode& granted_node) {
        auto offset = granted_node.next_offset;
        const auto granted_mode =
            granted_node.is_write() ? GradusHotWaitDie2PLCold2PLHotLockMode::WRITE
                                    : GradusHotWaitDie2PLCold2PLHotLockMode::READ;
        while (offset != 0) {
            auto* node = wait_node_from_offset(offset);
            if (!node->is_granted() && !node->is_failed() && modes_conflict(*node, granted_mode)
                && node->commit_tid >= granted_node.commit_tid) {
                node->fail();
            }
            offset = node->next_offset;
        }
    }

    void grant_waiters() {
        auto offset = load_wait_list_head_offset();
        while (offset != 0) {
            auto* node = wait_node_from_offset(offset);
            if (node->is_granted() || node->is_failed()) {
                offset = node->next_offset;
                continue;
            }

            if (node->is_write()) {
                if (is_row_locked()) {
                    return;
                }
                atomic_word.fetch_or(ROW_WRITTER_BIT << ROW_LOCK_OFFSET, release);
                node->grant();
                fail_conflicting_younger_successors(*node);
                return;
            }

            if (is_row_write_locked()) {
                return;
            }
            const auto word = atomic_word.load(relaxed);
            const auto reader_count = (word >> ROW_LOCK_OFFSET) & ROW_READER_MASK;
            if (reader_count == ROW_READER_MASK) {
                return;
            }
            atomic_word.fetch_add(1ULL << ROW_LOCK_OFFSET, release);
            node->grant();
            fail_conflicting_younger_successors(*node);
            offset = node->next_offset;
        }
    }

    bool try_lock_row_wait_die(GradusHotWaitDie2PLCold2PLTransaction& txn,
                               std::unique_lock<GradusHotWaitDie2PLCold2PLHotMetadata>& latch,
                               GradusHotWaitDie2PLCold2PLHotLockMode request_mode) {
        const auto requester_tid = txn.commit_tid;
        CHECK(requester_tid != 0);
        CHECK(latch.owns_lock());

        if (should_die_on_existing_queue(requester_tid, request_mode)) {
            return false;
        }

        auto* node = allocate_wait_node(requester_tid, request_mode);
        const auto node_offset = wait_node_offset(node);
        append_wait_node(node_offset);
        grant_waiters();

        while (true) {
            CHECK(latch.owns_lock());
            if (node->is_granted()) {
                return true;
            }
            if (node->is_failed()) {
                remove_wait_node(node_offset);
                grant_waiters();
                return false;
            }

            latch.unlock();
            while (node->is_waiting()) {
                txn.remote_request_handler(0);
                for (std::size_t i = 0; i < WAIT_RECHECK_PAUSE_COUNT && node->is_waiting(); ++i) {
                    __builtin_ia32_pause();
                }
            }
            latch.lock();
        }
    }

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

using GradusHotWaitDie2PLCold2PLHotSharedState = GradusHotSharedState<GradusHotWaitDie2PLCold2PLHotMetadata>;
using GradusHotWaitDie2PLCold2PLHotRuntime =
    GradusHotRuntime<GradusHotWaitDie2PLCold2PLHotMetadata, GradusHotWaitDie2PLCold2PLMetadataLocal, GradusHotWaitDie2PLCold2PLMetadataRemote>;
using GradusHotWaitDie2PLCold2PLHotRebuildThread = GradusHotRebuildThread<GradusHotWaitDie2PLCold2PLHotRuntime>;
} // namespace star
