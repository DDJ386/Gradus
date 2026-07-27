#pragma once

#include "common/CXLMemory.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "common/parallel_hashmap/phmap.h"
#include "core/Partitioner.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLHelper.h"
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

class GradusHotWaitDie2PLCold2PLHotKey {
  public:
    static constexpr std::size_t MAX_KEY_BYTES = 32;
    static constexpr std::size_t TABLE_ID_LIMIT = 1ULL << 5;

    std::size_t table_id;
    std::size_t key_size;
    std::array<std::byte, MAX_KEY_BYTES> key_buffer;

    friend struct GradusHotWaitDie2PLCold2PLHotKeyHash;

  public:
    GradusHotWaitDie2PLCold2PLHotKey() : table_id(0), key_size(0), key_buffer{} {}

    GradusHotWaitDie2PLCold2PLHotKey(const void* key, std::size_t key_size, std::size_t table_id) : table_id(table_id), key_size(key_size) {
        CHECK(key_size <= MAX_KEY_BYTES);
        CHECK(table_id < TABLE_ID_LIMIT);
        std::memcpy(this->key_buffer.data(), key, this->key_size);
    }

    bool operator==(const GradusHotWaitDie2PLCold2PLHotKey& other) const {
        return this->table_id == other.table_id && this->key_size == other.key_size
               && std::memcmp(this->key_buffer.data(), other.key_buffer.data(), this->key_size) == 0;
    };

    bool operator!=(const GradusHotWaitDie2PLCold2PLHotKey& other) const { return !(*this == other); }

    bool operator<(const GradusHotWaitDie2PLCold2PLHotKey& other) const {
        if (this->table_id != other.table_id) {
            return this->table_id < other.table_id;
        }
        if (this->key_size != other.key_size) {
            return this->key_size < other.key_size;
        }
        return std::memcmp(this->key_buffer.data(), other.key_buffer.data(), this->key_size) < 0;
    }

    bool operator>(const GradusHotWaitDie2PLCold2PLHotKey& other) const { return other < *this; }
};

struct GradusHotWaitDie2PLCold2PLHotKeyHash {
    static std::size_t hash_combine(std::size_t seed, std::size_t v) {
        return seed ^ (v + 0x9e3779b9 + (seed << 6) + (seed >> 2));
    }
    size_t operator()(const star::GradusHotWaitDie2PLCold2PLHotKey& k) const {
        size_t seed = 0;

        seed = hash_combine(seed, std::hash<std::size_t>{}(k.table_id));

        std::string_view sv(reinterpret_cast<const char*>(k.key_buffer.data()), k.key_size);
        seed = hash_combine(seed, std::hash<std::string_view>{}(sv));

        return seed;
    }
};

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

struct GradusHotWaitDie2PLCold2PLHotEntry {
    GradusHotWaitDie2PLCold2PLHotEntry(GradusHotWaitDie2PLCold2PLHotMetadata* metadata, void* value) : metadata(metadata), value(value) {
        CHECK(metadata != nullptr);
    }
    GradusHotWaitDie2PLCold2PLHotEntry(const GradusHotWaitDie2PLCold2PLHotEntry& other) : metadata(other.metadata), value(other.value) {}

    GradusHotWaitDie2PLCold2PLHotEntry& operator=(const GradusHotWaitDie2PLCold2PLHotEntry& other) {
        metadata = other.metadata;
        value = other.value;
        return *this;
    }

    GradusHotWaitDie2PLCold2PLHotMetadata& hot_metadata() const {
        CHECK(metadata != nullptr);
        return *metadata;
    }

    GradusHotWaitDie2PLCold2PLHotMetadata* metadata = nullptr;
    void* value = nullptr;
};

class GradusHotWaitDie2PLCold2PLCountMinSketch {
  public:
    GradusHotWaitDie2PLCold2PLCountMinSketch(std::size_t width, std::size_t depth)
        : width(width), depth(depth), counters(std::make_unique<std::atomic_uint64_t[]>(width * depth)) {
        CHECK(width >= 1 && depth >= 1);
    }

    uint64_t record(const GradusHotWaitDie2PLCold2PLHotKey& key) {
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
    [[nodiscard]] std::size_t bucket(const GradusHotWaitDie2PLCold2PLHotKey& key, std::size_t row) const {
        std::size_t seed = GradusHotWaitDie2PLCold2PLHotKeyHash{}(key);
        return GradusHotWaitDie2PLCold2PLHotKeyHash::hash_combine(seed, row) % width;
    }

  private:
    std::size_t width;
    std::size_t depth;
    std::unique_ptr<std::atomic_uint64_t[]> counters;
};

struct GradusHotWaitDie2PLCold2PLHotSample {
    GradusHotWaitDie2PLCold2PLHotKey key;
    uint64_t partition_id;
    uint64_t counter;

    GradusHotWaitDie2PLCold2PLHotSample() : key(), partition_id(0), counter(0) {}
    GradusHotWaitDie2PLCold2PLHotSample(const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id, uint64_t counter)
        : key(key), partition_id(partition_id), counter(counter) {}
};

struct GradusHotWaitDie2PLCold2PLHotSampleCandidate {
    GradusHotWaitDie2PLCold2PLHotKey key;
    uint64_t partition_id;

    GradusHotWaitDie2PLCold2PLHotSampleCandidate() : key(), partition_id(0) {}
    GradusHotWaitDie2PLCold2PLHotSampleCandidate(const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id) : key(key), partition_id(partition_id) {}
};

class GradusHotWaitDie2PLCold2PLHotSampleRingBuffer {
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
        GradusHotWaitDie2PLCold2PLHotSampleCandidate sample;
        std::atomic<uint64_t> state;

        Slot() : sample(), state(make_state(0, SlotState::Consumed)) {}
        Slot(const Slot&) = delete;
        Slot& operator=(const Slot&) = delete;
    };

  public:
    explicit GradusHotWaitDie2PLCold2PLHotSampleRingBuffer(std::size_t capacity) : capacity(capacity), entries(capacity) {}

    void push(const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id) {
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

        slot.sample = GradusHotWaitDie2PLCold2PLHotSampleCandidate(key, partition_id);
        slot.state.store(make_state(index, SlotState::Full), std::memory_order_release);
        tail.store(index + 1, std::memory_order_release);
    }

    template <typename Callback> std::size_t drain_bounded(std::size_t max_items, Callback&& callback) {
        if (capacity == 0 || max_items == 0) {
            return 0;
        }

        std::vector<GradusHotWaitDie2PLCold2PLHotSampleCandidate> drained;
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

class GradusHotWaitDie2PLCold2PLHotSampler {
  public:
    GradusHotWaitDie2PLCold2PLHotSampler(GradusHotWaitDie2PLCold2PLHotSample* sample_buffer, std::size_t capacity, std::size_t sketch_width,
                     std::size_t sketch_depth)
        : capacity(capacity), sketch(sketch_width, sketch_depth), entries(sample_buffer) {
        CHECK(capacity == 0 || entries != nullptr);
    }

    uint64_t record_sample(const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id) {
        const auto counter = sketch.record(key);

        if (capacity == 0) {
            return counter;
        }

        auto position_it = positions.find(key);
        if (position_it != positions.end()) {
            entries[position_it->second] = GradusHotWaitDie2PLCold2PLHotSample(key, partition_id, counter);
            sift_down(position_it->second);
            return counter;
        }

        if (entry_count < capacity) {
            entries[entry_count] = GradusHotWaitDie2PLCold2PLHotSample(key, partition_id, counter);
            positions[key] = entry_count;
            sift_up(entry_count);
            ++entry_count;
            return counter;
        }

        if (counter <= entries[0].counter) {
            return counter;
        }

        positions.erase(entries[0].key);
        entries[0] = GradusHotWaitDie2PLCold2PLHotSample(key, partition_id, counter);
        positions[key] = 0;
        sift_down(0);
        return counter;
    }

    [[nodiscard]] std::size_t size() const { return entry_count; }

    [[nodiscard]] const GradusHotWaitDie2PLCold2PLHotSample* samples() const { return entries; }

    void clear() {
        entry_count = 0;
        positions.clear();
        sketch.clear();
    }

    void decay(double factor) {
        CHECK(factor >= 0 && factor <= 1);
        if (factor == 0) {
            clear();
            return;
        }
        for (std::size_t i = 0; i < entry_count; ++i) {
            entries[i].counter = static_cast<uint64_t>(static_cast<double>(entries[i].counter) * factor);
        }
        sketch.decay(factor);
    }

  private:
    static bool less_than(const GradusHotWaitDie2PLCold2PLHotSample& lhs, const GradusHotWaitDie2PLCold2PLHotSample& rhs) { return lhs.counter < rhs.counter; }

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
    GradusHotWaitDie2PLCold2PLCountMinSketch sketch;
    GradusHotWaitDie2PLCold2PLHotSample* entries = nullptr;
    std::size_t entry_count{0};
    std::unordered_map<GradusHotWaitDie2PLCold2PLHotKey, std::size_t, GradusHotWaitDie2PLCold2PLHotKeyHash> positions;
};

class GradusHotWaitDie2PLCold2PLHotSet {
  public:
    explicit GradusHotWaitDie2PLCold2PLHotSet(const std::size_t capacity_hint) : max_size_(capacity_hint) {
        if (capacity_hint > 0) {
            entries.reserve(capacity_hint);
        }
    }

    GradusHotWaitDie2PLCold2PLHotEntry* find(const GradusHotWaitDie2PLCold2PLHotKey& key) {
        auto it = entries.find(key);
        if (it == entries.end()) {
            return nullptr;
        }
        return &it->second;
    }

    bool contains_table(std::size_t table_id) const {
        CHECK(table_id < GradusHotWaitDie2PLCold2PLHotKey::TABLE_ID_LIMIT);
        return (table_id_mask & (uint32_t{1} << table_id)) != 0;
    }

    bool insert(const GradusHotWaitDie2PLCold2PLHotKey& key, const GradusHotWaitDie2PLCold2PLHotEntry& entry) {
        if (max_size_ == 0 || entries.size() >= max_size_) {
            return false;
        }
        auto [_, inserted] = entries.emplace(key, entry);
        if (!inserted) {
            return false;
        }
        table_id_mask |= uint32_t{1} << key.table_id;
        return true;
    }

    [[nodiscard]] std::size_t size() const { return entries.size(); }

  private:
    phmap::flat_hash_map<GradusHotWaitDie2PLCold2PLHotKey, GradusHotWaitDie2PLCold2PLHotEntry, GradusHotWaitDie2PLCold2PLHotKeyHash> entries;
    std::size_t max_size_{0};
    uint32_t table_id_mask{0};
};

struct GradusHotWaitDie2PLCold2PLHotCandidate {
    static constexpr std::size_t UNASSIGNED_SLOT = static_cast<std::size_t>(-1);

    GradusHotWaitDie2PLCold2PLHotKey key;
    uint64_t partition_id;
    uint64_t score;
    std::size_t owner;
    std::size_t slot;
};

class GradusHotWaitDie2PLCold2PLHotSharedState {
  public:
    static constexpr std::size_t MAX_HOSTS = 64;
    static constexpr std::size_t SAMPLE_BUFFER_COUNT = 2;

    GradusHotWaitDie2PLCold2PLHotSharedState(std::size_t host_num, std::size_t sample_capacity)
        : GradusHotWaitDie2PLCold2PLHotSharedState(host_num, sample_capacity, sample_capacity) {}

    GradusHotWaitDie2PLCold2PLHotSharedState(std::size_t host_num, std::size_t sample_capacity, std::size_t metadata_capacity)
        : host_num(host_num), sample_capacity(sample_capacity), metadata_capacity(metadata_capacity) {
        CHECK(host_num > 0 && host_num <= MAX_HOSTS);
        for (std::size_t i = 0; i < MAX_HOSTS; ++i) {
            for (std::size_t buffer_id = 0; buffer_id < SAMPLE_BUFFER_COUNT; ++buffer_id) {
                sample_offsets[i][buffer_id].store(0, std::memory_order_relaxed);
            }
            metadata_offsets[i].store(0, std::memory_order_relaxed);
            value_offset_offsets[i].store(0, std::memory_order_relaxed);
            sample_counts[i].store(0, std::memory_order_relaxed);
            published_sample_buffer_ids[i].store(0, std::memory_order_relaxed);
            sample_reuses[i].store(false, std::memory_order_relaxed);
            barrier_epochs[i].store(0, std::memory_order_relaxed);
        }
        for (std::size_t host = 0; host < host_num; ++host) {
            for (std::size_t buffer_id = 0; buffer_id < SAMPLE_BUFFER_COUNT; ++buffer_id) {
                auto* samples = CXLSWccAllocator<GradusHotWaitDie2PLCold2PLHotSample>::allocate(sample_capacity).get();
                for (std::size_t i = 0; i < this->sample_capacity; ++i) {
                    new (&samples[i]) GradusHotWaitDie2PLCold2PLHotSample();
                }
                set_sample_buffer(host, buffer_id, samples);
            }
            auto* metadata = CXLHWccAllocator<GradusHotWaitDie2PLCold2PLHotMetadata>::allocate(metadata_capacity).get();
            auto* value_offsets = CXLSWccAllocator<uint64_t>::allocate(metadata_capacity).get();
            for (std::size_t i = 0; i < metadata_capacity; ++i) {
                new (&metadata[i]) GradusHotWaitDie2PLCold2PLHotMetadata();
                value_offsets[i] = 0;
            }
            set_metadata_buffer(host, metadata);
            set_value_offset_buffer(host, value_offsets);
        }
    }

    GradusHotWaitDie2PLCold2PLHotSample* sample_buffer(std::size_t host_id, std::size_t buffer_id) const {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        auto offset = sample_offsets[host_id][buffer_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotWaitDie2PLCold2PLHotSample*>(cxl_offset_to_pointer(offset));
    }

    GradusHotWaitDie2PLCold2PLHotSample* published_sample_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        GradusHotWaitDie2PLCold2PLHelper::clflush(&published_sample_buffer_ids[host_id], sizeof(published_sample_buffer_ids[host_id]));
        const auto buffer_id = published_sample_buffer_ids[host_id].load(std::memory_order_acquire);
        return sample_buffer(host_id, buffer_id);
    }

    GradusHotWaitDie2PLCold2PLHotSample* sample_buffer(std::size_t host_id) const { return published_sample_buffer(host_id); }

    GradusHotWaitDie2PLCold2PLHotMetadata* metadata_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = metadata_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotWaitDie2PLCold2PLHotMetadata*>(cxl_offset_to_pointer(offset));
    }

    GradusHotWaitDie2PLCold2PLHotMetadata* metadata_slot(std::size_t host_id, std::size_t slot) const {
        CHECK(slot < metadata_capacity);
        return &metadata_buffer(host_id)[slot];
    }

    uint64_t* value_offset_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = value_offset_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<uint64_t*>(cxl_offset_to_pointer(offset));
    }

    uint64_t* value_offset_slot(std::size_t host_id, std::size_t slot) const {
        CHECK(slot < metadata_capacity);
        return &value_offset_buffer(host_id)[slot];
    }

    void publish_hot_slot(std::size_t host_id, std::size_t slot, bool valid, uint16_t ownership,
                          uint64_t value_offset) {
        auto* metadata = metadata_slot(host_id, slot);
        *metadata = GradusHotWaitDie2PLCold2PLHotMetadata(valid, valid ? ownership : 0);
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(metadata, sizeof(*metadata));

        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        *value_offset_ptr = valid ? value_offset : 0;
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(value_offset_ptr, sizeof(*value_offset_ptr));
    }

    uint64_t hot_value_offset(std::size_t host_id, std::size_t slot) const {
        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        GradusHotWaitDie2PLCold2PLHelper::clflush(value_offset_ptr, sizeof(*value_offset_ptr));
        return *value_offset_ptr;
    }

    void clear_hot_value_offset(std::size_t host_id, std::size_t slot) {
        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        *value_offset_ptr = 0;
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(value_offset_ptr, sizeof(*value_offset_ptr));
    }

    void publish_sample_buffer(std::size_t host_id, std::size_t buffer_id, std::size_t count) {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        CHECK(count <= sample_capacity);
        auto* buffer = sample_buffer(host_id, buffer_id);
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(buffer, sizeof(GradusHotWaitDie2PLCold2PLHotSample) * count);
        published_sample_buffer_ids[host_id].store(static_cast<uint8_t>(buffer_id), std::memory_order_release);
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(&published_sample_buffer_ids[host_id],
                                    sizeof(published_sample_buffer_ids[host_id]));
        sample_counts[host_id].store(count, std::memory_order_release);
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        sample_reuses[host_id].store(false, std::memory_order_release);
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
        GradusHotWaitDie2PLCold2PLHelper::sfence();
    }

    void publish_sample_buffer(std::size_t host_id, std::size_t count) {
        CHECK(host_id < host_num);
        GradusHotWaitDie2PLCold2PLHelper::clflush(&published_sample_buffer_ids[host_id], sizeof(published_sample_buffer_ids[host_id]));
        const auto buffer_id = published_sample_buffer_ids[host_id].load(std::memory_order_acquire);
        publish_sample_buffer(host_id, buffer_id, count);
    }

    bool publish_samples_or_reuse(std::size_t host_id, std::size_t buffer_id, GradusHotWaitDie2PLCold2PLHotSet* hotset,
                                  const GradusHotWaitDie2PLCold2PLHotSample* samples, std::size_t count, double reuse_difference_rate) {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        CHECK(count <= sample_capacity);
        CHECK(samples == sample_buffer(host_id, buffer_id));
        const bool can_reuse = samples_are_close_to_hotset(host_id, hotset, samples, count, reuse_difference_rate);
        publish_sample_buffer(host_id, buffer_id, count);
        if (can_reuse) {
            sample_reuses[host_id].store(true, std::memory_order_release);
            GradusHotWaitDie2PLCold2PLHelper::clwb(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
        }
        return can_reuse;
    }

    std::size_t sample_count(std::size_t host_id) const {
        CHECK(host_id < host_num);
        GradusHotWaitDie2PLCold2PLHelper::clflush(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        return sample_counts[host_id].load(std::memory_order_acquire);
    }

    bool all_hosts_reused_samples() const {
        for (std::size_t host = 0; host < host_num; ++host) {
            GradusHotWaitDie2PLCold2PLHelper::clflush(&sample_reuses[host], sizeof(sample_reuses[host]));
            if (!sample_reuses[host].load(std::memory_order_acquire)) {
                return false;
            }
        }
        return true;
    }

    template <typename Callback> void barrier(std::size_t host_id, uint64_t epoch, Callback&& while_waiting) {
        CHECK(host_id < host_num);
        barrier_epochs[host_id].store(epoch, std::memory_order_release);
        GradusHotWaitDie2PLCold2PLHelper::clwb_no_fence(&barrier_epochs[host_id], sizeof(barrier_epochs[host_id]));
        GradusHotWaitDie2PLCold2PLHelper::sfence();
        bool done = false;
        while (!done) {
            done = true;
            for (std::size_t i = 0; i < host_num; ++i) {
                GradusHotWaitDie2PLCold2PLHelper::clflush(&barrier_epochs[i], sizeof(barrier_epochs[i]));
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

    std::size_t sample_capacity_value() const { return sample_capacity; }

    std::size_t metadata_capacity_value() const { return metadata_capacity; }

  private:
    void set_sample_buffer(std::size_t host_id, std::size_t buffer_id, GradusHotWaitDie2PLCold2PLHotSample* samples) {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        sample_offsets[host_id][buffer_id].store(cxl_pointer_to_offset(samples), std::memory_order_release);
    }

    void set_metadata_buffer(std::size_t host_id, GradusHotWaitDie2PLCold2PLHotMetadata* metadata) {
        CHECK(host_id < host_num);
        metadata_offsets[host_id].store(cxl_pointer_to_offset(metadata), std::memory_order_release);
    }

    void set_value_offset_buffer(std::size_t host_id, uint64_t* value_offsets) {
        CHECK(host_id < host_num);
        value_offset_offsets[host_id].store(cxl_pointer_to_offset(value_offsets), std::memory_order_release);
    }

    bool samples_are_close_to_hotset(std::size_t host_id, GradusHotWaitDie2PLCold2PLHotSet* hotset, const GradusHotWaitDie2PLCold2PLHotSample* samples,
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
    std::size_t metadata_capacity;
    std::atomic<uint64_t> sample_offsets[MAX_HOSTS][SAMPLE_BUFFER_COUNT];
    std::atomic<uint64_t> metadata_offsets[MAX_HOSTS];
    std::atomic<uint64_t> value_offset_offsets[MAX_HOSTS];
    std::atomic<uint64_t> sample_counts[MAX_HOSTS];
    std::atomic<uint8_t> published_sample_buffer_ids[MAX_HOSTS];
    std::atomic<bool> sample_reuses[MAX_HOSTS];
    std::atomic<uint64_t> barrier_epochs[MAX_HOSTS];
};

class GradusHotWaitDie2PLCold2PLHotRuntime {
  public:
    GradusHotWaitDie2PLCold2PLHotRuntime(std::size_t worker_num, std::size_t sample_capacity, std::size_t sketch_width,
                     std::size_t sketch_depth, std::size_t sample_ring_capacity,
                     GradusHotWaitDie2PLCold2PLHotSharedState* gradus_hot_shared_state, std::size_t host_id)
        : worker_num(worker_num), last_rebuild_time(std::chrono::steady_clock::now()),
          gradus_hot_shared_state(gradus_hot_shared_state) {
        CHECK(worker_num <= MAX_WORKERS);
        for (std::size_t buffer_id = 0; buffer_id < GradusHotWaitDie2PLCold2PLHotSharedState::SAMPLE_BUFFER_COUNT; ++buffer_id) {
            samplers[buffer_id] =
                std::make_unique<GradusHotWaitDie2PLCold2PLHotSampler>(sample_buffer_for(gradus_hot_shared_state, host_id, buffer_id),
                                                   sample_capacity, sketch_width, sketch_depth);
        }
        sample_rings.reserve(worker_num);
        for (std::size_t i = 0; i < worker_num; ++i) {
            sample_rings.emplace_back(std::make_unique<GradusHotWaitDie2PLCold2PLHotSampleRingBuffer>(sample_ring_capacity));
        }
    }

    void enqueue_sample(std::size_t worker_id, const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id) {
        CHECK(worker_id < sample_rings.size());
        sample_rings[worker_id]->push(key, partition_id);
    }

    template <typename ContextType, typename DatabaseType, typename PartitionerType>
    void maybe_rebuild_hotset(const ContextType& context, const DatabaseType& db, const PartitionerType& partitioner) {
        if (gradus_hot_shared_state == nullptr || context.gradus_hotset_window_ms == 0
            || context.gradus_hotset_size == 0) {
            return;
        }
        drain_worker_sample_buffers_bounded(kNormalDrainBudget);

        const auto now = std::chrono::steady_clock::now();
        if (last_rebuild_time.time_since_epoch().count() != 0
            && std::chrono::duration_cast<std::chrono::milliseconds>(now - last_rebuild_time).count()
                   < static_cast<int64_t>(context.gradus_hotset_window_ms)) {
            return;
        }
        auto* shared_state = gradus_hot_shared_state;

        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });

        GradusHotWaitDie2PLCold2PLHotSet* old_hotset = current_hotset.load(std::memory_order_acquire);

        publish_active_sampler_or_reuse_and_rotate(context, *shared_state, old_hotset);
        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });
        if (shared_state->all_hosts_reused_samples()) {
            last_rebuild_time = std::chrono::steady_clock::now();
            return;
        }

        auto plan = choose_rebuild_plan(context, *shared_state, partitioner);
        const bool insert_only = can_insert_only(context, *shared_state, old_hotset, plan);
        if (!insert_only) {
            release_local_removed_slots(context, *shared_state, plan);
            shared_state->barrier(context.coordinator_id, next_rebuild_epoch(),
                                  [this] { drain_samples_while_waiting(); });
        }
        assign_slots(*shared_state, old_hotset, plan, insert_only);

        GradusHotWaitDie2PLCold2PLHotSet* target_hotset = nullptr;
        if (insert_only) {
            CHECK(old_hotset != nullptr);
            target_hotset = old_hotset;
        } else {
            target_hotset = build_replacement_hotset_with_retained(context, old_hotset, plan.retained);
        }

        block_local_workers();
        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });

        initialize_inserted_hot_slots(context, db, *shared_state, plan.inserted);
        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });

        insert_initialized_candidates(*shared_state, target_hotset, plan.inserted);
        publish_rebuild_result(old_hotset, target_hotset, std::move(plan), insert_only);
        last_rebuild_time = std::chrono::steady_clock::now();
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

    GradusHotWaitDie2PLCold2PLHotSet* hotset() const { return current_hotset.load(std::memory_order_acquire); }

    void shutdown_rebuild_thread(std::size_t coordinator_id) {
        if (gradus_hot_shared_state == nullptr) {
            return;
        }
        gradus_hot_shared_state->barrier(coordinator_id, std::numeric_limits<uint64_t>::max(),
                                         [] { __builtin_ia32_pause(); });
    }

  private:
    static constexpr std::size_t MAX_WORKERS = 256;
    static constexpr std::size_t kNormalDrainBudget = 10240;
    static constexpr std::size_t kBarrierDrainBudget = 1024;

    struct RebuildPlan {
        std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> retained;
        std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> inserted;
        std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> removed;
    };

    struct HotSlotSnapshot {
        std::size_t owner;
        std::size_t slot;
        bool valid;
        uint16_t ownership;
        uint64_t value_offset;
    };

    using SampleScoreMap = std::unordered_map<GradusHotWaitDie2PLCold2PLHotKey, std::pair<uint64_t, uint64_t>, GradusHotWaitDie2PLCold2PLHotKeyHash>;

    GradusHotWaitDie2PLCold2PLHotSampler& active_sampler() {
        CHECK(active_sampler_id < samplers.size());
        CHECK(samplers[active_sampler_id] != nullptr);
        return *samplers[active_sampler_id];
    }

    const GradusHotWaitDie2PLCold2PLHotSampler& active_sampler() const {
        CHECK(active_sampler_id < samplers.size());
        CHECK(samplers[active_sampler_id] != nullptr);
        return *samplers[active_sampler_id];
    }

    void record_sample(const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id) {
        active_sampler().record_sample(key, partition_id);
    }

    std::size_t drain_worker_sample_buffers_bounded(std::size_t max_items) {
        std::size_t drained = 0;
        for (auto& ring : sample_rings) {
            if (drained >= max_items) {
                break;
            }
            drained += ring->drain_bounded(max_items - drained, [this](const GradusHotWaitDie2PLCold2PLHotSampleCandidate& sample) {
                this->record_sample(sample.key, sample.partition_id);
            });
        }
        return drained;
    }

    void drain_samples_while_waiting() {
        drain_worker_sample_buffers_bounded(kBarrierDrainBudget);
        __builtin_ia32_pause();
    }

    uint64_t next_rebuild_epoch() { return current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1; }

    template <typename ContextType>
    void publish_active_sampler_or_reuse_and_rotate(const ContextType& context, GradusHotWaitDie2PLCold2PLHotSharedState& shared_state,
                                                    GradusHotWaitDie2PLCold2PLHotSet* old_hotset) {
        const auto published_sampler_id = active_sampler_id;
        auto& published_sampler = active_sampler();
        shared_state.publish_samples_or_reuse(context.coordinator_id, published_sampler_id, old_hotset,
                                              published_sampler.samples(), published_sampler.size(),
                                              context.gradus_hotset_reuse_difference_rate);
        active_sampler_id = (active_sampler_id + 1) % GradusHotWaitDie2PLCold2PLHotSharedState::SAMPLE_BUFFER_COUNT;
        active_sampler().clear();
    }

    SampleScoreMap collect_and_merge_published_samples(const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state) const {
        SampleScoreMap key_partitions;
        key_partitions.reserve(shared_state.hosts() * shared_state.sample_capacity_value());

        for (std::size_t host = 0; host < shared_state.hosts(); ++host) {
            const GradusHotWaitDie2PLCold2PLHotSample* buffer = shared_state.published_sample_buffer(host);
            const auto count = std::min(shared_state.sample_count(host), shared_state.sample_capacity_value());
            for (std::size_t i = 0; i < count; ++i) {
                const auto& sample = buffer[i];
                auto [it, inserted] = key_partitions.try_emplace(sample.key, std::make_pair(sample.partition_id, 0));
                CHECK(inserted || it->second.first == sample.partition_id);
                it->second.second += sample.counter;
            }
        }

        return key_partitions;
    }

    static bool candidate_key_less(const GradusHotWaitDie2PLCold2PLHotCandidate& lhs, const GradusHotWaitDie2PLCold2PLHotCandidate& rhs) {
        return lhs.key < rhs.key;
    }

    static void sort_candidates_by_key(std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& candidates) {
        std::sort(candidates.begin(), candidates.end(), candidate_key_less);
    }

    static std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> merge_candidates_by_key(const std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& lhs,
                                                                   const std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& rhs) {
        DCHECK(std::is_sorted(lhs.begin(), lhs.end(), candidate_key_less));
        DCHECK(std::is_sorted(rhs.begin(), rhs.end(), candidate_key_less));

        std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> candidates;
        candidates.reserve(lhs.size() + rhs.size());

        std::size_t lhs_pos = 0;
        std::size_t rhs_pos = 0;
        while (lhs_pos < lhs.size() || rhs_pos < rhs.size()) {
            if (rhs_pos == rhs.size()) {
                candidates.push_back(lhs[lhs_pos++]);
                continue;
            }
            if (lhs_pos == lhs.size()) {
                candidates.push_back(rhs[rhs_pos++]);
                continue;
            }

            if (candidate_key_less(lhs[lhs_pos], rhs[rhs_pos])) {
                candidates.push_back(lhs[lhs_pos++]);
            } else {
                candidates.push_back(rhs[rhs_pos++]);
            }
        }

        return candidates;
    }

    template <typename ContextType, typename PartitionerType>
    std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> build_sorted_sampled_candidates(const ContextType& context,
                                                                    const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state,
                                                                    const PartitionerType& partitioner,
                                                                    const SampleScoreMap& key_partitions) const {
        const auto hotset_capacity =
            std::min(context.gradus_hotset_size, shared_state.hosts() * shared_state.metadata_capacity_value());

        std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> sampled_candidates;
        sampled_candidates.reserve(key_partitions.size());
        for (const auto& [key, partition_info] : key_partitions) {
            const auto owner = partitioner.master_coordinator(partition_info.first);
            CHECK(owner < shared_state.hosts());
            sampled_candidates.push_back(GradusHotWaitDie2PLCold2PLHotCandidate{key, partition_info.first, partition_info.second, owner,
                                                            GradusHotWaitDie2PLCold2PLHotCandidate::UNASSIGNED_SLOT});
        }

        std::sort(sampled_candidates.begin(), sampled_candidates.end(), [](const auto& lhs, const auto& rhs) {
            if (lhs.score != rhs.score) {
                return lhs.score > rhs.score;
            }
            return lhs.key < rhs.key;
        });
        std::vector<std::size_t> accepted_by_owner(shared_state.hosts(), 0);
        std::size_t accepted_count = 0;
        for (std::size_t i = 0; i < sampled_candidates.size() && accepted_count < hotset_capacity; ++i) {
            auto& candidate = sampled_candidates[i];
            if (accepted_by_owner[candidate.owner] >= shared_state.metadata_capacity_value()) {
                continue;
            }
            ++accepted_by_owner[candidate.owner];
            if (accepted_count != i) {
                sampled_candidates[accepted_count] = std::move(candidate);
            }
            ++accepted_count;
        }
        sampled_candidates.resize(accepted_count);
        sort_candidates_by_key(sampled_candidates);
        return sampled_candidates;
    }

    RebuildPlan build_rebuild_plan_from_sampled(const std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& sampled_candidates,
                                                const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state) const {
        DCHECK(std::is_sorted(sampled_candidates.begin(), sampled_candidates.end(), candidate_key_less));
        DCHECK(std::is_sorted(cached_hot_candidates.begin(), cached_hot_candidates.end(), candidate_key_less));
        for (const auto& candidate : cached_hot_candidates) {
            DCHECK(candidate.owner < shared_state.hosts());
            DCHECK(candidate.slot < shared_state.metadata_capacity_value());
        }

        RebuildPlan plan;
        plan.retained.reserve(sampled_candidates.size());
        plan.inserted.reserve(sampled_candidates.size());
        plan.removed.reserve(cached_hot_candidates.size());

        std::size_t sampled_pos = 0;
        std::size_t cached_pos = 0;
        while (sampled_pos < sampled_candidates.size() || cached_pos < cached_hot_candidates.size()) {
            if (cached_pos == cached_hot_candidates.size()) {
                plan.inserted.push_back(sampled_candidates[sampled_pos++]);
                continue;
            }
            if (sampled_pos == sampled_candidates.size()) {
                plan.removed.push_back(cached_hot_candidates[cached_pos++]);
                continue;
            }

            const auto& sampled_candidate = sampled_candidates[sampled_pos];
            const auto& cached_candidate = cached_hot_candidates[cached_pos];
            if (sampled_candidate.key < cached_candidate.key) {
                plan.inserted.push_back(sampled_candidate);
                ++sampled_pos;
            } else if (cached_candidate.key < sampled_candidate.key) {
                plan.removed.push_back(cached_candidate);
                ++cached_pos;
            } else {
                auto retained_candidate = cached_candidate;
                CHECK(retained_candidate.owner == sampled_candidate.owner);
                retained_candidate.partition_id = sampled_candidate.partition_id;
                retained_candidate.score = sampled_candidate.score;
                plan.retained.push_back(retained_candidate);
                ++sampled_pos;
                ++cached_pos;
            }
        }
        return plan;
    }

    template <typename ContextType, typename PartitionerType>
    RebuildPlan choose_rebuild_plan(const ContextType& context, const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state,
                                    const PartitionerType& partitioner) {
        auto key_partitions = collect_and_merge_published_samples(shared_state);
        auto sampled_candidates = build_sorted_sampled_candidates(context, shared_state, partitioner, key_partitions);
        return build_rebuild_plan_from_sampled(sampled_candidates, shared_state);
    }

    template <typename ContextType>
    bool can_insert_only(const ContextType& context, const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state, GradusHotWaitDie2PLCold2PLHotSet* old_hotset,
                         const RebuildPlan& plan) const {
        if (old_hotset == nullptr) {
            return false;
        }

        const auto hotset_capacity =
            std::min(context.gradus_hotset_size, shared_state.hosts() * shared_state.metadata_capacity_value());
        const auto union_size = plan.retained.size() + plan.inserted.size() + plan.removed.size();
        if (union_size >= hotset_capacity) {
            return false;
        }

        std::array<std::size_t, GradusHotWaitDie2PLCold2PLHotSharedState::MAX_HOSTS> next_slot_by_owner{};
        for (const auto& candidate : cached_hot_candidates) {
            next_slot_by_owner[candidate.owner] = std::max(next_slot_by_owner[candidate.owner], candidate.slot + 1);
        }

        for (std::size_t owner = 0; owner < shared_state.hosts(); ++owner) {
            std::size_t inserted_count = 0;
            for (const auto& candidate : plan.inserted) {
                if (candidate.owner == owner) {
                    ++inserted_count;
                }
            }
            if (next_slot_by_owner[owner] + inserted_count > shared_state.metadata_capacity_value()) {
                return false;
            }
        }

        return true;
    }

    void assign_slots(const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state, GradusHotWaitDie2PLCold2PLHotSet* old_hotset, RebuildPlan& plan,
                      bool insert_only) const {
        if (insert_only) {
            CHECK(old_hotset != nullptr);
            std::array<std::size_t, GradusHotWaitDie2PLCold2PLHotSharedState::MAX_HOSTS> next_slot_by_owner{};
            for (const auto& candidate : cached_hot_candidates) {
                CHECK(candidate.owner < shared_state.hosts());
                CHECK(candidate.slot < shared_state.metadata_capacity_value());
                next_slot_by_owner[candidate.owner] =
                    std::max(next_slot_by_owner[candidate.owner], candidate.slot + 1);
            }
            for (auto& candidate : plan.inserted) {
                CHECK(candidate.slot == GradusHotWaitDie2PLCold2PLHotCandidate::UNASSIGNED_SLOT);
                candidate.slot = next_slot_by_owner[candidate.owner]++;
                CHECK(candidate.slot < shared_state.metadata_capacity_value());
            }
            return;
        }

        std::array<std::size_t, GradusHotWaitDie2PLCold2PLHotSharedState::MAX_HOSTS> inserted_count_by_owner{};
        for (const auto& candidate : plan.inserted) {
            CHECK(candidate.owner < shared_state.hosts());
            ++inserted_count_by_owner[candidate.owner];
        }
        for (std::size_t owner = 0; owner < shared_state.hosts(); ++owner) {
            CHECK(inserted_count_by_owner[owner] <= count_free_slots_for_owner(shared_state, owner));
        }

        std::array<std::size_t, GradusHotWaitDie2PLCold2PLHotSharedState::MAX_HOSTS> start_slot_by_owner{};
        std::array<std::size_t, GradusHotWaitDie2PLCold2PLHotSharedState::MAX_HOSTS> current_slot_by_owner{};

        auto allocate_free_slot = [&](std::size_t owner) {
            CHECK(owner < shared_state.hosts());
            CHECK(shared_state.metadata_capacity_value() > 0);
            const auto start_slot = start_slot_by_owner[owner];
            auto& current_slot = current_slot_by_owner[owner];
            do {
                const auto slot = current_slot;
                current_slot = (current_slot + 1) % shared_state.metadata_capacity_value();
                if (shared_state.hot_value_offset(owner, slot) == 0) {
                    return slot;
                }
            } while (current_slot != start_slot);

            CHECK(false) << "no free GradusHotWaitDie2PLCold2PL hot slot for owner " << owner;
            return GradusHotWaitDie2PLCold2PLHotCandidate::UNASSIGNED_SLOT;
        };

        for (auto& candidate : plan.inserted) {
            CHECK(candidate.slot == GradusHotWaitDie2PLCold2PLHotCandidate::UNASSIGNED_SLOT);
            candidate.slot = allocate_free_slot(candidate.owner);
            CHECK(candidate.slot < shared_state.metadata_capacity_value());
        }
    }

    template <typename ContextType>
    void release_local_removed_slots(const ContextType& context, GradusHotWaitDie2PLCold2PLHotSharedState& shared_state,
                                     const RebuildPlan& plan) const {
        for (const auto& candidate : plan.removed) {
            CHECK(candidate.owner < shared_state.hosts());
            CHECK(candidate.slot < shared_state.metadata_capacity_value());
            if (candidate.owner == context.coordinator_id) {
                shared_state.clear_hot_value_offset(candidate.owner, candidate.slot);
            }
        }
        GradusHotWaitDie2PLCold2PLHelper::sfence();
    }

    std::size_t count_free_slots_for_owner(const GradusHotWaitDie2PLCold2PLHotSharedState& shared_state, std::size_t owner) const {
        CHECK(owner < shared_state.hosts());
        std::size_t free_slots = 0;
        for (std::size_t slot = 0; slot < shared_state.metadata_capacity_value(); ++slot) {
            if (shared_state.hot_value_offset(owner, slot) == 0) {
                ++free_slots;
            }
        }
        return free_slots;
    }

    template <typename ContextType>
    GradusHotWaitDie2PLCold2PLHotSet* build_replacement_hotset_with_retained(const ContextType& context, GradusHotWaitDie2PLCold2PLHotSet* old_hotset,
                                                         const std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& retained) const {
        auto* new_hotset = new GradusHotWaitDie2PLCold2PLHotSet(context.gradus_hotset_size);
        for (const auto& candidate : retained) {
            if (!insert_retained_entry(new_hotset, old_hotset, candidate)) {
                delete new_hotset;
                CHECK(false) << "failed to insert retained hot candidate";
            }
        }
        return new_hotset;
    }

    bool insert_retained_entry(GradusHotWaitDie2PLCold2PLHotSet* new_hotset, GradusHotWaitDie2PLCold2PLHotSet* old_hotset,
                               const GradusHotWaitDie2PLCold2PLHotCandidate& candidate) const {
        CHECK(new_hotset != nullptr);
        CHECK(old_hotset != nullptr);
        auto* old_entry = old_hotset->find(candidate.key);
        CHECK(old_entry != nullptr);
        return new_hotset->insert(candidate.key, *old_entry);
    }

    void block_local_workers() {
        blocked_workers.store(0, std::memory_order_release);
        blocking.store(true, std::memory_order_release);
        while (blocked_workers.load(std::memory_order_acquire) < worker_num) {
            drain_samples_while_waiting();
        }
    }

    template <typename ContextType, typename DatabaseType>
    HotSlotSnapshot make_inserted_hot_slot_snapshot_from_owner(const ContextType& context, const DatabaseType& db,
                                                               const GradusHotWaitDie2PLCold2PLHotCandidate& candidate) {
        CHECK(candidate.owner == context.coordinator_id);

        bool valid = false;
        uint16_t ownership = 0;
        uint64_t value_offset = 0;

        auto* table = db.find_table(candidate.key.table_id, candidate.partition_id);
        CHECK(table != nullptr);
        auto [meta, data] = table->search(candidate.key.key_buffer.data());
        if (meta == nullptr || data == nullptr) {
            return HotSlotSnapshot{candidate.owner, candidate.slot, false, 0, 0};
        }

        auto& lmeta = *static_cast<GradusHotWaitDie2PLCold2PLMetadataLocal*>(meta);
        std::unique_lock lg(lmeta);
        if (!lmeta.is_valid()) {
            return HotSlotSnapshot{candidate.owner, candidate.slot, false, 0, 0};
        }
        valid = true;
        value_offset = cxl_pointer_to_offset(data);
        GradusHotWaitDie2PLCold2PLHelper::clwb(data, table->value_size());
        ownership = lmeta.get_ownership();
        lmeta.set_shared();
        lmeta.clear_ownership();
        return HotSlotSnapshot{candidate.owner, candidate.slot, valid, ownership, value_offset};
    }

    template <typename DatabaseType>
    void release_remote_cached_ownership(const DatabaseType& db, const GradusHotWaitDie2PLCold2PLHotKey& key, uint64_t partition_id) {
        auto* table = db.find_table(key.table_id, partition_id);
        CHECK(table != nullptr);
        auto [meta, data] = table->search(key.key_buffer.data());
        if (meta == nullptr) {
            return;
        }

        auto& rmeta = *static_cast<GradusHotWaitDie2PLCold2PLMetadataRemote*>(meta);
        std::unique_lock latch(rmeta);
        if (!rmeta.is_valid()) {
            return;
        }

        const auto ownership = rmeta.get_ownership();
        if (ownership >= GradusHotWaitDie2PLCold2PLMetadataRemote::Ownership::SHARED) {
            if (data != nullptr) {
                GradusHotWaitDie2PLCold2PLHelper::clwb(data, table->value_size());
            }
            rmeta.set_ownership(GradusHotWaitDie2PLCold2PLMetadataRemote::Ownership::NONE);
        }
    }

    template <typename ContextType, typename DatabaseType>
    void initialize_inserted_hot_slots(const ContextType& context, const DatabaseType& db,
                                       GradusHotWaitDie2PLCold2PLHotSharedState& shared_state,
                                       const std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& inserted) {
        std::vector<HotSlotSnapshot> owned_slot_snapshots;
        owned_slot_snapshots.reserve(inserted.size());

        for (const auto& candidate : inserted) {
            if (candidate.owner == context.coordinator_id) {
                owned_slot_snapshots.push_back(make_inserted_hot_slot_snapshot_from_owner(context, db, candidate));
            } else {
                release_remote_cached_ownership(db, candidate.key, candidate.partition_id);
            }
        }

        for (const auto& slot : owned_slot_snapshots) {
            shared_state.publish_hot_slot(slot.owner, slot.slot, slot.valid, slot.ownership, slot.value_offset);
        }
        GradusHotWaitDie2PLCold2PLHelper::sfence();
    }

    bool insert_shared_slot(GradusHotWaitDie2PLCold2PLHotSharedState& shared_state, GradusHotWaitDie2PLCold2PLHotSet* hotset,
                            const GradusHotWaitDie2PLCold2PLHotCandidate& candidate) const {
        auto* metadata = shared_state.metadata_slot(candidate.owner, candidate.slot);
        if (!metadata->is_valid()) {
            return false;
        }
        const auto value_offset = shared_state.hot_value_offset(candidate.owner, candidate.slot);
        void* value = cxl_offset_to_pointer(value_offset);
        if (!hotset->insert(candidate.key, GradusHotWaitDie2PLCold2PLHotEntry(metadata, value))) {
            CHECK(false) << "failed to insert initialized hot candidate";
        }
        return true;
    }

    void insert_initialized_candidates(GradusHotWaitDie2PLCold2PLHotSharedState& shared_state, GradusHotWaitDie2PLCold2PLHotSet* hotset,
                                       std::vector<GradusHotWaitDie2PLCold2PLHotCandidate>& inserted) const {
        CHECK(hotset != nullptr);
        std::size_t initialized_count = 0;
        for (auto& candidate : inserted) {
            if (insert_shared_slot(shared_state, hotset, candidate)) {
                inserted[initialized_count++] = candidate;
            }
        }
        inserted.resize(initialized_count);
    }

    std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> final_candidates_for_cache(RebuildPlan&& plan, bool insert_only) const {
        if (insert_only) {
            return merge_candidates_by_key(cached_hot_candidates, plan.inserted);
        }

        return merge_candidates_by_key(plan.retained, plan.inserted);
    }

    void publish_rebuild_result(GradusHotWaitDie2PLCold2PLHotSet* old_hotset, GradusHotWaitDie2PLCold2PLHotSet* new_hotset, RebuildPlan&& plan,
                                bool insert_only) {
        current_hotset.store(new_hotset, std::memory_order_release);
        blocking.store(false, std::memory_order_release);
        if (old_hotset != nullptr && old_hotset != new_hotset) {
            delete old_hotset;
        }
        cached_hot_candidates = final_candidates_for_cache(std::move(plan), insert_only);
    }

    static GradusHotWaitDie2PLCold2PLHotSample* sample_buffer_for(GradusHotWaitDie2PLCold2PLHotSharedState* gradus_hot_shared_state, std::size_t host_id,
                                              std::size_t buffer_id) {
        CHECK(gradus_hot_shared_state != nullptr);
        return gradus_hot_shared_state->sample_buffer(host_id, buffer_id);
    }

    std::size_t worker_num;
    std::array<std::unique_ptr<GradusHotWaitDie2PLCold2PLHotSampler>, GradusHotWaitDie2PLCold2PLHotSharedState::SAMPLE_BUFFER_COUNT> samplers;
    std::size_t active_sampler_id{0};
    std::vector<std::unique_ptr<GradusHotWaitDie2PLCold2PLHotSampleRingBuffer>> sample_rings;
    std::chrono::steady_clock::time_point last_rebuild_time{};
    std::atomic<uint64_t> current_epoch{0};
    std::atomic<bool> blocking{false};
    std::atomic<std::size_t> blocked_workers{0};
    std::atomic<GradusHotWaitDie2PLCold2PLHotSet*> current_hotset{nullptr};
    GradusHotWaitDie2PLCold2PLHotSharedState* gradus_hot_shared_state = nullptr;
    std::vector<GradusHotWaitDie2PLCold2PLHotCandidate> cached_hot_candidates;
};

class GradusHotWaitDie2PLCold2PLHotRebuildThread {
  public:
    template <typename DatabaseType, typename ContextType>
    GradusHotWaitDie2PLCold2PLHotRebuildThread(std::size_t coordinator_id, DatabaseType& db, ContextType& context) {
        const auto thread_id = context.worker_num + context.io_thread_num + 1;
        const auto coordinator_num = context.coordinator_num;
        auto partitioner = std::shared_ptr<Partitioner>(
            PartitionerFactory::create_partitioner(context.partitioner, coordinator_id, context.coordinator_num)
                .release());
        run_loop = [this, &db, &context, partitioner, thread_id, coordinator_num, coordinator_id] {
            init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 2, thread_id, coordinator_num,
                                           coordinator_id);
            LOG(INFO) << "GradusHotWaitDie2PLCold2PL hotset rebuild thread starts.";

            while (!stop_requested.load(std::memory_order_acquire)) {
                auto* runtime = static_cast<GradusHotWaitDie2PLCold2PLHotRuntime*>(context.gradus_hot_runtime);
                if (runtime != nullptr && !partitioner->is_backup()) {
                    runtime->maybe_rebuild_hotset(context, db, *partitioner);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            if (auto* runtime = static_cast<GradusHotWaitDie2PLCold2PLHotRuntime*>(context.gradus_hot_runtime); runtime != nullptr) {
                runtime->shutdown_rebuild_thread(coordinator_id);
            }

            auto* runtime = static_cast<GradusHotWaitDie2PLCold2PLHotRuntime*>(context.gradus_hot_runtime);
            LOG(INFO) << "GradusHotWaitDie2PLCold2PL hotset rebuild thread exits. final hotset size: "
                      << (runtime != nullptr && runtime->hotset() != nullptr ? runtime->hotset()->size() : 0)
                      << ", capacity: " << context.gradus_hotset_size;
        };
    }

    GradusHotWaitDie2PLCold2PLHotRebuildThread(const GradusHotWaitDie2PLCold2PLHotRebuildThread&) = delete;
    GradusHotWaitDie2PLCold2PLHotRebuildThread& operator=(const GradusHotWaitDie2PLCold2PLHotRebuildThread&) = delete;

    ~GradusHotWaitDie2PLCold2PLHotRebuildThread() {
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
template <> struct hash<star::GradusHotWaitDie2PLCold2PLHotKey> {
    size_t operator()(const star::GradusHotWaitDie2PLCold2PLHotKey& k) const { return star::GradusHotWaitDie2PLCold2PLHotKeyHash{}(k); }
};
} // namespace std
