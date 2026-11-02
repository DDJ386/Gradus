#pragma once

#include <atomic>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>

#include "common/CXLMemory.h"
#include <glog/logging.h>

namespace star {

struct TwoPLPashaLogEntry {
    enum class Operation : uint8_t { Insert = 1, Remove = 2 };
    static constexpr uint32_t max_key_size = 256;

    std::atomic<uint64_t> published_sequence{0};
    uint8_t operation{0};
    uint8_t reserved[3]{0, 0, 0};
    uint32_t table_id{0};
    uint32_t partition_id{0};
    uint32_t key_size{0};
    uint64_t metadata_offset{0};
    uint64_t payload_offset{0};
};

struct TwoPLPashaLogSharedLog {
    static constexpr uint64_t root_index = 9;
    // Keep the journal bounded while retaining enough history for a benchmark
    // interval; this is allocated directly from the shared CXL arena.
    static constexpr uint64_t capacity = 1ull << 12;

    std::atomic<uint64_t> next_sequence{1};
    std::atomic_flag append_lock = ATOMIC_FLAG_INIT;
    TwoPLPashaLogEntry entries[capacity];
    uint64_t payload_slots_offset{0};
};

inline TwoPLPashaLogSharedLog* init_two_pl_pasha_log_shared_log(std::size_t coordinator_id) {
    if (coordinator_id == 0) {
        auto* log = CXLHWccAllocator<TwoPLPashaLogSharedLog>::allocate(1).get();
        CHECK(log != nullptr);
        new (log) TwoPLPashaLogSharedLog();
        auto payload_slots = CXLSWccAllocator<std::array<uint8_t, TwoPLPashaLogEntry::max_key_size>>::allocate(
            TwoPLPashaLogSharedLog::capacity);
        CHECK(payload_slots.get() != nullptr);
        CHECK(cxlalloc_pointer_to_offset(payload_slots.get(), &log->payload_slots_offset));
        commit_shared_data_initialization(TwoPLPashaLogSharedLog::root_index, log);
        return log;
    }
    return reinterpret_cast<TwoPLPashaLogSharedLog*>(
        wait_and_retrieve_cxl_shared_data(TwoPLPashaLogSharedLog::root_index));
}

inline uint64_t append_two_pl_pasha_log(TwoPLPashaLogSharedLog* log,
                                        TwoPLPashaLogEntry::Operation operation,
                                        uint32_t table_id,
                                        uint32_t partition_id,
                                        const void* key,
                                        uint32_t key_size,
                                        const void* metadata) {
    CHECK_LE(key_size, TwoPLPashaLogEntry::max_key_size);
    // Serializing publication keeps the fixed-size entry safe when migration
    // callbacks from multiple workers append concurrently.
    while (log->append_lock.test_and_set(std::memory_order_acquire)) {
    }
    const uint64_t sequence = log->next_sequence.load(std::memory_order_relaxed);
    log->next_sequence.store(sequence + 1, std::memory_order_relaxed);
    auto& entry = log->entries[sequence % TwoPLPashaLogSharedLog::capacity];
    entry.operation = static_cast<uint8_t>(operation);
    entry.table_id = table_id;
    entry.partition_id = partition_id;
    entry.key_size = key_size;
    entry.metadata_offset = 0;
    entry.payload_offset = 0;
    if (metadata != nullptr)
        CHECK(cxlalloc_pointer_to_offset(metadata, &entry.metadata_offset));
    auto* payload_slots = reinterpret_cast<std::array<uint8_t, TwoPLPashaLogEntry::max_key_size>*>(
        cxl_offset_to_pointer(log->payload_slots_offset));
    const uint64_t slot = sequence % TwoPLPashaLogSharedLog::capacity;
    std::memcpy(payload_slots[slot].data(), key, key_size);
    CHECK(cxlalloc_pointer_to_offset(payload_slots[slot].data(), &entry.payload_offset));
    entry.published_sequence.store(sequence, std::memory_order_release);
    log->append_lock.clear(std::memory_order_release);
    return sequence;
}

template <typename ReplayFn>
inline void replay_two_pl_pasha_log(TwoPLPashaLogSharedLog* log,
                                    uint64_t& cursor,
                                    ReplayFn&& replay) {
    const uint64_t tail = log->next_sequence.load(std::memory_order_acquire);
    const uint64_t oldest = tail > TwoPLPashaLogSharedLog::capacity
                                ? tail - TwoPLPashaLogSharedLog::capacity
                                : 1;
    if (cursor + 1 < oldest)
        cursor = oldest - 1; // reader fell behind; resume from the oldest retained record
    while (cursor + 1 < tail) {
        const uint64_t sequence = cursor + 1;
        auto& entry = log->entries[sequence % TwoPLPashaLogSharedLog::capacity];
        if (entry.published_sequence.load(std::memory_order_acquire) != sequence)
            break;
        replay(entry);
        cursor = sequence;
    }
}

} // namespace star
