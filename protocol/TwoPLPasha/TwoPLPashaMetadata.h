#pragma once

#include <atomic>
#include <cstdint>
#include <boost/interprocess/offset_ptr.hpp>


#include "cxlalloc.h"
#include "protocol/Pasha/MigrationManager.h"
namespace star {
struct TwoPLPashaSharedDataSCC {
    TwoPLPashaSharedDataSCC() : tid(0), flags(0), ref_cnt(0) {}

    static constexpr int valid_flag_index = 0;

    bool get_flag(int flag_index) { return (flags & (1 << flag_index)) != 0; }

    void set_flag(int flag_index) {
        flags |= (1 << flag_index); // Set the specific bit to 1
    }

    void clear_flag(int flag_index) {
        flags &= ~(1 << flag_index); // Clear the specific bit to 0
    }

    uint64_t tid{0};

    // is_valid
    uint8_t flags{0};

    // multi-host transaction accessing a cxl row would increase its reference
    // count by 1 a migrated row can only be moved out if its ref_cnt == 0
    // TODO: should be removed ultimately
    uint8_t ref_cnt{0};

    // migration policy metadata - keep it here to maintain compatibility with
    // LRU
    // TODO: should be moved to HWcc ultimately
    char migration_policy_meta[MigrationManager::migration_policy_meta_size];

    // Row values are allocated in CXL by the table storage. Migration only
    // changes ownership metadata, so keep a pointer to that existing value.
    boost::interprocess::offset_ptr<char> data{nullptr};
};

struct TwoPLPashaMetadataLocal {
    TwoPLPashaMetadataLocal()
        : tid(0), is_valid(false), is_migrated(false), is_data_modified_since_moved_out(true),
          migrated_row(nullptr), scc_data(nullptr) {
        // this spinlock will only be shared within a single process
        pthread_spin_init(&latch, PTHREAD_PROCESS_PRIVATE);
    }

    void lock() { pthread_spin_lock(&latch); }

    void unlock() { pthread_spin_unlock(&latch); }

    pthread_spinlock_t latch;

    uint64_t tid{0};

    bool is_valid{false};

    bool is_migrated{false};

    bool is_data_modified_since_moved_out{true}; // conservatively set this as true by default

    char* migrated_row{nullptr};

    TwoPLPashaSharedDataSCC* scc_data{nullptr};
};

struct TwoPLPashaMetadataShared {
    TwoPLPashaMetadataShared(TwoPLPashaSharedDataSCC* scc_data) {
        uint64_t scc_data_cxl_offset = 0;

        bool ret = cxlalloc_pointer_to_offset(scc_data, &scc_data_cxl_offset);
        DCHECK(ret == true);
        CHECK(scc_data_cxl_offset <= SCC_DATA_MASK);
        atomic_word.store(scc_data_cxl_offset << SCC_DATA_OFFSET, std::memory_order_release);
    }

    void lock() {
    retry:
        uint64_t v_before_lock = atomic_word.load(std::memory_order_acquire);
        uint64_t v_after_lock = (v_before_lock | (LATCH_BIT_MASK << LATCH_BIT_OFFSET));

        if ((v_before_lock & (LATCH_BIT_MASK << LATCH_BIT_OFFSET)) == 0) {
            if (atomic_word.compare_exchange_strong(v_before_lock, v_after_lock)) {
                return;
            } else {
                goto retry;
            }
        } else {
            goto retry;
        }
    }

    void unlock() {
        // nobody can modify this atomic word without acquiring the latch
        // so it is safe to just do regular store instead compare_and_swap
        uint64_t v_before_unlock = atomic_word.load(std::memory_order_acquire);
        uint64_t v_after_unlock = (v_before_unlock & ~(LATCH_BIT_MASK << LATCH_BIT_OFFSET));
        DCHECK(((v_before_unlock & (LATCH_BIT_MASK << LATCH_BIT_OFFSET)) != 0) == true);

        atomic_word.store(v_after_unlock, std::memory_order_release);
    }

    TwoPLPashaSharedDataSCC* get_scc_data() {
        uint64_t scc_data_cxl_offset =
            atomic_word.load(std::memory_order_acquire) & (SCC_DATA_MASK << SCC_DATA_OFFSET);
        void* scc_data_ptr = cxlalloc_offset_to_pointer(scc_data_cxl_offset);

        return reinterpret_cast<TwoPLPashaSharedDataSCC*>(scc_data_ptr);
    }

    // next-key information
    bool get_next_key_real_bit() { return is_bit_set(is_next_key_real_bit_index); }

    void set_next_key_real_bit() { set_bit(is_next_key_real_bit_index); }

    void clear_next_key_real_bit() { clear_bit(is_next_key_real_bit_index); }

    bool get_prev_key_real_bit() { return is_bit_set(is_prev_key_real_bit_index); }

    void set_prev_key_real_bit() { set_bit(is_prev_key_real_bit_index); }

    void clear_prev_key_real_bit() { clear_bit(is_prev_key_real_bit_index); }

    // Function to set a bit at a given position in the bitmap
    void set_bit(uint64_t bit_index) {
        uint64_t orig_atomic_word = atomic_word.load(std::memory_order_acquire);
        atomic_word.store(orig_atomic_word | (1ull << bit_index),
                          std::memory_order_release); // Set the specific bit to 1
    }

    // Function to clear a bit at a given position in the bitmap
    void clear_bit(uint64_t bit_index) {
        uint64_t orig_atomic_word = atomic_word.load(std::memory_order_acquire);
        atomic_word.store(orig_atomic_word & ~(1ull << bit_index),
                          std::memory_order_release); // Clear the specific bit to 0
    }

    // Function to check if a bit is set (returns true if set, false if clear)
    bool is_bit_set(uint64_t bit_index) {
        return (atomic_word.load(std::memory_order_acquire) & (1ull << bit_index)) != 0;
    }

    // read lock
    uint64_t get_reader_count() {
        return (atomic_word.load(std::memory_order_acquire) >> READ_LOCK_BITS_OFFSET)
               & READ_LOCK_BITS_MASK;
    }

    void set_reader_count(uint64_t reader_count) {
        uint64_t orig_atomic_word = atomic_word.load(std::memory_order_acquire);
        orig_atomic_word &= ~(READ_LOCK_BITS_MASK << READ_LOCK_BITS_OFFSET);
        orig_atomic_word += (reader_count << READ_LOCK_BITS_OFFSET);
        atomic_word.store(orig_atomic_word, std::memory_order_release);
    }

    void increase_reader_count() {
        uint64_t orig_atomic_word = atomic_word.load(std::memory_order_acquire);
        orig_atomic_word += (1ull << READ_LOCK_BITS_OFFSET);
        atomic_word.store(orig_atomic_word, std::memory_order_release);
    }

    void decrease_reader_count() {
        uint64_t orig_atomic_word = atomic_word.load(std::memory_order_acquire);
        orig_atomic_word -= (1ull << READ_LOCK_BITS_OFFSET);
        atomic_word.store(orig_atomic_word, std::memory_order_release);
    }

    uint64_t get_reader_count_max() { return READ_LOCK_BITS_MASK; }

    // write lock
    bool is_write_locked() { return is_bit_set(WRITE_LOCK_BIT_OFFSET); }

    void set_write_locked() { set_bit(WRITE_LOCK_BIT_OFFSET); }

    void clear_write_locked() { clear_bit(WRITE_LOCK_BIT_OFFSET); }

    bool is_data_modified_since_moved_in() {
        return is_bit_set(is_data_modified_since_moved_in_bit_index);
    }

    void set_is_data_modified_since_moved_in() {
        set_bit(is_data_modified_since_moved_in_bit_index);
    }

    void clear_is_data_modified_since_moved_in() {
        clear_bit(is_data_modified_since_moved_in_bit_index);
    }

    // SCC
    void clear_all_scc_bits() {
        uint64_t orig_atomic_word = atomic_word.load(std::memory_order_acquire);
        atomic_word.store(orig_atomic_word & ~(SCC_BITS_MASK << SCC_BITS_OFFSET),
                          std::memory_order_release); // Clear the specific bit to 0
    }

    void set_scc_bit(uint64_t host_id) { set_bit(host_id + SCC_BITS_OFFSET); }

    static constexpr int LATCH_BIT_OFFSET = 63;
    static constexpr uint64_t LATCH_BIT_MASK = 0x1ull;

    static constexpr int SCC_DATA_OFFSET = 0;
    static constexpr uint64_t SCC_DATA_MASK = 0x1fffffffffull;

    static constexpr int SCC_BITS_OFFSET = 47;
    static constexpr uint64_t SCC_BITS_MASK = 0xffffull;

    static constexpr int READ_LOCK_BITS_OFFSET = 42;
    static constexpr uint64_t READ_LOCK_BITS_MASK = 0x1full;

    static constexpr int WRITE_LOCK_BIT_OFFSET = 41;
    static constexpr uint64_t WRITE_LOCK_BIT_MASK = 0x1ull;

    static constexpr int is_data_modified_since_moved_in_bit_index = 40;

    static constexpr int scc_bits_base_index = 47;
    static constexpr int scc_bits_num = 8;

    static constexpr int is_next_key_real_bit_index = 39;
    static constexpr int is_prev_key_real_bit_index = 38;
    static constexpr int second_chance_bit_index = 37;

    // bit 63: latch bit
    // bit 62 - 47: software cache-coherence metadata
    // bit 46 - 42: read lock bits
    // bit 41 - 41: write lock bit
    // bit 40 - 40: is_data_modified_since_moved_in
    // bit 39 - 38: is_next_key_real, is_prev_key_real
    // bit 37 - 37: second chance bit
    // bit 36 - 0: scc_data - enough for referencing 128 GB shared CXL memory
    std::atomic<uint64_t> atomic_word{0};
};

inline uint64_t TwoPLPashaMetadataLocalInit(bool is_tuple_valid) {
    auto lmeta = new TwoPLPashaMetadataLocal();
    lmeta->is_valid = is_tuple_valid;
    return reinterpret_cast<uint64_t>(lmeta);
}

class MetaInitFuncTwoPLPasha {
  public:
    uint64_t operator()(bool is_tuple_valid = true) {
        return TwoPLPashaMetadataLocalInit(is_tuple_valid);
    }
};
} // namespace star
