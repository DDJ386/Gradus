#pragma once

#include <cstdint>
#include <pthread.h>

#include "protocol/Pasha/MigrationManager.h"

namespace star {

struct SundialPashaMetadataLocal {
    SundialPashaMetadataLocal()
        : wts(0), rts(0), owner(0), is_migrated(false), migrated_row(nullptr), is_valid(false) {
        // this spinlock will only be shared within a single process
        pthread_spin_init(&latch, PTHREAD_PROCESS_PRIVATE);
    }

    void lock() { pthread_spin_lock(&latch); }

    void unlock() { pthread_spin_unlock(&latch); }

    pthread_spinlock_t latch;

    uint64_t wts{0};
    uint64_t rts{0};
    uint64_t owner{0};

    bool is_migrated{false};
    char* migrated_row{nullptr};

    bool is_valid{false};
};

struct SundialPashaMetadataShared {
    SundialPashaMetadataShared()
        : wts(0), rts(0), owner(0), ref_cnt(0), is_valid(false), scc_meta(0),
          is_next_key_real(false) {
        // this spinlock will be shared between multiple processes
        pthread_spin_init(&latch, PTHREAD_PROCESS_SHARED);
    }

    void lock() { pthread_spin_lock(&latch); }

    void unlock() { pthread_spin_unlock(&latch); }

    pthread_spinlock_t latch;

    uint64_t wts{0};
    uint64_t rts{0};
    uint64_t owner{0};

    // multi-host transaction accessing a cxl row would increase its reference
    // count by 1 a migrated row can only be moved out if its ref_cnt == 0
    uint64_t ref_cnt{0};

    // a migrated tuple can be invalid if it is deleted or migrated out
    bool is_valid{false};

    // migration policy metadata
    char migration_policy_meta[MigrationManager::migration_policy_meta_size]; // directly embed it
                                                                              // here to avoid extra
                                                                              // cxlalloc_malloc

    // software cache-coherence metadata
    uint64_t scc_meta{0}; // directly embed it here to avoid extra cxlalloc_malloc

    // next-key information
    bool is_next_key_real{false};
};

inline uint64_t SundialPashaMetadataLocalInit(bool is_tuple_valid = true) {
    auto lmeta = new SundialPashaMetadataLocal();
    lmeta->is_valid = is_tuple_valid;
    return reinterpret_cast<uint64_t>(lmeta);
}

class MetaInitFuncSundialPasha {
  public:
    uint64_t operator()(bool is_tuple_valid = true) {
        return SundialPashaMetadataLocalInit(is_tuple_valid);
    }
};
} // namespace star