#pragma once

#include <cstdint>
#include <pthread.h>

#include "protocol/Pasha/MigrationManager.h"

namespace star {

struct GradusMetadataLocal {
    GradusMetadataLocal()
        : wts(0), rts(0), owner(0), is_migrated(false), migrated_row(nullptr), is_valid(false) {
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

struct GradusMetadataShared {
    GradusMetadataShared()
        : wts(0), rts(0), owner(0), ref_cnt(0), is_valid(false), scc_meta(0),
          is_next_key_real(false) {
        pthread_spin_init(&latch, PTHREAD_PROCESS_SHARED);
    }

    void lock() { pthread_spin_lock(&latch); }
    void unlock() { pthread_spin_unlock(&latch); }

    pthread_spinlock_t latch;

    uint64_t wts{0};
    uint64_t rts{0};
    uint64_t owner{0};

    uint64_t ref_cnt{0};

    bool is_valid{false};

    char migration_policy_meta[MigrationManager::migration_policy_meta_size];

    uint64_t scc_meta{0};

    bool is_next_key_real{false};
};

inline uint64_t GradusMetadataLocalInit(bool is_tuple_valid = true) {
    auto lmeta = new GradusMetadataLocal();
    lmeta->is_valid = is_tuple_valid;
    return reinterpret_cast<uint64_t>(lmeta);
}

class MetaInitFuncGradus {
  public:
    uint64_t operator()(bool is_tuple_valid = true) {
        return GradusMetadataLocalInit(is_tuple_valid);
    }
};

} // namespace star
