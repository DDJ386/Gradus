#pragma once
#include <cstdint>
#include <pthread.h>

namespace star {

struct SundialMetadata {
    SundialMetadata() : wts(0), rts(0), owner(0), is_valid(false) {
        // this spinlock will only be shared within a single process
        pthread_spin_init(&latch, PTHREAD_PROCESS_PRIVATE);
    }

    void lock() { pthread_spin_lock(&latch); }

    void unlock() { pthread_spin_unlock(&latch); }

    pthread_spinlock_t latch;

    uint64_t wts{0};
    uint64_t rts{0};
    uint64_t owner{0};
    // std::list<LockWaiterMeta*> waitlist;

    bool is_valid{false};
};

inline uint64_t SundialMetadataInit(bool is_tuple_valid = true) {
    auto lmeta = new SundialMetadata();
    lmeta->is_valid = is_tuple_valid;
    return reinterpret_cast<uint64_t>(lmeta);
}

class MetaInitFuncSundial {
  public:
    uint64_t operator()(bool is_tuple_valid = true) { return SundialMetadataInit(is_tuple_valid); }
};

} // namespace star