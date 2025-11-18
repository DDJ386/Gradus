#pragma once

#include <cstdint>
#include <pthread.h>
namespace star {
struct TwoPLMetadata {
    TwoPLMetadata() : tid(0), is_valid(false) {
        // this spinlock will only be shared within a single process
        pthread_spin_init(&latch, PTHREAD_PROCESS_PRIVATE);
    }

    void lock() { pthread_spin_lock(&latch); }

    void unlock() { pthread_spin_unlock(&latch); }

    pthread_spinlock_t latch;

    uint64_t tid{0};

    bool is_valid{false};
};

inline uint64_t TwoPLMetadataInit(bool is_tuple_valid = true) {
    auto lmeta = new TwoPLMetadata();
    lmeta->is_valid = is_tuple_valid;
    return reinterpret_cast<uint64_t>(lmeta);
}

class MetaInitFuncTwoPL {
  public:
    uint64_t operator()(bool is_tuple_valid = true) { return TwoPLMetadataInit(is_tuple_valid); }
};
} // namespace star