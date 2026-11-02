//
// Created by Yi Lu on 7/14/18.
//

#pragma once

#include <atomic>
#include <ostream>

namespace star {
class SpinLock {
  public:
    // constructors
    SpinLock() = default;

    SpinLock(const SpinLock&) = delete;            // non construction-copyable
    SpinLock& operator=(const SpinLock&) = delete; // non copyable

    // Modifiers
    bool try_lock() { return !lock_.test_and_set(std::memory_order_acquire); }

    void lock() {
        while (true) {
            if (try_lock()) {
                return;
            }
            while (lock_.test(std::memory_order_relaxed)) {
                __builtin_ia32_pause();
            }
        }
    }

    bool is_locked() const { return lock_.test(std::memory_order_relaxed); }

    void unlock() { lock_.clear(std::memory_order_release); }

    // friend declaration
    friend std::ostream& operator<<(std::ostream&, const SpinLock&);

  private:
    std::atomic_flag lock_ = ATOMIC_FLAG_INIT;
};
} // namespace star
