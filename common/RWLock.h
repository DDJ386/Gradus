#pragma once

#include <atomic>
#include <cstdint>

namespace star {
class RWLock {
  public:
    RWLock() = default;

    RWLock(const RWLock&) = delete;
    RWLock& operator=(const RWLock&) = delete;

    bool try_lock_shared() {
        uint8_t state = state_.load(std::memory_order_relaxed);

        while ((state & WRITTER_BIT) == 0) {
            if ((state & READER_MASK) == READER_MASK) {
                return false;
            }

            const uint8_t next = state + 1;
            if (state_.compare_exchange_weak(state, next, std::memory_order_acquire, std::memory_order_relaxed)) {
                return true;
            }
        }

        return false;
    }

    void lock_shared() {
        while (!try_lock_shared()) {
            while (state_.load(std::memory_order_relaxed) & WRITTER_BIT) {
                __builtin_ia32_pause();
            }
        }
    }

    void unlock_shared() { state_.fetch_sub(1, std::memory_order_release); }

    bool is_shared_locked() const { return (state_.load(std::memory_order_relaxed) & READER_MASK) != 0; }

    bool is_exclusive_locked() const { return (state_.load(std::memory_order_relaxed) & WRITTER_BIT) != 0; }

    bool is_locked() const { return state_.load(std::memory_order_relaxed) != 0; }

    bool try_lock() {
        uint8_t expected = 0;
        return state_.compare_exchange_strong(expected, WRITTER_BIT, std::memory_order_acquire,
                                              std::memory_order_relaxed);
    }

    void lock() {
        if (try_lock()) {
            return;
        }

        while (true) {
            uint8_t expected = state_.load(std::memory_order_relaxed);

            if ((expected & WRITTER_BIT) == 0) {
                const uint8_t next = expected | WRITTER_BIT;
                if (state_.compare_exchange_weak(expected, next, std::memory_order_acquire,
                                                 std::memory_order_relaxed)) {
                    break;
                }
            } else {
                __builtin_ia32_pause();
            }
        }

        while ((state_.load(std::memory_order_acquire) & READER_MASK) != 0) {
            __builtin_ia32_pause();
        }
    }

    void unlock() { state_.store(0, std::memory_order_release); }

    std::size_t reader_count() const { return state_.load(std::memory_order_relaxed) & READER_MASK; }

  private:
    static constexpr uint8_t WRITTER_BIT = 0x80;
    static constexpr uint8_t READER_MASK = 0x7f;

    std::atomic<uint8_t> state_{0};
};
} // namespace star