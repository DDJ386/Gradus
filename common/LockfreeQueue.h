//
// Created by Yi Lu on 8/29/18.
//

#pragma once

#include "glog/logging.h"
#include <boost/lockfree/spsc_queue.hpp>
#include <thread>

namespace star {

template <class T, std::size_t N = 102400>
class LockfreeQueue : public boost::lockfree::spsc_queue<T, boost::lockfree::capacity<N>> {
  public:
    using element_type = T;
    using base_type = boost::lockfree::spsc_queue<T, boost::lockfree::capacity<N>>;

    void push(const T& value) {
        while (base_type::write_available() == 0) {
            std::this_thread::yield();
        }
        bool ok = base_type::push(value);
        CHECK(ok);
    }

    void wait_till_non_empty() {
        while (base_type::empty()) {
            std::this_thread::yield();
        }
    }

    auto capacity() { return N; }

  private:
    void nop_pause() { __asm volatile("pause" : :); }
};
} // namespace star
