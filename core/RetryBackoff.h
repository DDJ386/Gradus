#pragma once

#include <chrono>
#include <cstdint>
#include <thread>

namespace star {

template <class Progress> void sleep_while_processing_requests(uint64_t sleep_time_us, Progress&& progress) {
    const auto sleep_until = std::chrono::steady_clock::now() + std::chrono::microseconds(sleep_time_us);
    while (std::chrono::steady_clock::now() < sleep_until) {
        progress();
        std::this_thread::sleep_for(std::chrono::microseconds(1));
    }
}

} // namespace star
