#pragma once

#include <cstddef>
#include <memory>
#include <unordered_map>
#include <vector>

#include "glog/logging.h"

namespace star {

class ValueBufferPool {
  public:
    static constexpr std::size_t kBatchSize = 16;

    static ValueBufferPool& local() {
        thread_local ValueBufferPool pool;
        return pool;
    }

    void* allocate(std::size_t value_size) {
        CHECK_GT(value_size, 0);

        auto& size_class = buffers[value_size];
        if (size_class.free_buffers.empty()) {
            refill(value_size, size_class);
        }

        void* value = size_class.free_buffers.back();
        size_class.free_buffers.pop_back();
        return value;
    }

    void release(std::size_t value_size, void* value) {
        CHECK_GT(value_size, 0);
        CHECK(value != nullptr);

        auto& size_class = buffers[value_size];
        size_class.free_buffers.push_back(value);
    }

    std::size_t free_buffer_count_for_test(std::size_t value_size) const {
        auto iter = buffers.find(value_size);
        if (iter == buffers.end()) {
            return 0;
        }
        return iter->second.free_buffers.size();
    }

  private:
    struct SizeClass {
        std::vector<std::unique_ptr<char[]>> owned_buffers;
        std::vector<void*> free_buffers;
    };

    static void refill(std::size_t value_size, SizeClass& size_class) {
        size_class.owned_buffers.reserve(size_class.owned_buffers.size() + kBatchSize);
        size_class.free_buffers.reserve(size_class.free_buffers.size() + kBatchSize);
        for (std::size_t i = 0; i < kBatchSize; ++i) {
            auto buffer = std::make_unique<char[]>(value_size);
            size_class.free_buffers.push_back(buffer.get());
            size_class.owned_buffers.push_back(std::move(buffer));
        }
    }

    std::unordered_map<std::size_t, SizeClass> buffers;
};

} // namespace star
