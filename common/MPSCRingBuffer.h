//
// Created by Yibo Huang on 8/8/24.
//

#pragma once

#include "common/CXLMemory.h"
#include "common/Message.h"
#include <algorithm>
#include <atomic>
#include <boost/interprocess/offset_ptr.hpp>
#include <cstddef>
#include <cstdint>
#include <glog/logging.h>
#include <stddef.h>
#include <vector>
#include <x86intrin.h>

namespace star {

class MPSCRingBuffer {
  public:
    struct alignas(64) Entry {
        uint32_t remaining_size;
        uint32_t dequeue_offset;
        std::atomic<bool> is_ready;
        cxl_vector<uint8_t, CXLCCType::SWcc> data;
        Entry() = default;
        Entry(uint64_t entry_struct_size)
            : remaining_size(0), dequeue_offset(0), is_ready(false),
              data(cxl_vector<uint8_t, CXLCCType::SWcc>(entry_struct_size)) {}
    };

    MPSCRingBuffer(uint64_t entry_buffer_size, uint64_t entry_num)
        : head(0), tail(0), count(0), entries_buffer(entry_num) {
        DCHECK(entry_num > 0) << "Invalid entry_num";
        for (auto& entry : entries_buffer) {
            entry.data.reserve(entry_buffer_size);
        }

        LOG(INFO) << "entry_struct_size: " << entry_buffer_size << " entry_num: " << entry_num;

        LOG(INFO) << "Entries buffer allocated at " << entries_buffer.begin().base().get();
    }

    MPSCRingBuffer(const MPSCRingBuffer&) = delete;
    MPSCRingBuffer& operator=(const MPSCRingBuffer&) = delete;

    uint64_t size() { return std::min(count.load(std::memory_order_relaxed), entries_buffer.size()); }

    bool is_empty() { return count.load(std::memory_order_relaxed) == 0; }

    uint64_t send(char* data, uint64_t data_size) {
        while (enqueue(data, data_size) != true)
            ;
        return data_size;
    }

    uint64_t recv(char* buffer, uint64_t buffer_size) {
        if (is_empty())
            return 0;

        uint64_t data_size = dequeue(buffer, buffer_size);
        return data_size;
    }

    uint64_t get_entry_num() { return entries_buffer.size(); }

    uint64_t get_entry_size() { return entries_buffer[0].data.capacity(); }

  private:
    bool enqueue(char* data, uint64_t data_size) {
        uint64_t entry_num = entries_buffer.size();

        // try to gain access to the queue
        uint64_t cur_count = count.fetch_add(1, std::memory_order_acquire);
        if (cur_count >= entry_num) {
            // back off since queue is full
            count.fetch_sub(1, std::memory_order_relaxed);
            return false;
        }

        // gain exclusive access to the entry
        uint64_t cur_tail = tail.fetch_add(1, std::memory_order_relaxed);
        uint64_t next_tail = cur_tail + 1;

        // Wrap tail into [0, entry_num) to prevent unbounded growth.
        while (next_tail >= entry_num)
            tail.compare_exchange_weak(next_tail, next_tail % entry_num, std::memory_order_relaxed);
        cur_tail %= entry_num;

        Entry& entry = entries_buffer[cur_tail];

        // copy the data to the target endpoint's receive queue
        entry.data.assign(data, data + data_size);

        // flush the buffer to ensure the data is written back to memory
        clwb(entry.data.data(), data_size);

        entry.remaining_size = data_size;
        entry.dequeue_offset = 0;

        // mark the entry as ready
        entry.is_ready.store(true, std::memory_order_release);

        return true;
    }

    uint64_t dequeue(char* data_buffer, uint64_t buffer_size) {
        uint64_t cur_head = 0, cur_tail = 0;
        uint64_t dequeue_size = 0;
        uint64_t entry_num = entries_buffer.size();

        if (buffer_size == 0 || is_empty())
            return 0;

        cur_head = head.load(std::memory_order_relaxed);

        Entry& entry = entries_buffer[cur_head];

        // wait for the entry to be ready
        while (entry.is_ready.load(std::memory_order_acquire) != true)
            ;

        // only dequeue part of the data if the buffer is not large enough
        if (buffer_size < entry.remaining_size)
            dequeue_size = buffer_size;
        else
            dequeue_size = entry.remaining_size;

        // partial dequeue is not supported for now
        DCHECK(dequeue_size == entry.remaining_size) << "Partial dequeue is not supported";

        // memcpy the data to the user-provided buffer and update the metadata
        clflush(entry.data.data(), dequeue_size);
        std::copy(entry.data.begin() + entry.dequeue_offset,
                  entry.data.begin() + entry.dequeue_offset + dequeue_size,
                  data_buffer);
        entry.dequeue_offset += dequeue_size;
        entry.remaining_size -= dequeue_size;

        if (entry.remaining_size == 0) {
            /* reset metadata */
            entry.dequeue_offset = 0;

            /* mark it as not ready */
            entry.is_ready.store(false, std::memory_order_relaxed);

            /* increase head by 1 */
            head.store((cur_head + 1) % entry_num, std::memory_order_relaxed);

            /* reduce count by 1 */
            count.fetch_sub(1, std::memory_order_release);
        }

        return dequeue_size;
    }

    static constexpr uint64_t cacheline_size = 64;

    inline void clflush(const void* addr, uint64_t len) {
        /*
         * Loop through cache-line-size (typically 64B) aligned chunks
         * covering the given range.
         */
        for (uint64_t ptr = (uint64_t)addr & ~(cacheline_size - 1); ptr < (uint64_t)addr + len; ptr += cacheline_size) {
            _mm_clflushopt((void*)ptr);
        }

        // make sure clflush completes before memcpy
        _mm_sfence();
    }

    inline void clwb(const void* addr, uint64_t len) {
        /*
         * Loop through cache-line-size (typically 64B) aligned chunks
         * covering the given range.
         */
        for (uint64_t ptr = (uint64_t)addr & ~(cacheline_size - 1); ptr < (uint64_t)addr + len; ptr += cacheline_size) {
            _mm_clwb((void*)ptr);
        }

        // make sure clwb completes before memcpy
        _mm_sfence();
    }

    std::atomic<uint64_t> head;
    std::atomic<uint64_t> tail;
    std::atomic<uint64_t> count;
    cxl_vector<Entry, CXLCCType::SWcc> entries_buffer;
};

} // namespace star
