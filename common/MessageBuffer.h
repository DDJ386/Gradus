#pragma once

#include "common/Message.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>

#include <glog/logging.h>

namespace star {

struct alignas(64) MessageBufferControl {
    alignas(64) std::atomic<std::uint64_t> enqueue_pos{0};
    alignas(64) std::atomic<std::uint64_t> dequeue_pos{0};
};

namespace message_buffer_detail {

inline void check_entry_layout(std::size_t entry_size, std::size_t entry_num) {
    CHECK_GT(entry_num, 0);
    CHECK_GE(entry_size, sizeof(std::atomic<std::uint64_t>) + Message::kHeaderSize);
    CHECK_EQ(entry_size % alignof(std::atomic<std::uint64_t>), 0);
}

inline std::size_t align_up(std::size_t value, std::size_t alignment) {
    CHECK_GT(alignment, 0);
    return (value + alignment - 1) / alignment * alignment;
}

inline void check_layout(const void* control_memory,
                         const std::byte* slots,
                         std::size_t entry_size,
                         std::size_t entry_num) {
    CHECK(control_memory != nullptr);
    CHECK(slots != nullptr);
    check_entry_layout(entry_size, entry_num);
    CHECK_EQ(reinterpret_cast<std::uintptr_t>(control_memory) % alignof(MessageBufferControl), 0);
    CHECK_EQ(reinterpret_cast<std::uintptr_t>(slots) % alignof(std::atomic<std::uint64_t>), 0);
}

} // namespace message_buffer_detail

class MessageBuffer {
  public:
    MessageBuffer(MessageBufferControl& control,
                  std::byte* slots,
                  std::size_t entry_size,
                  std::size_t entry_num)
        : control_(&control), slots_(slots), entry_size_(entry_size), entry_num_(entry_num) {
        check_layout();
    }

    bool try_push(const Message& message) {
        CHECK(message.validate());
        CHECK_LE(message.size(), message_capacity());

        auto position = control_->enqueue_pos.load(std::memory_order_relaxed);
        while (true) {
            const auto generation = position / entry_num_;
            auto& sequence = slot_sequence(position);
            const auto observed = sequence.load(std::memory_order_acquire);
            if (observed == 2 * generation) {
                if (control_->enqueue_pos.compare_exchange_weak(
                        position, position + 1, std::memory_order_relaxed)) {
                    std::memcpy(slot_data(position), message.data(), message.size());
                    sequence.store(2 * generation + 1, std::memory_order_release);
                    return true;
                }
                continue;
            }
            if (control_->enqueue_pos.load(std::memory_order_relaxed) == position) {
                return false;
            }
            position = control_->enqueue_pos.load(std::memory_order_relaxed);
        }
    }

    bool try_pop(Message& message) {
        auto position = control_->dequeue_pos.load(std::memory_order_relaxed);
        while (true) {
            const auto generation = position / entry_num_;
            auto& sequence = slot_sequence(position);
            const auto observed = sequence.load(std::memory_order_acquire);
            if (observed == 2 * generation + 1) {
                if (control_->dequeue_pos.compare_exchange_weak(
                        position, position + 1, std::memory_order_relaxed)) {
                    const auto size = Message::encoded_size(slot_data(position), message_capacity());
                    CHECK_GE(size, Message::kHeaderSize);
                    CHECK(message.assign_bytes(slot_data(position), size));
                    sequence.store(2 * generation + 2, std::memory_order_release);
                    return true;
                }
                continue;
            }
            if (control_->dequeue_pos.load(std::memory_order_relaxed) == position) {
                return false;
            }
            position = control_->dequeue_pos.load(std::memory_order_relaxed);
        }
    }

    std::size_t approximate_size() const {
        const auto enqueue = control_->enqueue_pos.load(std::memory_order_relaxed);
        const auto dequeue = control_->dequeue_pos.load(std::memory_order_relaxed);
        return std::min<std::uint64_t>(enqueue - dequeue, entry_num_);
    }

    std::size_t capacity() const { return entry_num_; }
    std::size_t message_capacity() const { return entry_size_ - sizeof(std::atomic<std::uint64_t>); }

  private:
    void check_layout() const {
        message_buffer_detail::check_layout(control_, slots_, entry_size_, entry_num_);
    }

    std::byte* slot(std::uint64_t position) const { return slots_ + (position % entry_num_) * entry_size_; }

    std::atomic<std::uint64_t>& slot_sequence(std::uint64_t position) const {
        return *std::launder(reinterpret_cast<std::atomic<std::uint64_t>*>(slot(position)));
    }

    char* slot_data(std::uint64_t position) const {
        return reinterpret_cast<char*>(slot(position) + sizeof(std::atomic<std::uint64_t>));
    }

    MessageBufferControl* control_;
    std::byte* slots_;
    std::size_t entry_size_;
    std::size_t entry_num_;
};

inline MessageBuffer construct_message_buffer(void* control_memory,
                                              std::byte* slots,
                                              std::size_t entry_size,
                                              std::size_t entry_num) {
    message_buffer_detail::check_layout(control_memory, slots, entry_size, entry_num);

    auto* control = std::construct_at(reinterpret_cast<MessageBufferControl*>(control_memory));
    for (std::size_t i = 0; i < entry_num; ++i) {
        std::construct_at(reinterpret_cast<std::atomic<std::uint64_t>*>(slots + i * entry_size), 0);
    }
    return MessageBuffer(*control, slots, entry_size, entry_num);
}

inline MessageBuffer attach_message_buffer(void* control_memory,
                                           std::byte* slots,
                                           std::size_t entry_size,
                                           std::size_t entry_num) {
    message_buffer_detail::check_layout(control_memory, slots, entry_size, entry_num);
    auto* control = std::launder(reinterpret_cast<MessageBufferControl*>(control_memory));
    return MessageBuffer(*control, slots, entry_size, entry_num);
}

inline std::size_t message_buffer_slots_offset() {
    return message_buffer_detail::align_up(
        sizeof(MessageBufferControl), alignof(std::atomic<std::uint64_t>));
}

inline std::byte* message_buffer_slots(void* storage) {
    CHECK(storage != nullptr);
    return static_cast<std::byte*>(storage) + message_buffer_slots_offset();
}

inline std::size_t message_buffer_storage_size(std::size_t entry_size, std::size_t entry_num) {
    message_buffer_detail::check_entry_layout(entry_size, entry_num);
    return message_buffer_detail::align_up(
        message_buffer_slots_offset() + entry_size * entry_num,
        alignof(MessageBufferControl));
}

static_assert(std::atomic<std::uint64_t>::is_always_lock_free);

} // namespace star
