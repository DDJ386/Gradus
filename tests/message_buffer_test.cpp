#include "common/MessageBuffer.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <thread>
#include <vector>

#include <glog/logging.h>

using namespace star;

namespace {

class BufferFixture {
  public:
    BufferFixture(std::size_t entry_size, std::size_t entry_num)
        : entry_size(entry_size), entry_num(entry_num), storage((entry_size * entry_num + 7) / 8),
          buffer(construct_message_buffer(control_storage.data(),
                                          reinterpret_cast<std::byte*>(storage.data()),
                                          entry_size,
                                          entry_num)) {}

    std::size_t entry_size;
    std::size_t entry_num;
    alignas(MessageBufferControl) std::array<std::byte, sizeof(MessageBufferControl)> control_storage{};
    std::vector<std::uint64_t> storage;
    MessageBuffer buffer;
};

Message message_with_id(std::uint64_t id, std::size_t extra_payload = 0) {
    auto message = Message::direct(0, 0, 1, 0, 1, 2, 3);
    message.append_bytes(&id, sizeof(id));
    std::vector<char> padding(extra_payload, static_cast<char>(id));
    message.append_bytes(padding.data(), padding.size());
    return message;
}

std::uint64_t message_id(const Message& message) {
    auto decoder = message.decoder();
    std::uint64_t id = 0;
    decoder.read_n_bytes(&id, sizeof(id));
    return id;
}

void test_capacity_one_full_empty_and_wraparound() {
    BufferFixture fixture(64, 1);
    Message output;

    CHECK(!fixture.buffer.try_pop(output));
    for (std::uint64_t id = 0; id < 100; ++id) {
        auto input = message_with_id(id);
        CHECK(fixture.buffer.try_push(input));
        CHECK(!fixture.buffer.try_push(input));
        CHECK(fixture.buffer.try_pop(output));
        CHECK_EQ(message_id(output), id);
        CHECK(!fixture.buffer.try_pop(output));
    }
}

void test_non_power_of_two_capacity_is_fifo() {
    BufferFixture fixture(64, 3);
    Message output;

    for (std::uint64_t round = 0; round < 100; ++round) {
        for (std::uint64_t i = 0; i < 3; ++i) {
            auto input = message_with_id(round * 3 + i);
            CHECK(fixture.buffer.try_push(input));
        }
        CHECK_EQ(fixture.buffer.approximate_size(), 3);
        for (std::uint64_t i = 0; i < 3; ++i) {
            CHECK(fixture.buffer.try_pop(output));
            CHECK_EQ(message_id(output), round * 3 + i);
        }
    }
}

void test_accepts_message_at_exact_slot_capacity() {
    BufferFixture fixture(64, 2);
    const auto payload_size = fixture.buffer.message_capacity() - Message::kHeaderSize - sizeof(std::uint64_t);
    auto input = message_with_id(42, payload_size);
    Message output;

    CHECK_EQ(input.size(), fixture.buffer.message_capacity());
    CHECK(fixture.buffer.try_push(input));
    CHECK(fixture.buffer.try_pop(output));
    CHECK_EQ(output.size(), input.size());
    CHECK_EQ(std::memcmp(output.data(), input.data(), input.size()), 0);
}

void test_private_copy_survives_public_slot_reuse() {
    BufferFixture public_buffer(64, 1);
    BufferFixture private_buffer(64, 1);
    auto original = message_with_id(11, 8);
    Message transfer;

    CHECK(public_buffer.buffer.try_push(original));
    CHECK(public_buffer.buffer.try_pop(transfer));
    CHECK(private_buffer.buffer.try_push(transfer));

    auto replacement = message_with_id(99, 8);
    CHECK(public_buffer.buffer.try_push(replacement));

    Message received;
    CHECK(private_buffer.buffer.try_pop(received));
    CHECK_EQ(message_id(received), 11);
    CHECK_EQ(received.size(), original.size());
    CHECK_EQ(std::memcmp(received.data(), original.data(), original.size()), 0);
}

void test_attached_view_observes_constructed_buffer() {
    BufferFixture fixture(64, 2);
    auto attached = attach_message_buffer(fixture.control_storage.data(),
                                          reinterpret_cast<std::byte*>(fixture.storage.data()),
                                          fixture.entry_size,
                                          fixture.entry_num);
    auto input = message_with_id(77);
    Message output;

    CHECK(fixture.buffer.try_push(input));
    CHECK(attached.try_pop(output));
    CHECK_EQ(message_id(output), 77);
}

void test_contiguous_storage_constructs_and_attaches_independent_buffers() {
    constexpr std::size_t buffer_count = 8;
    constexpr std::size_t entry_size = 72;
    constexpr std::size_t entry_num = 3;
    const auto stride = message_buffer_storage_size(entry_size, entry_num);
    CHECK_EQ(stride % alignof(MessageBufferControl), 0);
    void* memory = ::operator new(buffer_count * stride, std::align_val_t{alignof(MessageBufferControl)});

    std::vector<MessageBuffer> constructed;
    std::vector<MessageBuffer> attached;
    for (std::size_t i = 0; i < buffer_count; ++i) {
        auto* buffer_storage = static_cast<std::byte*>(memory) + i * stride;
        constructed.push_back(construct_message_buffer(
            buffer_storage, message_buffer_slots(buffer_storage), entry_size, entry_num));
        attached.push_back(attach_message_buffer(
            buffer_storage, message_buffer_slots(buffer_storage), entry_size, entry_num));
    }

    auto input = message_with_id(88);
    Message output;
    constexpr std::size_t selected_buffer = 6;
    CHECK(constructed[selected_buffer].try_push(input));
    CHECK(attached[selected_buffer].try_pop(output));
    CHECK_EQ(message_id(output), 88);
    CHECK(!attached[selected_buffer - 1].try_pop(output));
    CHECK(!attached[selected_buffer + 1].try_pop(output));

    ::operator delete(memory, std::align_val_t{alignof(MessageBufferControl)});
}

void test_many_producers_many_consumers_exactly_once() {
    constexpr std::size_t producer_count = 4;
    constexpr std::size_t consumer_count = 3;
    constexpr std::size_t messages_per_producer = 1000;
    constexpr std::size_t message_count = producer_count * messages_per_producer;
    BufferFixture fixture(64, 17);
    std::vector<std::atomic<std::uint32_t>> seen(message_count);
    std::atomic<std::size_t> consumed{0};
    std::atomic<bool> failed{false};

    std::vector<std::thread> consumers;
    for (std::size_t i = 0; i < consumer_count; ++i) {
        consumers.emplace_back([&]() {
            Message output;
            while (consumed.load(std::memory_order_relaxed) < message_count && !failed.load()) {
                if (!fixture.buffer.try_pop(output)) {
                    std::this_thread::yield();
                    continue;
                }
                auto id = message_id(output);
                if (id >= message_count || seen[id].fetch_add(1) != 0) {
                    failed.store(true);
                    return;
                }
                consumed.fetch_add(1);
            }
        });
    }

    std::vector<std::thread> producers;
    for (std::size_t producer = 0; producer < producer_count; ++producer) {
        producers.emplace_back([&, producer]() {
            for (std::size_t sequence = 0; sequence < messages_per_producer; ++sequence) {
                auto input = message_with_id(producer * messages_per_producer + sequence);
                while (!fixture.buffer.try_push(input)) {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (auto& producer : producers) {
        producer.join();
    }
    for (auto& consumer : consumers) {
        consumer.join();
    }

    CHECK(!failed.load());
    CHECK_EQ(consumed.load(), message_count);
    for (const auto& count : seen) {
        CHECK_EQ(count.load(), 1);
    }
}

} // namespace

int main() {
    test_capacity_one_full_empty_and_wraparound();
    test_non_power_of_two_capacity_is_fifo();
    test_accepts_message_at_exact_slot_capacity();
    test_private_copy_survives_public_slot_reuse();
    test_attached_view_observes_constructed_buffer();
    test_contiguous_storage_constructs_and_attaches_independent_buffers();
    test_many_producers_many_consumers_exactly_once();
}
