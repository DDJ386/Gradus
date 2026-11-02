#include "common/MessageBuffers.h"
#include "core/ControlMessage.h"

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <thread>
#include <vector>

#include <glog/logging.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace star;

namespace {

class BufferFixture {
  public:
    BufferFixture(std::size_t entry_size, std::size_t entry_num)
        : storage((entry_size * entry_num + 7) / 8),
          buffer(construct_message_buffer(control_storage.data(),
                                          reinterpret_cast<std::byte*>(storage.data()),
                                          entry_size,
                                          entry_num)) {}

    alignas(MessageBufferControl) std::array<std::byte, sizeof(MessageBufferControl)> control_storage{};
    std::vector<std::uint64_t> storage;
    MessageBuffer buffer;
};

class BufferCollection {
  public:
    BufferCollection(std::size_t count, std::size_t entry_size = 128, std::size_t entry_num = 8) {
        fixtures.reserve(count);
        views.reserve(count);
        for (std::size_t i = 0; i < count; ++i) {
            fixtures.push_back(std::make_unique<BufferFixture>(entry_size, entry_num));
            views.push_back(fixtures.back()->buffer);
        }
    }

    std::vector<std::unique_ptr<BufferFixture>> fixtures;
    std::vector<MessageBuffer> views;
};

class PublicBufferMatrix {
  public:
    PublicBufferMatrix(std::size_t host_count,
                       std::size_t group_count,
                       std::size_t entry_size = 128,
                       std::size_t entry_num = 8) {
        views.resize(host_count);
        fixtures.reserve(host_count * group_count);
        for (std::size_t host = 0; host < host_count; ++host) {
            views[host].reserve(group_count);
            for (std::size_t group = 0; group < group_count; ++group) {
                fixtures.push_back(std::make_unique<BufferFixture>(entry_size, entry_num));
                views[host].push_back(fixtures.back()->buffer);
            }
        }
    }

    std::vector<std::unique_ptr<BufferFixture>> fixtures;
    std::vector<std::vector<MessageBuffer>> views;
};

void append_id(Message& message, std::uint64_t id) { message.append_bytes(&id, sizeof(id)); }

std::uint64_t read_id(const Message& message) {
    auto decoder = message.decoder();
    std::uint64_t id = 0;
    decoder.read_n_bytes(&id, sizeof(id));
    return id;
}

void test_direct_route_and_manager_group() {
    constexpr std::size_t host_count = 2;
    constexpr std::size_t worker_count = 5;
    constexpr std::size_t worker_group_size = 2;
    constexpr std::size_t group_count = 4;
    PublicBufferMatrix public_buffers(host_count, group_count);
    BufferCollection private_buffers(worker_count + 1);
    MessageBuffers buffers(0,
                           0,
                           worker_count,
                           worker_group_size,
                           public_buffers.views,
                           private_buffers.views);

    CHECK_EQ(buffers.group_for_worker(0), 0);
    CHECK_EQ(buffers.group_for_worker(1), 0);
    CHECK_EQ(buffers.group_for_worker(2), 1);
    CHECK_EQ(buffers.group_for_worker(3), 1);
    CHECK_EQ(buffers.group_for_worker(4), 2);
    CHECK_EQ(buffers.group_for_worker(5), 3);

    auto message = buffers.make_direct_message(1, 3, 4, 5, 6);
    append_id(message, 17);
    buffers.send_message(message);

    Message received;
    CHECK(public_buffers.views[1][1].try_pop(received));
    CHECK_EQ(received.source_host_id(), 0);
    CHECK_EQ(received.source_worker_id(), 0);
    CHECK_EQ(received.destination_worker_id(), 3);
    CHECK_EQ(read_id(received), 17);
}

void test_wrong_worker_copies_direct_message_to_target_private_buffer() {
    constexpr std::size_t host_count = 2;
    constexpr std::size_t worker_count = 2;
    constexpr std::size_t group_count = 2;
    PublicBufferMatrix public_buffers(host_count, group_count, 128, 1);
    BufferCollection sender_private(worker_count + 1, 128, 1);
    BufferCollection receiver_private(worker_count + 1, 128, 1);
    MessageBuffers sender(0, 0, worker_count, 2, public_buffers.views, sender_private.views);
    MessageBuffers receiver(1, 1, worker_count, 2, public_buffers.views, receiver_private.views);

    auto request = sender.make_direct_message(1, 0, 1, 2, 3);
    append_id(request, 23);
    sender.send_message(request);

    CHECK_EQ(receiver.drain_public_buffer(1), 1);
    Message received;
    CHECK(receiver_private.views[0].try_pop(received));
    CHECK_EQ(received.destination_worker_id(), 0);
    CHECK_EQ(read_id(received), 23);
    CHECK(!receiver_private.views[1].try_pop(received));
}

void test_anycast_is_copied_to_only_one_draining_worker() {
    constexpr std::size_t host_count = 2;
    constexpr std::size_t worker_count = 2;
    constexpr std::size_t group_count = 2;
    PublicBufferMatrix public_buffers(host_count, group_count, 128, 1);
    BufferCollection sender_private(worker_count + 1, 128, 1);
    BufferCollection receiver_private(worker_count + 1, 128, 1);
    MessageBuffers sender(0, 0, worker_count, 2, public_buffers.views, sender_private.views);
    MessageBuffers receiver0(1, 0, worker_count, 2, public_buffers.views, receiver_private.views);
    MessageBuffers receiver1(1, 1, worker_count, 2, public_buffers.views, receiver_private.views);

    auto request = sender.make_anycast_message(1, 0, 1, 2, 3);
    append_id(request, 29);
    sender.send_message(request);

    std::atomic<std::size_t> moved{0};
    std::thread first([&]() { moved.fetch_add(receiver0.drain_public_buffer(1)); });
    std::thread second([&]() { moved.fetch_add(receiver1.drain_public_buffer(1)); });
    first.join();
    second.join();

    CHECK_EQ(moved.load(), 1);
    Message from_worker0;
    Message from_worker1;
    const bool worker0_received = receiver_private.views[0].try_pop(from_worker0);
    const bool worker1_received = receiver_private.views[1].try_pop(from_worker1);
    CHECK_NE(worker0_received, worker1_received);
    CHECK_EQ(read_id(worker0_received ? from_worker0 : from_worker1), 29);
}

void test_full_hosts_make_progress_by_draining_their_own_inbound_buffer() {
    constexpr std::size_t host_count = 2;
    constexpr std::size_t worker_count = 1;
    constexpr std::size_t group_count = 2;
    PublicBufferMatrix public_buffers(host_count, group_count, 128, 1);
    BufferCollection private0(worker_count + 1, 128, 4);
    BufferCollection private1(worker_count + 1, 128, 4);
    MessageBuffers host0(0, 0, worker_count, 1, public_buffers.views, private0.views);
    MessageBuffers host1(1, 0, worker_count, 1, public_buffers.views, private1.views);

    auto inbound0 = host1.make_direct_message(0, 0, 1, 2, 3);
    auto inbound1 = host0.make_direct_message(1, 0, 1, 2, 3);
    append_id(inbound0, 100);
    append_id(inbound1, 101);
    CHECK(public_buffers.views[0][0].try_push(inbound0));
    CHECK(public_buffers.views[1][0].try_push(inbound1));

    auto outbound0 = host0.make_direct_message(1, 0, 1, 2, 3);
    auto outbound1 = host1.make_direct_message(0, 0, 1, 2, 3);
    append_id(outbound0, 200);
    append_id(outbound1, 201);

    std::thread sender0([&]() { host0.send_message(outbound0); });
    std::thread sender1([&]() { host1.send_message(outbound1); });
    sender0.join();
    sender1.join();

    Message received;
    CHECK(private0.views[0].try_pop(received));
    CHECK_EQ(read_id(received), 100);
    CHECK(private1.views[0].try_pop(received));
    CHECK_EQ(read_id(received), 101);
    Message host0_public;
    Message host0_private;
    const bool host0_in_public = public_buffers.views[0][0].try_pop(host0_public);
    const bool host0_in_private = private0.views[0].try_pop(host0_private);
    CHECK_NE(host0_in_public, host0_in_private);
    CHECK_EQ(read_id(host0_in_public ? host0_public : host0_private), 201);

    Message host1_public;
    Message host1_private;
    const bool host1_in_public = public_buffers.views[1][0].try_pop(host1_public);
    const bool host1_in_private = private1.views[0].try_pop(host1_private);
    CHECK_NE(host1_in_public, host1_in_private);
    CHECK_EQ(read_id(host1_in_public ? host1_public : host1_private), 200);
}

void test_private_buffer_full_is_fatal() {
    constexpr std::size_t host_count = 1;
    constexpr std::size_t worker_count = 1;
    constexpr std::size_t group_count = 2;
    PublicBufferMatrix public_buffers(host_count, group_count, 128, 1);
    BufferCollection private_buffers(worker_count + 1, 128, 1);
    MessageBuffers buffers(0, 0, worker_count, 1, public_buffers.views, private_buffers.views);

    auto existing = buffers.make_direct_message(0, 0, 1, 2, 3);
    auto incoming = buffers.make_direct_message(0, 0, 1, 2, 3);
    CHECK(private_buffers.views[0].try_push(existing));
    CHECK(public_buffers.views[0][0].try_push(incoming));

    const auto child = fork();
    CHECK_GE(child, 0);
    if (child == 0) {
        buffers.drain_public_buffer(1);
        _exit(0);
    }

    int status = 0;
    CHECK_EQ(waitpid(child, &status, 0), child);
    CHECK(WIFSIGNALED(status));
    CHECK_EQ(WTERMSIG(status), SIGABRT);
}

void test_control_message_is_direct_to_destination_manager() {
    constexpr std::size_t host_count = 2;
    constexpr std::size_t worker_count = 1;
    constexpr std::size_t group_count = 2;
    PublicBufferMatrix public_buffers(host_count, group_count, 128, 2);
    BufferCollection sender_private(worker_count + 1, 128, 2);
    BufferCollection receiver_private(worker_count + 1, 128, 2);
    MessageBuffers sender(0, worker_count, worker_count, 1, public_buffers.views, sender_private.views);
    MessageBuffers receiver(1, worker_count, worker_count, 1, public_buffers.views, receiver_private.views);

    ControlMessageFactory::new_signal_message(sender, 1, worker_count, 42);
    CHECK_EQ(receiver.drain_public_buffer(1), 1);

    Message message;
    CHECK(receiver.try_receive(message));
    CHECK_EQ(message.message_type(), static_cast<std::uint8_t>(ControlMessage::SIGNAL));
    CHECK_EQ(message.destination_worker_id(), worker_count);
    std::uint32_t value = 0;
    auto decoder = message.decoder();
    decoder.read_n_bytes(&value, sizeof(value));
    CHECK_EQ(value, 42);
}

} // namespace

int main() {
    test_direct_route_and_manager_group();
    test_wrong_worker_copies_direct_message_to_target_private_buffer();
    test_anycast_is_copied_to_only_one_draining_worker();
    test_full_hosts_make_progress_by_draining_their_own_inbound_buffer();
    test_private_buffer_full_is_fatal();
    test_control_message_is_direct_to_destination_manager();
}
