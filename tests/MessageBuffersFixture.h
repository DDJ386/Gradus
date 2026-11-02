#pragma once

#include "common/MessageBuffers.h"
#include "core/Context.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

namespace star::test {

class MessageBufferStorage {
  public:
    MessageBufferStorage()
        : slots((kEntrySize * kEntryNum + sizeof(std::uint64_t) - 1) / sizeof(std::uint64_t)),
          view(construct_message_buffer(control.data(), reinterpret_cast<std::byte*>(slots.data()), kEntrySize,
                                        kEntryNum)) {}

    static constexpr std::size_t kEntrySize = 256;
    static constexpr std::size_t kEntryNum = 16;
    alignas(MessageBufferControl) std::array<std::byte, sizeof(MessageBufferControl)> control{};
    std::vector<std::uint64_t> slots;
    MessageBuffer view;
};

class MessageBuffersTopology {
  public:
    MessageBuffersTopology(std::size_t host_count, std::size_t worker_count = 1, std::size_t worker_group_size = 1)
        : worker_count(worker_count), worker_group_size(worker_group_size),
          group_count((worker_count + worker_group_size - 1) / worker_group_size + 1), public_views(host_count) {
        CHECK_GT(worker_count, 0);
        CHECK_GT(worker_group_size, 0);
        for (auto& host_views : public_views) {
            for (std::size_t group = 0; group < group_count; ++group) {
                public_storage.push_back(std::make_unique<MessageBufferStorage>());
                host_views.push_back(public_storage.back()->view);
            }
        }
    }

    std::unique_ptr<MessageBuffers> make_endpoint(HostId host_id, WorkerId worker_id = 0) {
        std::vector<MessageBuffer> private_views;
        for (std::size_t worker = 0; worker < worker_count + 1; ++worker) {
            private_storage.push_back(std::make_unique<MessageBufferStorage>());
            private_views.push_back(private_storage.back()->view);
        }
        return std::make_unique<MessageBuffers>(host_id, worker_id, worker_count, worker_group_size, public_views,
                                                std::move(private_views));
    }

  private:
    std::size_t worker_count;
    std::size_t worker_group_size;
    std::size_t group_count;
    std::vector<std::unique_ptr<MessageBufferStorage>> public_storage;
    std::vector<std::unique_ptr<MessageBufferStorage>> private_storage;
    std::vector<std::vector<MessageBuffer>> public_views;
};

class ContextMessageBuffersFixture {
  public:
    explicit ContextMessageBuffersFixture(Context& context)
        : topology(context.coordinator_num), endpoint(topology.make_endpoint(context.coordinator_id)) {
        CHECK_EQ(context.worker_num, 1);
        context.message_buffers = endpoint.get();
    }

  private:
    MessageBuffersTopology topology;
    std::unique_ptr<MessageBuffers> endpoint;
};

} // namespace star::test
