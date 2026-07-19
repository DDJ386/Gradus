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
    explicit MessageBuffersTopology(std::size_t host_count) : public_views(host_count) {
        for (auto& host_views : public_views) {
            for (std::size_t group = 0; group < 2; ++group) {
                public_storage.push_back(std::make_unique<MessageBufferStorage>());
                host_views.push_back(public_storage.back()->view);
            }
        }
    }

    std::unique_ptr<MessageBuffers> make_endpoint(HostId host_id) {
        std::vector<MessageBuffer> private_views;
        for (std::size_t worker = 0; worker < 2; ++worker) {
            private_storage.push_back(std::make_unique<MessageBufferStorage>());
            private_views.push_back(private_storage.back()->view);
        }
        return std::make_unique<MessageBuffers>(host_id, 0, 1, 1, public_views, std::move(private_views));
    }

  private:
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
