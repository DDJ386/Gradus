#pragma once

#include "common/MessageBuffer.h"

#include <algorithm>
#include <cstddef>
#include <thread>
#include <utility>
#include <vector>

#include <glog/logging.h>

namespace star {

class MessageBuffers {
  public:
    MessageBuffers(HostId host_id,
                   WorkerId worker_id,
                   std::size_t worker_count,
                   std::size_t worker_group_size,
                   std::vector<std::vector<MessageBuffer>> public_buffers,
                   std::vector<MessageBuffer> private_buffers)
        : host_id_(host_id), worker_id_(worker_id), worker_count_(worker_count),
          worker_group_size_(worker_group_size),
          transaction_group_count_(transaction_group_count(worker_count, worker_group_size)),
          group_count_(transaction_group_count_ + 1), public_buffers_(std::move(public_buffers)),
          private_buffers_(std::move(private_buffers)) {
        CHECK_GT(worker_group_size_, 0);
        CHECK_LE(worker_count_, static_cast<std::size_t>(kInvalidWorkerId - 1));
        CHECK_LE(worker_id_, worker_count_);
        CHECK_EQ(private_buffers_.size(), worker_count_ + 1);
        CHECK(!public_buffers_.empty());
        for (const auto& coordinator_buffers : public_buffers_) {
            CHECK_EQ(coordinator_buffers.size(), group_count_);
        }
        CHECK_LT(host_id_, host_count());
        CHECK_LT(group_count_, static_cast<std::size_t>(kInvalidGroupId));
    }

    HostId host_id() const { return host_id_; }
    WorkerId worker_id() const { return worker_id_; }
    GroupId group_id() const { return group_for_worker(worker_id_); }

    GroupId group_for_worker(WorkerId worker) const {
        CHECK_LE(worker, worker_count_);
        if (worker == worker_count_) {
            return static_cast<GroupId>(transaction_group_count_);
        }
        return static_cast<GroupId>(worker / worker_group_size_);
    }

    Message make_direct_message(HostId destination_host,
                                WorkerId destination_worker,
                                std::uint8_t message_type,
                                std::uint8_t table_id,
                                std::uint16_t partition_id) const {
        CHECK_LT(destination_host, host_count());
        CHECK_LE(destination_worker, worker_count_);
        return Message::direct(host_id_,
                               worker_id_,
                               destination_host,
                               destination_worker,
                               message_type,
                               table_id,
                               partition_id);
    }

    Message make_anycast_message(HostId destination_host,
                                 GroupId destination_group,
                                 std::uint8_t message_type,
                                 std::uint8_t table_id,
                                 std::uint16_t partition_id) const {
        CHECK_LT(destination_host, host_count());
        CHECK_LT(destination_group, group_count_);
        return Message::anycast(host_id_,
                                worker_id_,
                                destination_host,
                                destination_group,
                                message_type,
                                table_id,
                                partition_id);
    }

    void send_message(const Message& message) {
        CHECK(message.validate());
        CHECK_EQ(message.source_host_id(), host_id_);
        CHECK_EQ(message.source_worker_id(), worker_id_);

        auto& inbound = public_buffer(host_id_, group_id());
        const auto high_water_mark = std::max<std::size_t>(1, inbound.capacity() * 3 / 4);
        if (inbound.approximate_size() >= high_water_mark) {
            drain_public_buffer(kDrainBudget);
        }

        auto& destination = destination_buffer(message);
        while (!destination.try_push(message)) {
            if (drain_public_buffer(kDrainBudget) == 0) {
                std::this_thread::yield();
            }
        }
    }

    std::size_t drain_public_buffer(std::size_t budget) {
        auto& inbound = public_buffer(host_id_, group_id());
        std::size_t drained = 0;
        while (drained < budget) {
            Message message;
            if (!inbound.try_pop(message)) {
                break;
            }

            CHECK_EQ(message.destination_host_id(), host_id_);
            WorkerId target_worker = worker_id_;
            if (message.is_direct()) {
                target_worker = message.destination_worker_id();
                CHECK_EQ(group_for_worker(target_worker), group_id());
            } else {
                CHECK(message.is_anycast());
                CHECK_EQ(message.destination_group_id(), group_id());
            }

            CHECK(private_buffers_[target_worker].try_push(message))
                << "Private message buffer is full for host " << static_cast<std::size_t>(host_id_)
                << " worker " << static_cast<std::size_t>(target_worker);
            ++drained;
        }
        return drained;
    }

    bool try_receive(Message& message) { return private_buffers_[worker_id_].try_pop(message); }

  private:
    static constexpr std::size_t kDrainBudget = 8;

    static std::size_t transaction_group_count(std::size_t worker_count, std::size_t worker_group_size) {
        CHECK_GT(worker_group_size, 0);
        return (worker_count + worker_group_size - 1) / worker_group_size;
    }

    std::size_t host_count() const { return public_buffers_.size(); }

    MessageBuffer& public_buffer(HostId host, GroupId group) {
        CHECK_LT(host, host_count());
        CHECK_LT(group, group_count_);
        return public_buffers_[host][group];
    }

    MessageBuffer& destination_buffer(const Message& message) {
        CHECK_LT(message.destination_host_id(), host_count());
        if (message.is_direct()) {
            return public_buffer(message.destination_host_id(), group_for_worker(message.destination_worker_id()));
        }
        CHECK(message.is_anycast());
        return public_buffer(message.destination_host_id(), message.destination_group_id());
    }

    HostId host_id_;
    WorkerId worker_id_;
    std::size_t worker_count_;
    std::size_t worker_group_size_;
    std::size_t transaction_group_count_;
    std::size_t group_count_;
    std::vector<std::vector<MessageBuffer>> public_buffers_;
    std::vector<MessageBuffer> private_buffers_;
};

} // namespace star
