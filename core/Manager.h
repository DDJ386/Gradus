#pragma once

#include "common/CXLMemory.h"
#include "common/MessageBuffers.h"
#include "core/Context.h"
#include "core/ControlMessage.h"
#include "core/Defs.h"
#include "core/Worker.h"

#include <atomic>
#include <cstdint>
#include <deque>
#include <thread>

#include <glog/logging.h>

namespace star {

class Manager : public Worker {
  public:
    Manager(std::size_t coordinator_id, std::size_t id, const Context& context, std::atomic<bool>& stop_flag)
        : Worker(coordinator_id, id), context(context), stop_flag(stop_flag), message_buffers(endpoint(context, id)) {
        worker_status.store(static_cast<std::uint32_t>(ExecutorStatus::STOP));
    }

    void coordinator_start() {
        wait4_ready(context.coordinator_num - 1);

        n_started_workers.store(0);
        n_completed_workers.store(0);
        signal_worker(ExecutorStatus::START);
        wait_all_workers_start();
        stop_flag.store(false);

        while (!stop_flag.load()) {
            progress_control_messages();
            std::this_thread::yield();
        }

        set_worker_status(ExecutorStatus::STOP);
        wait_all_workers_finish();
        broadcast_stop();
        wait4_stop(context.coordinator_num - 1);
        n_completed_workers.store(0);
        set_worker_status(ExecutorStatus::CLEANUP);
        wait_all_workers_finish();
        wait4_ack();
    }

    void non_coordinator_start() {
        send_ready();

        const auto status = wait4_signal();
        CHECK(status == ExecutorStatus::START);
        n_completed_workers.store(0);
        n_started_workers.store(0);
        set_worker_status(ExecutorStatus::START);
        wait_all_workers_start();
        stop_flag.store(false);
        wait4_stop(1);
        set_worker_status(ExecutorStatus::STOP);
        wait_all_workers_finish();
        broadcast_stop();
        wait4_stop(context.coordinator_num - 2);
        n_completed_workers.store(0);
        set_worker_status(ExecutorStatus::CLEANUP);
        wait_all_workers_finish();
        send_ack();
    }

    void wait_all_workers_finish() {
        while (n_completed_workers.load() < context.worker_num) {
            progress_control_messages();
            std::this_thread::yield();
        }
    }

    void wait_all_workers_start() {
        while (n_started_workers.load() < context.worker_num) {
            progress_control_messages();
            std::this_thread::yield();
        }
    }

    void set_worker_status(ExecutorStatus status) { worker_status.store(static_cast<std::uint32_t>(status)); }

    void signal_worker(ExecutorStatus status) {
        CHECK_EQ(coordinator_id, 0);
        set_worker_status(status);
        for (std::size_t host = 1; host < context.coordinator_num; ++host) {
            ControlMessageFactory::new_signal_message(message_buffers,
                                                      static_cast<HostId>(host),
                                                      manager_worker_id(),
                                                      static_cast<std::uint32_t>(status));
        }
    }

    ExecutorStatus wait4_signal() {
        while (signal_values.empty()) {
            progress_control_messages();
            std::this_thread::yield();
        }
        const auto value = signal_values.front();
        signal_values.pop_front();
        return static_cast<ExecutorStatus>(value);
    }

    void wait4_stop(std::size_t count) {
        while (stop_count < count) {
            progress_control_messages();
            std::this_thread::yield();
        }
        stop_count -= count;
    }

    void wait4_ack() {
        const auto count = context.coordinator_num - 1;
        while (ack_count < count) {
            progress_control_messages();
            std::this_thread::yield();
        }
        ack_count -= count;
    }

    void wait4_ready(std::size_t count) {
        for (std::size_t i = 0; i < count; ++i) {
            CHECK(wait4_signal() == ExecutorStatus::READY);
        }
    }

    void send_stop(std::size_t host) {
        CHECK_NE(host, coordinator_id);
        ControlMessageFactory::new_stop_message(
            message_buffers, static_cast<HostId>(host), manager_worker_id());
    }

    void broadcast_stop() {
        for (std::size_t host = 0; host < context.coordinator_num; ++host) {
            if (host != coordinator_id) {
                send_stop(host);
            }
        }
    }

    void send_ack() {
        CHECK_NE(coordinator_id, 0);
        ControlMessageFactory::new_ack_message(message_buffers, 0, manager_worker_id());
    }

    void send_ready() {
        CHECK_NE(coordinator_id, 0);
        ControlMessageFactory::new_signal_message(message_buffers,
                                                  0,
                                                  manager_worker_id(),
                                                  static_cast<std::uint32_t>(ExecutorStatus::READY));
    }

    void start() override {
        init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 2,
                                      context.worker_num + context.io_thread_num,
                                      context.coordinator_num,
                                      context.coordinator_id);
        if (coordinator_id == 0) {
            LOG(INFO) << "Manager(worker id = " << id << ") on the coordinator node started.";
            coordinator_start();
            LOG(INFO) << "Manager(worker id = " << id << ") on the coordinator node exits.";
        } else {
            LOG(INFO) << "Manager(worker id = " << id << ") on the non-coordinator node started.";
            non_coordinator_start();
            LOG(INFO) << "Manager(worker id = " << id << ") on the non-coordinator node exits.";
        }
    }

  private:
    static MessageBuffers& endpoint(const Context& context, std::size_t worker_id) {
        CHECK(context.message_buffers != nullptr);
        return context.message_buffers[worker_id];
    }

    WorkerId manager_worker_id() const { return static_cast<WorkerId>(context.worker_num); }

    void progress_control_messages() {
        message_buffers.drain_public_buffer(8);
        Message message;
        while (message_buffers.try_receive(message)) {
            switch (static_cast<ControlMessage>(message.message_type())) {
            case ControlMessage::SIGNAL: {
                std::uint32_t value = 0;
                auto decoder = message.decoder();
                decoder.read_n_bytes(&value, sizeof(value));
                CHECK_EQ(decoder.size(), 0);
                signal_values.push_back(value);
                break;
            }
            case ControlMessage::ACK:
                CHECK_EQ(message.size(), Message::kHeaderSize);
                ++ack_count;
                break;
            case ControlMessage::STOP:
                CHECK_EQ(message.size(), Message::kHeaderSize);
                ++stop_count;
                break;
            default:
                LOG(FATAL) << "Unexpected Manager control message type "
                           << static_cast<std::size_t>(message.message_type());
            }
        }
    }

    const Context& context;
    std::atomic<bool>& stop_flag;
    MessageBuffers& message_buffers;
    std::deque<std::uint32_t> signal_values;
    std::size_t ack_count = 0;
    std::size_t stop_count = 0;

  public:
    std::atomic<std::uint32_t> worker_status;
    std::atomic<std::uint32_t> n_completed_workers;
    std::atomic<std::uint32_t> n_started_workers;
};

} // namespace star
