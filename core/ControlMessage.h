#pragma once

#include "common/MessageBuffers.h"

#include <cstdint>

namespace star {

enum class ControlMessage : std::uint8_t { STATISTICS, SIGNAL, ACK, STOP, NFIELDS };

class ControlMessageFactory {
  public:
    static void new_statistics_message(MessageBuffers& buffers,
                                       HostId destination_host,
                                       WorkerId destination_worker,
                                       int coordinator_id,
                                       double commit,
                                       std::uint64_t size_index_usage,
                                       std::uint64_t size_metadata_usage,
                                       std::uint64_t size_data_usage,
                                       std::uint64_t size_transport_usage,
                                       std::uint64_t size_misc_usage,
                                       std::uint64_t size_hwcc_usage) {
        auto message = direct_message(
            buffers, destination_host, destination_worker, ControlMessage::STATISTICS);
        append(message, coordinator_id);
        append(message, commit);
        append(message, size_index_usage);
        append(message, size_metadata_usage);
        append(message, size_data_usage);
        append(message, size_transport_usage);
        append(message, size_misc_usage);
        append(message, size_hwcc_usage);
        buffers.send_message(message);
    }

    static void new_signal_message(MessageBuffers& buffers,
                                   HostId destination_host,
                                   WorkerId destination_worker,
                                   std::uint32_t value) {
        auto message = direct_message(buffers, destination_host, destination_worker, ControlMessage::SIGNAL);
        append(message, value);
        buffers.send_message(message);
    }

    static void new_ack_message(MessageBuffers& buffers,
                                HostId destination_host,
                                WorkerId destination_worker) {
        auto message = direct_message(buffers, destination_host, destination_worker, ControlMessage::ACK);
        buffers.send_message(message);
    }

    static void new_stop_message(MessageBuffers& buffers,
                                 HostId destination_host,
                                 WorkerId destination_worker) {
        auto message = direct_message(buffers, destination_host, destination_worker, ControlMessage::STOP);
        buffers.send_message(message);
    }

  private:
    static Message direct_message(MessageBuffers& buffers,
                                  HostId destination_host,
                                  WorkerId destination_worker,
                                  ControlMessage type) {
        return buffers.make_direct_message(destination_host,
                                           destination_worker,
                                           static_cast<std::uint8_t>(type),
                                           0,
                                           0);
    }

    template <class T> static void append(Message& message, const T& value) {
        message.append_bytes(&value, sizeof(value));
    }
};

} // namespace star
