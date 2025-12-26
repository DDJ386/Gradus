//
// Created by Yi Lu on 8/30/18.
//

#pragma once

#include "common/MPSCRingBuffer.h"
#include "common/Message.h"
#include "common/Socket.h"

#include <glog/logging.h>

#include <cstring>
#include <memory>
#include <variant>

namespace star {
class BufferedReader {
  public:
    BufferedReader(Socket& socket) : transport(&socket), bytes_read(0), bytes_total(0) {}

    BufferedReader(MPSCRingBuffer& cxl_ringbuffer) : transport(&cxl_ringbuffer), bytes_read(0), bytes_total(0) {}

    // BufferedReader is not copyable
    BufferedReader(const BufferedReader&) = delete;

    BufferedReader& operator=(const BufferedReader&) = delete;

    // BufferedReader is movable

    BufferedReader(BufferedReader&& that)
        : transport(std::move(that.transport)), bytes_read(that.bytes_read), bytes_total(that.bytes_total),
          read_calls(that.read_calls) {
        that.transport = std::monostate{};
        that.bytes_read = 0;
        that.bytes_total = 0;
        that.read_calls = 0;
    }

    BufferedReader& operator=(BufferedReader&& that) {
        transport = std::move(that.transport);
        bytes_read = that.bytes_read;
        bytes_total = that.bytes_total;
        read_calls = that.read_calls;

        that.transport = std::monostate{};
        that.bytes_read = 0;
        that.bytes_total = 0;
        that.read_calls = 0;

        return *this;
    }

    std::unique_ptr<Message> next_message() {
        DCHECK(has_transport());

        fetch_message();
        if (!has_message()) {
            return nullptr;
        }

        // read header and deadbeef;
        auto header = *reinterpret_cast<Message::header_type*>(buffer + bytes_read);
        auto deadbeef = *reinterpret_cast<Message::deadbeef_type*>(buffer + bytes_read + sizeof(header));

        // check deadbeaf
        DCHECK(deadbeef == Message::DEADBEEF);
        auto message = std::make_unique<Message>();
        auto length = Message::get_message_length(header);
        message->resize(length);

        // copy the data
        DCHECK(bytes_read + length <= bytes_total);
        std::memcpy(message->get_raw_ptr(), buffer + bytes_read, length);
        bytes_read += length;
        DCHECK(bytes_read <= bytes_total);

        return message;
    }

    std::size_t get_read_call_cnt() const { return read_calls; }

  private:
    bool has_transport() const { return !std::holds_alternative<std::monostate>(transport); }

    long read_from_transport(char* dst, std::size_t cap) {
        DCHECK(has_transport());

        struct Visitor {
            char* dst;
            std::size_t cap;

            long operator()(std::monostate) const { return 0; }
            long operator()(Socket* s) const {
                DCHECK(s != nullptr);
                return s->read_async(dst, cap);
            }
            long operator()(MPSCRingBuffer* rb) const {
                DCHECK(rb != nullptr);
                return rb->recv(dst, cap);
            }
        };

        return std::visit(Visitor{dst, cap}, transport);
    }

    void fetch_message() {
        DCHECK(has_transport());

        // return if there is a message left
        if (has_message()) {
            return;
        }

        // copy left bytes
        DCHECK(bytes_read <= bytes_total);
        auto bytes_left = bytes_total - bytes_read;
        bytes_total = 0;

        if (bytes_left > 0 && bytes_read > 0) {
            std::memmove(buffer, buffer + bytes_read, bytes_left);
        }
        bytes_total = bytes_left;
        bytes_read = 0;

        // read new message
        long bytes_received =
            read_from_transport(buffer + bytes_total, static_cast<std::size_t>(BUFFER_SIZE - bytes_total));

        read_calls++;
        if (bytes_received > 0) {
            // successful read
            bytes_total += bytes_received;
        }
    }

    bool has_message() {
        // check if the buffer has a message header
        if (bytes_read + Message::get_prefix_size() > bytes_total) {
            return false;
        }

        // read header and deadbeef;
        auto header = *reinterpret_cast<Message::header_type*>(buffer + bytes_read);
        auto deadbeef = *reinterpret_cast<Message::deadbeef_type*>(buffer + bytes_read + sizeof(header));

        // check deadbeaf
        DCHECK(deadbeef == Message::DEADBEEF);

        // check if the buffer has a message
        return bytes_read + Message::get_message_length(header) <= bytes_total;
    }

  public:
    static constexpr uint32_t BUFFER_SIZE = 1024 * 1024 * 4; // 4MB

  private:
    std::variant<std::monostate, Socket*, MPSCRingBuffer*> transport;
    char buffer[BUFFER_SIZE];
    std::size_t bytes_read, bytes_total;
    std::size_t read_calls = 0;
};
} // namespace star
