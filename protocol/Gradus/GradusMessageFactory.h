#pragma once

#include "common/Encoder.h"
#include "common/MessageBuffers.h"
#include "core/ControlMessage.h"
#include "core/Table.h"

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace star {

enum class GradusMessage : std::uint8_t {
    READ_REQUEST = static_cast<std::uint8_t>(ControlMessage::NFIELDS),
    READ_RESPONSE,
    WRITE_REQUEST,
    WRITE_RESPONSE,
    SCAN_REQUEST,
    SCAN_RESPONSE,
    INSERT_REQUEST,
    INSERT_RESPONSE,
    DELETE_REQUEST,
    DELETE_RESPONSE,
    REMOVE_REQUEST,
    REMOVE_RESPONSE,
    INVALIDATE_REQUEST,
    INVALIDATE_RESPONSE,
    READ_RETRY_RESPONSE,
    MESSAGE_NUMBER
};

enum class GradusRequestType : uint8_t {
    READ,
    WRITE,
    SCAN,
    DELETE,
    READ_WRITE,
};

class GradusMessageFactory {
  public:
    [[nodiscard]] static std::size_t new_read_request_message(MessageBuffers& buffers, HostId destination_host,
                                                              GroupId destination_group, ITable& table, const void* key,
                                                              uint32_t key_offset, bool write_lock = false) {
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::READ_REQUEST, table,
                            [&](Encoder& encoder) {
                                encoder.write_n_bytes(key, table.key_size());
                                encoder << key_offset << write_lock;
                            });
    }

    [[nodiscard]] static std::size_t new_read_response_message(MessageBuffers& buffers, HostId destination_host,
                                                               WorkerId destination_worker, ITable& table, bool success,
                                                               uint64_t tid, uint64_t cxl_value_offset,
                                                               uint32_t key_offset) {
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::READ_RESPONSE, table,
                           [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_read_retry_response_message(
        MessageBuffers& buffers, HostId destination_host, WorkerId destination_worker, ITable& table,
        uint32_t key_offset) {
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::READ_RETRY_RESPONSE, table,
                           [&](Encoder& encoder) { encoder << key_offset; });
    }

    [[nodiscard]] static std::size_t new_write_request_message(MessageBuffers& buffers, HostId destination_host,
                                                               GroupId destination_group, ITable& table, const void* key,
                                                               uint32_t key_offset) {
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::WRITE_REQUEST, table,
                            [&](Encoder& encoder) {
                                encoder.write_n_bytes(key, table.key_size());
                                encoder << key_offset;
                            });
    }

    [[nodiscard]] static std::size_t new_write_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                WorkerId destination_worker, ITable& table, bool success,
                                                                uint64_t tid, uint64_t cxl_value_offset,
                                                                uint32_t key_offset) {
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::WRITE_RESPONSE, table,
                           [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_scan_request_message(MessageBuffers& buffers, HostId destination_host,
                                                              GroupId destination_group, ITable& table, const void* min_key,
                                                              const void* max_key, uint64_t limit,
                                                              uint32_t key_offset) {
        /*
         * The structure of a scan request: (min_key, max_key, limit, key_offset)
         */
        DLOG(INFO) << "Creating scan request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", min_key: " << table.get_plain_key(min_key)
                   << ", max_key: " << table.get_plain_key(max_key) << ", to: " << static_cast<int>(destination_host);
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::SCAN_REQUEST, table,
                            [&](Encoder& encoder) {
                                encoder.write_n_bytes(min_key, table.key_size());
                                encoder.write_n_bytes(max_key, table.key_size());
                                encoder << limit << key_offset;
                            });
    }

    [[nodiscard]] static std::size_t new_scan_response_message(MessageBuffers& buffers, HostId destination_host,
                                                               WorkerId destination_worker, ITable& table, bool success,
                                                               std::vector<const void*>& key_list,
                                                               uint32_t key_offset) {
        /*
         * The structure of a scan response: (success, number, key * number, key_offset)
         */
        DLOG(INFO) << "Creating scan response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success
                   << ", key_offset: " << key_offset;
        uint32_t number = key_list.size();
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::SCAN_RESPONSE, table,
                           [&](Encoder& encoder) {
                               encoder << success << number;
                               for (const auto& key : key_list) encoder.write_n_bytes(key, table.key_size());
                               encoder << key_offset;
                           });
    }

    [[nodiscard]] static std::size_t new_delete_request_message(MessageBuffers& buffers, HostId destination_host,
                                                                GroupId destination_group, ITable& table, const void* key,
                                                                uint32_t key_offset) {
        DLOG(INFO) << "Creating delete request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host);
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::DELETE_REQUEST, table,
                            [&](Encoder& encoder) {
                                encoder.write_n_bytes(key, table.key_size());
                                encoder << key_offset;
                            });
    }

    [[nodiscard]] static std::size_t new_insert_request_message(MessageBuffers& buffers, HostId destination_host,
                                                                GroupId destination_group, ITable& table, const void* key,
                                                                uint32_t key_offset) {
        DLOG(INFO) << "Creating insert request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host);
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::INSERT_REQUEST, table,
                            [&](Encoder& encoder) {
                                encoder.write_n_bytes(key, table.key_size());
                                encoder << key_offset;
                            });
    }

    [[nodiscard]] static std::size_t new_insert_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                 WorkerId destination_worker, ITable& table, bool success,
                                                                 uint64_t tid, uint64_t cxl_value_offset,
                                                                 uint32_t key_offset) {
        DLOG(INFO) << "Creating insert response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success;
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::INSERT_RESPONSE, table,
                           [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_delete_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                 WorkerId destination_worker, ITable& table, bool success,
                                                                 uint64_t tid, uint64_t cxl_value_offset,
                                                                 uint32_t key_offset) {
        DLOG(INFO) << "Creating delete response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success;
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::DELETE_RESPONSE, table,
                           [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_remove_request_message(MessageBuffers& buffers, HostId destination_host,
                                                                GroupId destination_group, ITable& table, const void* key) {
        DLOG(INFO) << "Creating remove request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host);
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::REMOVE_REQUEST, table,
                            [&](Encoder& encoder) { encoder.write_n_bytes(key, table.key_size()); });
    }

    [[nodiscard]] static std::size_t new_remove_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                 WorkerId destination_worker, ITable& table, bool success) {
        DLOG(INFO) << "Creating remove response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success
                   << ", to: " << static_cast<int>(destination_host);
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::REMOVE_RESPONSE, table,
                           [&](Encoder& encoder) { encoder << success; });
    }

    [[nodiscard]] static std::size_t new_invalidate_request_message(
        MessageBuffers& buffers, HostId destination_host, GroupId destination_group, ITable& table, const void* key,
        GradusRequestType req_type, void* meta_ptr, HostId origin_host_id, WorkerId origin_worker_id,
        uint32_t key_offset) {
        DLOG(INFO) << "Creating invalidate request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host) << ", req_type: " << static_cast<int>(req_type)
                   << ", key_offset: " << key_offset;
        return send_anycast(buffers, destination_host, destination_group, GradusMessage::INVALIDATE_REQUEST, table,
                            [&](Encoder& encoder) {
                                encoder.write_n_bytes(key, table.key_size());
                                encoder << req_type << meta_ptr << origin_host_id << origin_worker_id << key_offset;
                            });
    }

    [[nodiscard]] static std::size_t new_invalidate_response_message(
        MessageBuffers& buffers, HostId destination_host, WorkerId destination_worker, ITable& table, bool success,
        uint64_t tid, uint64_t value_offset, GradusRequestType req_type, void* meta_ptr, HostId origin_host_id,
        WorkerId origin_worker_id, uint32_t key_offset) {
        DLOG(INFO) << "Creating invalidate response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", to: " << static_cast<int>(destination_host)
                   << ", success: " << success << ", req_type: " << static_cast<int>(req_type);
        return send_direct(buffers, destination_host, destination_worker, GradusMessage::INVALIDATE_RESPONSE, table,
                           [&](Encoder& encoder) {
                               encoder << success << tid << value_offset << req_type << meta_ptr << origin_host_id
                                       << origin_worker_id << key_offset;
                           });
    }

  private:
    template <class Encode>
    static std::size_t send_anycast(MessageBuffers& buffers, HostId destination_host, GroupId destination_group,
                                    GradusMessage type, ITable& table, Encode&& encode) {
        auto message = buffers.make_anycast_message(destination_host, destination_group, static_cast<std::uint8_t>(type),
                                                    table.tableID(), table.partitionID());
        std::string payload;
        Encoder encoder(payload);
        encode(encoder);
        message.append_bytes(payload.data(), payload.size());
        const auto size = message.size();
        buffers.send_message(message);
        return size;
    }

    template <class Encode>
    static std::size_t send_direct(MessageBuffers& buffers, HostId destination_host, WorkerId destination_worker,
                                   GradusMessage type, ITable& table, Encode&& encode) {
        auto message = buffers.make_direct_message(destination_host, destination_worker, static_cast<std::uint8_t>(type),
                                                   table.tableID(), table.partitionID());
        std::string payload;
        Encoder encoder(payload);
        encode(encoder);
        message.append_bytes(payload.data(), payload.size());
        const auto size = message.size();
        buffers.send_message(message);
        return size;
    }
};

} // namespace star
