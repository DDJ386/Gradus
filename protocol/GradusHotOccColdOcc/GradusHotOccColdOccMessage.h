#pragma once

#include "common/CXLMemory.h"
#include "common/Encoder.h"
#include "common/MessageBuffers.h"
#include "core/ControlMessage.h"
#include "core/Table.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHelper.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMetadata.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccRWKey.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <locale>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

namespace star {

enum class GradusHotOccColdOccMessage : std::uint8_t {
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
    MESSAGE_NUMBER
};

enum class GradusHotOccColdOccRequestType : uint8_t {
    READ,
    WRITE,
    SCAN,
    DELETE,
    READ_WRITE,
};

class GradusHotOccColdOccMessageFactory {
  public:
    [[nodiscard]] static std::size_t new_read_request_message(MessageBuffers& buffers, HostId destination_host,
                                                              WorkerId destination_worker, ITable& table, const void* key,
                                                              uint32_t key_offset, bool write_lock = false) {
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::READ_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset << write_lock;
                    });
    }

    [[nodiscard]] static std::size_t new_read_response_message(MessageBuffers& buffers, HostId destination_host,
                                                               WorkerId destination_worker, ITable& table, bool success,
                                                               uint64_t tid, uint64_t cxl_value_offset,
                                                               uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::READ_RESPONSE, table,
                    [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_write_request_message(MessageBuffers& buffers, HostId destination_host,
                                                               WorkerId destination_worker, ITable& table, const void* key,
                                                               uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::WRITE_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset;
                    });
    }

    [[nodiscard]] static std::size_t new_write_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                WorkerId destination_worker, ITable& table, bool success,
                                                                uint64_t tid, uint64_t cxl_value_offset,
                                                                uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::WRITE_RESPONSE, table,
                    [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_scan_request_message(MessageBuffers& buffers, HostId destination_host,
                                                              WorkerId destination_worker, ITable& table, const void* min_key,
                                                              const void* max_key, uint64_t limit,
                                                              uint32_t key_offset) {
        /*
         * The structure of a scan request: (min_key, max_key, limit, key_offset)
         */
        DLOG(INFO) << "Creating scan request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", min_key: " << table.get_plain_key(min_key)
                   << ", max_key: " << table.get_plain_key(max_key) << ", to: " << static_cast<int>(destination_host);
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::SCAN_REQUEST, table,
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
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::SCAN_RESPONSE, table,
                    [&](Encoder& encoder) {
                        encoder << success << number;
                        for (const auto& key : key_list) encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset;
                    });
    }

    [[nodiscard]] static std::size_t new_delete_request_message(MessageBuffers& buffers, HostId destination_host,
                                                                WorkerId destination_worker, ITable& table, const void* key,
                                                                uint32_t key_offset) {
        DLOG(INFO) << "Creating delete request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host);
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::DELETE_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset;
                    });
    }

    [[nodiscard]] static std::size_t new_insert_request_message(MessageBuffers& buffers, HostId destination_host,
                                                                WorkerId destination_worker, ITable& table, const void* key,
                                                                uint32_t key_offset) {
        DLOG(INFO) << "Creating insert request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host);
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::INSERT_REQUEST, table,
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
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::INSERT_RESPONSE, table,
                    [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_delete_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                 WorkerId destination_worker, ITable& table, bool success,
                                                                 uint64_t tid, uint64_t cxl_value_offset,
                                                                 uint32_t key_offset) {
        DLOG(INFO) << "Creating delete response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success;
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::DELETE_RESPONSE, table,
                    [&](Encoder& encoder) { encoder << success << tid << cxl_value_offset << key_offset; });
    }

    [[nodiscard]] static std::size_t new_remove_request_message(MessageBuffers& buffers, HostId destination_host,
                                                                WorkerId destination_worker, ITable& table, const void* key) {
        DLOG(INFO) << "Creating remove request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host);
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::REMOVE_REQUEST, table,
                    [&](Encoder& encoder) { encoder.write_n_bytes(key, table.key_size()); });
    }

    [[nodiscard]] static std::size_t new_remove_response_message(MessageBuffers& buffers, HostId destination_host,
                                                                 WorkerId destination_worker, ITable& table, bool success) {
        DLOG(INFO) << "Creating remove response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success
                   << ", to: " << static_cast<int>(destination_host);
        return send(buffers, destination_host, destination_worker, GradusHotOccColdOccMessage::REMOVE_RESPONSE, table,
                    [&](Encoder& encoder) { encoder << success; });
    }

    [[nodiscard]] static std::size_t new_invalidate_request_message(
        MessageBuffers& buffers, HostId destination_host, WorkerId destination_worker, ITable& table, const void* key,
        GradusHotOccColdOccRequestType req_type, GradusHotOccColdOccMetadataLocal* meta_ptr,
        HostId origin_host_id, WorkerId origin_worker_id, uint32_t key_offset) {
        DLOG(INFO) << "Creating invalidate request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << static_cast<int>(destination_host) << ", req_type: " << static_cast<int>(req_type)
                   << ", key_offset: " << key_offset;
        return send(buffers, destination_host, destination_worker,
                    GradusHotOccColdOccMessage::INVALIDATE_REQUEST, table, [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << req_type << meta_ptr << origin_host_id << origin_worker_id << key_offset;
                    });
    }

    [[nodiscard]] static std::size_t new_invalidate_response_message(
        MessageBuffers& buffers, HostId destination_host, WorkerId destination_worker, ITable& table, bool success,
        uint64_t tid, uint64_t value_offset, GradusHotOccColdOccRequestType req_type,
        GradusHotOccColdOccMetadataLocal* meta_ptr, HostId origin_host_id, WorkerId origin_worker_id,
        uint32_t key_offset) {
        DLOG(INFO) << "Creating invalidate response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", to: " << static_cast<int>(destination_host)
                   << ", success: " << success << ", req_type: " << static_cast<int>(req_type);
        return send(buffers, destination_host, destination_worker,
                    GradusHotOccColdOccMessage::INVALIDATE_RESPONSE, table, [&](Encoder& encoder) {
                        encoder << success << tid << value_offset << req_type << meta_ptr << origin_host_id
                                << origin_worker_id << key_offset;
                    });
    }

  private:
    template <class Encode>
    static std::size_t send(MessageBuffers& buffers, HostId destination_host, WorkerId destination_worker,
                            GradusHotOccColdOccMessage type, ITable& table, Encode&& encode) {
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

class GradusHotOccColdOccMessageHandler {
    using Transaction = GradusHotOccColdOccTransaction;
    using Handler = std::function<void(const Message&, MessageBuffers&, ITable&, Transaction*)>;

    static void mark_matching_read_key_write_locked(Transaction* txn, GradusHotOccColdOccRWKey& rw_key) {
        auto read_set_pos = rw_key.get_read_set_pos();
        if (read_set_pos == -1) {
            return;
        }
        CHECK(read_set_pos < txn->readSet.size());
        txn->readSet[read_set_pos].set_write_lock_bit();
    }

    static void read_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::READ_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        uint32_t key_offset;
        bool write_lock;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + key_size + sizeof(key_offset) + sizeof(write_lock));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> key_offset >> write_lock;

        DLOG(INFO) << "Handling read request for table_id: " << table_id << ", partition_id: " << partition_id
                   << " for transaction " << txn->transaction_id << ", from node: " << source_node_id
                   << ", key: " << table.get_plain_key(key) << ", write_lock: " << write_lock;

        auto row = table.search(key);
        auto [meta_ptr, data_ptr] = row;
        auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta_ptr);
        void* ldata = static_cast<void*>(data_ptr);

        if (meta_ptr == nullptr || data_ptr == nullptr) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size +=
                GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, false, 0, 0, key_offset);
            DLOG(ERROR) << "Failed to find the key for read request for table_id: " << table.tableID()
                        << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }

        std::unique_lock lg(lmeta);
        if (!lmeta.is_valid() || lmeta.get_pending() != 0 || lmeta.is_row_locked()) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size +=
                GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, false, 0, 0, key_offset);
            DLOG(INFO) << "Failed to acquire lock for read request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }

        uint64_t tid = lmeta.load_tid();
        uint64_t cxl_value_offset = cxl_pointer_to_offset(ldata);

        if (write_lock) {
            std::size_t self = txn->coordinator_id;
            if (lmeta.is_shared()) {
                auto ownership = lmeta.get_ownership();
                int pending = 0;
                for (std::size_t i = 0; i < lmeta.ownership_size(); ++i) {
                    if (i == source_node_id || i == self) {
                        continue;
                    }
                    if (ownership & (1 << i)) {
                        const auto destination_host = static_cast<HostId>(i);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                        pending += 1;
                        txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                            buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::READ_WRITE, &lmeta, source_node_id, source_worker_id, key_offset);
                    }
                }
                lmeta.set_pending(pending);
                if (lmeta.has_ownership(self)) {
                    lmeta.reset_ownership(self);
                    GradusHotOccColdOccHelper::clflush(ldata, value_size);
                }
                if (pending == 0) {
                    const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                    lmeta.set_ownership(source_node_id);
                    lmeta.set_exclusive();
                    CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
                    txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(
                        buffers, destination_host, destination_worker, table, true, tid, cxl_value_offset, key_offset);
                }
                return;
            }

            std::size_t owner = lmeta.get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
                const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                     cxl_value_offset, key_offset);
                return;
            }

            CHECK(lmeta.ownership_count() == 1);
            if (owner != self) {
                lmeta.set_pending(1);
                CHECK(lmeta.has_ownership(owner));
                const auto destination_host = static_cast<HostId>(owner);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                    buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::READ_WRITE, &lmeta, source_node_id, source_worker_id, key_offset);
                return;
            }

            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            lmeta.reset_ownership(self);
            lmeta.set_ownership(source_node_id);
            lmeta.set_exclusive();
            CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
            GradusHotOccColdOccHelper::clflush(ldata, value_size);
            txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                 cxl_value_offset, key_offset);
            return;
        }

        if (lmeta.is_shared()) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            lmeta.set_ownership(source_node_id);
            CHECK(lmeta.has_ownership(source_node_id));
            txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                 cxl_value_offset, key_offset);
            return;
        }

        std::size_t owner = lmeta.get_owner();
        if (owner == source_node_id) {
            // If the requester is the owner, we can directly respond without sending an invalidate request to itself
            CHECK(lmeta.has_ownership(source_node_id));
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                 cxl_value_offset, key_offset);
            return;
        }

        if (owner != txn->coordinator_id) {
            // If the owner is not ourself, then we need to send an invalidate request to the owner node
            lmeta.inc_pending();
            CHECK(lmeta.has_ownership(owner));
            const auto destination_host = static_cast<HostId>(owner);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::READ, &lmeta, source_node_id, source_worker_id, key_offset);
            return;
        }

        // If the owner is ourself, we can handle this request without invalidate
        CHECK(lmeta.has_ownership(owner));
        const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();

        // If we have the ownership and the row is not locked, we transfer the ownership to the requester and respond
        // with the value
        lmeta.set_shared();
        lmeta.set_ownership(source_node_id);
        CHECK(lmeta.has_ownership(source_node_id));
        GradusHotOccColdOccHelper::clflush(ldata, value_size);
        txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                             cxl_value_offset, key_offset);
    }

    static void read_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::READ_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        bool success;
        uint64_t tid;
        uint64_t value_offset;
        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + sizeof(success) + sizeof(tid) + sizeof(value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> tid >> value_offset >> key_offset;

        DLOG(INFO) << "Handling read response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            DLOG(INFO) << "Failed to read value for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
            txn->set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
            return;
        }

        void* data_ptr = cxl_offset_to_pointer(value_offset);

        GradusHotOccColdOccRWKey& rw_key = txn->readSet[key_offset];
        const void* rkey = rw_key.get_key();

        auto [meta, data] = table.search(rkey);

        if (meta == nullptr || data == nullptr) {
            bool success = table.insert_alias(rkey, data_ptr);
            std::tie(meta, data) = table.search(rkey);

            if (success) {
                CHECK(data == data_ptr);
            } else {
                CHECK(meta != nullptr && data != nullptr);
            }
        } else if (data != data_ptr) {
            table.update_alias(rkey, data_ptr);
        }

        auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
        std::unique_lock lg(rmeta);
        if (!rmeta.is_valid() || rmeta.is_row_locked()) {
            DLOG(INFO) << "Failed to set ownership for read response for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
            txn->set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
            return;
        }
        const bool lock_for_write = rw_key.get_write_request_bit() || rw_key.get_delete_request_bit();
        rmeta.set_ownership(lock_for_write ? GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE
                                           : GradusHotOccColdOccMetadataRemote::Ownership::SHARED);
        rmeta.set_tid_from_message(tid);
        auto read_tid = GradusHotOccColdOccHelper::read(rmeta, rw_key.get_value(), data_ptr, value_size);
        rw_key.set_meta(meta);
        rw_key.set_tid(read_tid);
    }

    static void write_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::WRITE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size() == Message::kHeaderSize + key_size + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> key_offset;

        DLOG(INFO) << "Handling write request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto row = table.search(key);
        auto [meta_ptr, data_ptr] = row;
        CHECK(meta_ptr != nullptr && data_ptr != nullptr)
            << "Fatal error: the key does not exist in the table, but we receive a write request for it. key: "
            << table.get_plain_key(key);

        auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta_ptr);
        void* ldata = static_cast<void*>(data_ptr);

        uint64_t tid = lmeta.load_tid();
        uint64_t cxl_value_offset = cxl_pointer_to_offset(ldata);
        std::size_t self = txn->coordinator_id;

        std::unique_lock lg(lmeta);
        if (!lmeta.is_valid() || lmeta.get_pending() != 0 || lmeta.is_row_locked()) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size +=
                GradusHotOccColdOccMessageFactory::new_write_response_message(buffers, destination_host, destination_worker, table, false, 0, 0, key_offset);
            DLOG(INFO) << "Failed to acquire lock for write request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }
        if (lmeta.is_shared()) {
            auto ownership = lmeta.get_ownership();
            int pending = 0;
            for (std::size_t i = 0; i < lmeta.ownership_size(); ++i) {
                if (i == source_node_id || i == self)
                    continue;
                if (ownership & (1 << i)) {
                    const auto destination_host = static_cast<HostId>(i);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                    DLOG(INFO) << "Executor sending invalidate request to replica " << i << " for write request from "
                               << source_node_id;
                    pending += 1;
                    txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                        buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::WRITE, &lmeta, source_node_id, source_worker_id, key_offset);
                }
            }
            lmeta.set_pending(pending);
            if (lmeta.has_ownership(self)) {
                lmeta.reset_ownership(self);
                GradusHotOccColdOccHelper::clflush(ldata, value_size);
            }
            if (pending == 0) {
                const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                lmeta.set_ownership(source_node_id);
                lmeta.set_exclusive();
                CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
                txn->network_size += GradusHotOccColdOccMessageFactory::new_write_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                      cxl_value_offset, key_offset);
            }
        } else {
            std::size_t owner = lmeta.get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
                const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_write_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                      cxl_value_offset, key_offset);
                return;
            }
            CHECK(lmeta.ownership_count() == 1);
            if (owner != self) {
                DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for write request from "
                           << source_node_id;

                lmeta.set_pending(1);
                CHECK(lmeta.has_ownership(owner));
                const auto destination_host = static_cast<HostId>(owner);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                    buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::WRITE, &lmeta, source_node_id, source_worker_id, key_offset);
                return;
            }

            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();

            lmeta.reset_ownership(self);
            lmeta.set_ownership(source_node_id);
            lmeta.set_exclusive();
            CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
            GradusHotOccColdOccHelper::clflush(ldata, value_size);
            txn->network_size += GradusHotOccColdOccMessageFactory::new_write_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                  cxl_value_offset, key_offset);
        }
    }

    static void write_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::WRITE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        bool success;
        uint64_t tid;
        uint64_t cxl_value_offset;
        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + sizeof(success) + sizeof(tid) + sizeof(cxl_value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> tid >> cxl_value_offset >> key_offset;

        DLOG(INFO) << "Handling write response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            DLOG(INFO) << "Failed to write value for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
            txn->set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
            return;
        }

        void* data_ptr = cxl_offset_to_pointer(cxl_value_offset);

        GradusHotOccColdOccRWKey& rw_key = txn->writeSet[key_offset];
        const void* wkey = rw_key.get_key();

        auto [meta, data] = table.search(wkey);

        if (meta == nullptr || data == nullptr) {
            bool success = table.insert_alias(wkey, data_ptr);
            std::tie(meta, data) = table.search(wkey);

            CHECK(success) << "Failed to insert ownership record for key: "
                           << std::string_view((const char*)wkey, table.key_size());
        } else if (data != data_ptr) {
            table.update_alias(wkey, data_ptr);
        }

        auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);

        std::unique_lock lg(rmeta);
        if (!rmeta.is_valid() || rmeta.is_row_locked()) {
            DLOG(INFO) << "Aborting txn: " << txn->transaction_id
                       << " due to lock failure in write response handler for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(wkey);
            txn->set_abort_source(GradusHotOccColdOccAbortSource::LOCK_WRITE_RESPONSE);
            return;
        }
        rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE);
        rmeta.store_tid(tid);
        rw_key.set_meta(meta);
        rw_key.set_tid(tid);
    }

    static void scan_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::SCAN_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        Decoder dec(stringPiece);
        const void* min_key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        const void* max_key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        uint64_t limit;
        uint32_t key_offset;
        dec >> limit >> key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + 2 * key_size + sizeof(limit) + sizeof(key_offset));

        DLOG(INFO) << "Handling scan request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", min_key: " << table.get_plain_key(min_key)
                   << ", max_key: " << table.get_plain_key(max_key) << ", limit: " << limit
                   << ", key_offset: " << key_offset;

        std::vector<const void*> key_list;
        auto scan_processor = [&](const void* key, void* meta, void* data, bool is_last_tuple) -> bool {
            CHECK(key != nullptr);
            CHECK(meta != nullptr);
            CHECK(data != nullptr);

            auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
            if (!lmeta.is_valid()) {
                return false;
            }

            if (limit != 0 && key_list.size() == limit) {
                return true;
            }

            if (table.compare_key(key, max_key) > 0) {
                return true;
            }

            if (table.compare_key(key, min_key) < 0) {
                return false;
            }

            if (key_list.size() > 0 && table.compare_key(key, key_list[key_list.size() - 1]) <= 0) {
                return false;
            }

            key_list.push_back(key);
            return false;
        };

        table.scan(min_key, scan_processor);
        const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
        txn->network_size +=
            GradusHotOccColdOccMessageFactory::new_scan_response_message(buffers, destination_host, destination_worker, table, true, key_list, key_offset);
    }

    static void scan_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::SCAN_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());

        Decoder dec(stringPiece);
        bool success;
        uint32_t number;
        uint32_t key_offset;
        dec >> success >> number;
        CHECK(input.size()
              == Message::kHeaderSize + sizeof(success) + sizeof(number) + number * key_size
                     + sizeof(key_offset));

        DLOG(INFO) << "Handling scan response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", success: " << success << ", number of keys: " << number;

        std::vector<const void*> key_list;
        for (auto i = 0u; i < number; ++i) {
            const void* key = dec.get_raw_ptr();
            dec.remove_prefix(key_size);
            DLOG(INFO) << "Received key in scan response: " << table.get_plain_key(key);
            key_list.push_back(key);
        }
        dec >> key_offset;

        CHECK(key_offset < txn->scanSet.size()) << "Invalid key offset in scan response: " << key_offset;
        GradusHotOccColdOccRWKey& scan_key = txn->scanSet[key_offset];
        CHECK(scan_key.get_scan_res_vec() != nullptr);
        auto& scan_results = *static_cast<std::vector<RowRef>*>(scan_key.get_scan_res_vec());

        DLOG(INFO) << "Start to process read for scan, partition_id: " << partition_id << ", table: " << table.tableID()
                   << ", transaction_id: " << txn->transaction_id
                   << ", number of keys in scan result: " << key_list.size();

        for (const auto& key : key_list) {
            void* value = txn->allocate_value_buffer(table_id, partition_id);
            scan_results.emplace_back(key, key_size, value);
            GradusHotOccColdOccRWKey readKey;
            readKey.set_table_id(table_id);
            readKey.set_partition_id(partition_id);
            const auto& scan_result = scan_results.back();
            readKey.set_key(scan_result.key);
            readKey.set_value(scan_result.value);
            if (scan_key.get_write_request_bit()) {
                readKey.set_write_request_bit();
            }
            if (scan_key.get_delete_request_bit()) {
                readKey.set_delete_request_bit();
            }
            if (scan_key.get_hotset_sample_bit()) {
                readKey.set_hotset_sample_bit();
            }

            DLOG(INFO) << "Trying to read for scan result, key: " << table.get_plain_key(scan_result.key);
            auto offset = txn->add_to_read_set(readKey);

            bool success = txn->readRequestHandler(table_id, partition_id, offset, scan_result.key, scan_result.value);

            if (!success) {
                DLOG(INFO) << "Failed to read scan value for table_id: " << table.tableID()
                           << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
                break;
            }
            DLOG(INFO) << "Read success for scan, key: " << table.get_plain_key(scan_result.key);
        }
        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
    }

    static void insert_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::INSERT_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size() == Message::kHeaderSize + key_size + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> key_offset;

        DLOG(INFO) << "Handling insert request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto [meta_ptr, data_ptr] = table.search(key);
        if (meta_ptr != nullptr || data_ptr != nullptr) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size +=
                GradusHotOccColdOccMessageFactory::new_insert_response_message(buffers, destination_host, destination_worker, table, false, 0, 0, key_offset);
            return;
        }

        std::vector<char> zero_value(value_size, 0);
        bool success = table.insert(key, zero_value.data(), true);
        if (!success) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size +=
                GradusHotOccColdOccMessageFactory::new_insert_response_message(buffers, destination_host, destination_worker, table, false, 0, 0, key_offset);
            return;
        }

        std::tie(meta_ptr, data_ptr) = table.search(key);
        CHECK(meta_ptr != nullptr && data_ptr != nullptr);

        auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta_ptr);
        {
            std::unique_lock lg(lmeta);
            lmeta.set_valid(true);
            lmeta.set_ownership(source_node_id);
            lmeta.set_exclusive();
        }

        uint64_t tid = lmeta.load_tid();
        uint64_t cxl_value_offset = cxl_pointer_to_offset(data_ptr);
        GradusHotOccColdOccHelper::clflush(data_ptr, value_size);
        const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
        txn->network_size += GradusHotOccColdOccMessageFactory::new_insert_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                               cxl_value_offset, key_offset);
    }

    static void insert_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::INSERT_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto stringPiece = input.payload();

        bool success;
        uint64_t tid;
        uint64_t cxl_value_offset;
        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + sizeof(success) + sizeof(tid) + sizeof(cxl_value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> tid >> cxl_value_offset >> key_offset;

        DLOG(INFO) << "Handling insert response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            txn->set_abort_source(GradusHotOccColdOccAbortSource::INSERT);
            return;
        }

        void* data_ptr = cxl_offset_to_pointer(cxl_value_offset);
        GradusHotOccColdOccRWKey& rw_key = txn->insertSet[key_offset];
        const void* ikey = rw_key.get_key();

        auto [meta, data] = table.search(ikey);
        if (meta == nullptr || data == nullptr) {
            bool insert_success = table.insert_alias(ikey, data_ptr, true);
            std::tie(meta, data) = table.search(ikey);
            CHECK(insert_success && meta != nullptr && data == data_ptr)
                << "Failed to insert alias for remote insert key: " << table.get_plain_key(ikey);
        } else if (data != data_ptr) {
            table.update_alias(ikey, data_ptr);
        }

        rw_key.set_meta(meta);
        rw_key.set_tid(tid);
        rw_key.set_materialized();

        auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
        std::unique_lock lg(rmeta);
        rmeta.set_valid(true);
        rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE);
        rmeta.store_tid(tid);
    }

    static void delete_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::DELETE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size() == Message::kHeaderSize + key_size + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> key_offset;

        DLOG(INFO) << "Handling delete request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto [meta_ptr, data_ptr] = table.search(key);
        CHECK(meta_ptr != nullptr && data_ptr != nullptr);

        auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta_ptr);
        void* ldata = static_cast<void*>(data_ptr);

        uint64_t tid = lmeta.load_tid();
        uint64_t cxl_value_offset = cxl_pointer_to_offset(ldata);

        std::unique_lock lg(lmeta);
        if (!lmeta.is_valid() || lmeta.get_pending() != 0 || lmeta.is_row_locked()) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size +=
                GradusHotOccColdOccMessageFactory::new_delete_response_message(buffers, destination_host, destination_worker, table, false, 0, 0, key_offset);
            DLOG(INFO) << "Conflicting delete request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }
        std::size_t self = txn->coordinator_id;
        if (lmeta.is_shared()) {
            auto ownership = lmeta.get_ownership();
            int pending = 0;
            for (std::size_t i = 0; i < lmeta.ownership_size(); ++i) {
                if (i == source_node_id || i == self)
                    continue;
                if (ownership & (1 << i)) {
                    pending += 1;
                    const auto destination_host = static_cast<HostId>(i);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                    DLOG(INFO) << "Executor sending invalidate request to replica " << i << " for delete request from "
                               << source_node_id;
                    txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                        buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::DELETE, &lmeta, source_node_id, source_worker_id, key_offset);
                }
            }
            lmeta.set_pending(pending);
            if (lmeta.has_ownership(self)) {
                lmeta.reset_ownership(self);
                GradusHotOccColdOccHelper::clflush(ldata, value_size);
            }
            if (pending == 0) {
                lmeta.set_ownership(source_node_id);
                lmeta.set_exclusive();
                CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
                const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_delete_response_message(
                    buffers, destination_host, destination_worker, table, true, tid, cxl_value_offset, key_offset);
            }
        } else {
            std::size_t owner = lmeta.get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
                const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_delete_response_message(
                    buffers, destination_host, destination_worker, table, true, tid, cxl_value_offset, key_offset);
                return;
            }
            CHECK(lmeta.ownership_count() == 1);
            if (owner != self) {
                DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for delete request from "
                           << source_node_id;

                lmeta.set_pending(1);
                CHECK(lmeta.has_ownership(owner));
                const auto destination_host = static_cast<HostId>(owner);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
                txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                    buffers, destination_host, destination_worker, table, key, GradusHotOccColdOccRequestType::DELETE, &lmeta, source_node_id, source_worker_id, key_offset);
                return;
            }

            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            lmeta.reset_ownership(self);
            lmeta.set_ownership(source_node_id);
            lmeta.set_exclusive();
            CHECK(lmeta.ownership_count() == 1 && lmeta.has_ownership(source_node_id));
            GradusHotOccColdOccHelper::clflush(ldata, value_size);
            txn->network_size += GradusHotOccColdOccMessageFactory::new_delete_response_message(buffers, destination_host, destination_worker, table, true, tid,
                                                                                   cxl_value_offset, key_offset);
        }
        DLOG(INFO) << "Finished handling delete request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id;
    }

    static void delete_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::DELETE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        bool success;
        uint64_t tid;
        uint64_t cxl_value_offset;
        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + sizeof(success) + sizeof(tid) + sizeof(cxl_value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> tid >> cxl_value_offset >> key_offset;

        DLOG(INFO) << "Handling delete response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            DLOG(INFO) << "Failed to delete value for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
            txn->set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
            return;
        }

        void* data_ptr = cxl_offset_to_pointer(cxl_value_offset);

        GradusHotOccColdOccRWKey& rw_key = txn->deleteSet[key_offset];
        const void* wkey = rw_key.get_key();

        auto [meta, data] = table.search(wkey);

        if (meta == nullptr || data == nullptr) {
            bool success = table.insert_alias(wkey, data_ptr);
            std::tie(meta, data) = table.search(wkey);

            CHECK(success) << "Failed to insert ownership record for key: "
                           << std::string_view((const char*)wkey, table.key_size());
        } else if (data != data_ptr) {
            table.update_alias(wkey, data_ptr);
        }

        auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
        std::unique_lock lg(rmeta);
        if (!rmeta.is_valid() || rmeta.is_row_locked()) {
            DLOG(INFO) << "Aborting txn: " << txn->transaction_id
                       << " due to lock failure in delete response handler for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(wkey);
            txn->set_abort_source(GradusHotOccColdOccAbortSource::LOCK_DELETE_RESPONSE);
            return;
        }
        rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE);
        rmeta.store_tid(tid);
        rw_key.set_meta(meta);
        rw_key.set_tid(tid);
    }

    static void remove_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::REMOVE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto stringPiece = input.payload();

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size() == Message::kHeaderSize + key_size);

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();

        DLOG(INFO) << "Handling remove request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto [meta_ptr, data_ptr] = table.search(key);
        bool success = false;
        if (meta_ptr == nullptr || data_ptr == nullptr) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_remove_response_message(buffers, destination_host, destination_worker, table, success);
            return;
        }

        auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta_ptr);
        {
            std::unique_lock lg(lmeta);
            lmeta.set_valid(false);
        }

        success = table.remove(key);
        if (success) {
            txn->retire_object(meta_ptr, sizeof(GradusHotOccColdOccMetadataLocal), CXLCCType::SWcc);
            txn->retire_object(data_ptr, table.value_size(), CXLCCType::SWcc);
        }

        const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
        txn->network_size += GradusHotOccColdOccMessageFactory::new_remove_response_message(buffers, destination_host, destination_worker, table, success);
    }

    static void remove_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::REMOVE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto stringPiece = input.payload();

        bool success;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size() == Message::kHeaderSize + sizeof(success));

        Decoder dec(stringPiece);
        dec >> success;

        DLOG(INFO) << "Handling remove response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", success: " << success;

        CHECK(success) << "Remote remove failed for table_id: " << table.tableID()
                       << ", partition_id: " << table.partitionID() << ", source_node_id: " << source_node_id;
        CHECK(txn->pendingResponses > 0);
        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
    }

    static void invalidate_request_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::INVALIDATE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        GradusHotOccColdOccRequestType req_type;
        GradusHotOccColdOccMetadataLocal* lmeta_ptr;
        HostId origin_host_id;
        WorkerId origin_worker_id;
        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + key_size + sizeof(req_type)
                      + sizeof(lmeta_ptr) // NOLINT::bugprone-sizeof-expression
                      + sizeof(origin_host_id) + sizeof(origin_worker_id) + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> req_type >> lmeta_ptr >> origin_host_id >> origin_worker_id >> key_offset;

        DLOG(INFO) << "Handling invalidate request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto row = table.search(key);
        auto [meta_ptr, data_ptr] = row;

        if (meta_ptr == nullptr || data_ptr == nullptr) {
            // This can happen when the invalidate request arrives at the remote node before the read/write request that
            // creates the key. We wait for a short time and check again.
            constexpr std::size_t max_retry = 3;
            for (int i = 0; i < 3; ++i) {
                std::this_thread::sleep_for(std::chrono::duration(std::chrono::microseconds(1000)));
                std::tie(meta_ptr, data_ptr) = table.search(key);
                if (meta_ptr != nullptr && data_ptr != nullptr) {
                    break;
                }
            }
        }

        if (meta_ptr == nullptr || data_ptr == nullptr) {
            DLOG(ERROR) << "Failed to find key for invalidate request after retry, key: " << table.get_plain_key(key);
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_response_message(
                buffers, destination_host, destination_worker, table, false, 0, 0, req_type, lmeta_ptr,
                origin_host_id, origin_worker_id, key_offset);
            return;
        }

        auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta_ptr);

        void* rdata = static_cast<void*>(data_ptr);
        uint64_t value_offset = cxl_pointer_to_offset(rdata);

        bool shared = (req_type == GradusHotOccColdOccRequestType::READ || req_type == GradusHotOccColdOccRequestType::SCAN);
        std::unique_lock lg(rmeta);
        if (!rmeta.is_valid() || rmeta.is_row_locked()) {
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_response_message(
                buffers, destination_host, destination_worker, table, false, 0, 0, req_type, lmeta_ptr,
                origin_host_id, origin_worker_id, key_offset);
            return;
        }
        if (rmeta.get_ownership() >= GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE) {
            if (shared) {
                rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::SHARED);
            } else {
                rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::NONE);
                GradusHotOccColdOccHelper::clflush(rdata, value_size);
            }
            auto tid = rmeta.load_tid();
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_response_message(
                buffers, destination_host, destination_worker, table, true, tid, value_offset, req_type, lmeta_ptr,
                origin_host_id, origin_worker_id, key_offset);
        } else { // the ownership is SHARED or NONE
            if (shared) {
                rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::SHARED);
            } else {
                rmeta.set_ownership(GradusHotOccColdOccMetadataRemote::Ownership::NONE);
                GradusHotOccColdOccHelper::clflush(rdata, value_size);
            }
            auto tid = rmeta.load_tid();
            const auto destination_host = static_cast<HostId>(source_node_id);
            const auto destination_worker = destination_host == source_node_id ? source_worker_id : buffers.worker_id();
            txn->network_size += GradusHotOccColdOccMessageFactory::new_invalidate_response_message(
                buffers, destination_host, destination_worker, table, true, tid, value_offset, req_type, lmeta_ptr,
                origin_host_id, origin_worker_id, key_offset);
        }
        DLOG(INFO) << "Finished handling invalidate request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", key: " << table.get_plain_key(key);
    }

    static void invalidate_response_handler(const Message& input, MessageBuffers& buffers, ITable& table, Transaction* txn) {
        const auto source_node_id = input.source_host_id();
        const auto source_worker_id = input.source_worker_id();
        DCHECK(input.message_type() == static_cast<uint32_t>(GradusHotOccColdOccMessage::INVALIDATE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = input.payload();

        bool success;
        uint64_t tid;
        uint64_t value_offset;
        GradusHotOccColdOccRequestType req_type;
        GradusHotOccColdOccMetadataLocal* lmeta_ptr;
        HostId origin_host_id;
        WorkerId origin_worker_id;
        uint32_t key_offset;

        DCHECK(table_id == input.table_id());
        DCHECK(partition_id == input.partition_id());
        DCHECK(input.size()
               == Message::kHeaderSize + sizeof(success) + sizeof(tid) + sizeof(value_offset)
                      + sizeof(req_type) + sizeof(lmeta_ptr) // NOLINT:bugprone-sizeof-expression
                      + sizeof(origin_host_id) + sizeof(origin_worker_id) + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> tid >> value_offset >> req_type >> lmeta_ptr >> origin_host_id >> origin_worker_id
            >> key_offset;
        auto& lmeta = *lmeta_ptr;

        bool shared = (req_type == GradusHotOccColdOccRequestType::READ || req_type == GradusHotOccColdOccRequestType::SCAN);
        bool read_write = (req_type == GradusHotOccColdOccRequestType::READ_WRITE);
        bool for_delete = (req_type == GradusHotOccColdOccRequestType::DELETE);
        DLOG(INFO) << "Handling invalidate response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", success: " << success << ", req_type: " << static_cast<uint64_t>(req_type)
                   << ", key_offset:" << key_offset;

        std::unique_lock lg(lmeta);
        CHECK(!lmeta.is_row_locked());
        CHECK(lmeta.is_valid());
        if (shared) {
            lmeta.dec_pending();
            if (lmeta.get_pending() > 0) {
                return;
            }

            if (success) {
                lmeta.set_shared();
                lmeta.set_ownership(origin_host_id);
                lmeta.store_tid(tid);
            }

            if (origin_host_id != buffers.host_id() || origin_worker_id != buffers.worker_id()) {
                if (!success) {
                    DLOG(INFO) << "Failed to set shared ownership for invalidate response handler for table_id: "
                               << table.tableID() << ", partition_id: " << table.partitionID()
                               << ", txn_id: " << txn->transaction_id;
                }
                const auto destination_host = static_cast<HostId>(origin_host_id);
                const auto destination_worker = origin_worker_id;
                txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(buffers, destination_host, destination_worker, table, success,
                                                                                     tid, value_offset, key_offset);
                return;
            }

            txn->pendingResponses--;
            DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                       << ", pendingResponses: " << txn->pendingResponses;
            if (!success) {
                DLOG(INFO) << "Failed to invalidate value for table_id: " << table.tableID()
                           << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
                txn->set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return;
            }

            void* value_ptr = cxl_offset_to_pointer(value_offset);
            GradusHotOccColdOccRWKey& readKey = txn->readSet[key_offset];
            CHECK(lmeta.has_ownership(origin_host_id));
            std::memcpy(readKey.get_value(), value_ptr, value_size);
            readKey.set_meta(&lmeta);
            readKey.set_tid(tid);
        } else {
            if (success) {
                lmeta.reset_ownership(source_node_id);
            }

            lmeta.dec_pending();
            if (lmeta.get_pending() > 0) {
                return;
            }

            if (lmeta.get_ownership() == 0) {
                lmeta.set_ownership(origin_host_id);
                lmeta.set_exclusive();
                lmeta.store_tid(tid);
            } else {
                success = false;
            }

            if (origin_host_id != buffers.host_id() || origin_worker_id != buffers.worker_id()) {
                if (!success) {
                    DLOG(INFO) << "Failed to set exclusive ownership for invalidate response handler for table_id: "
                               << table.tableID() << ", partition_id: " << table.partitionID()
                               << ", txn_id: " << txn->transaction_id;
                }
                const auto destination_host = static_cast<HostId>(origin_host_id);
                const auto destination_worker = origin_worker_id;
                if (read_write) {
                    txn->network_size += GradusHotOccColdOccMessageFactory::new_read_response_message(
                        buffers, destination_host, destination_worker, table, success, tid, value_offset, key_offset);
                } else if (req_type == GradusHotOccColdOccRequestType::DELETE) {
                    txn->network_size += GradusHotOccColdOccMessageFactory::new_delete_response_message(
                        buffers, destination_host, destination_worker, table, success, tid, value_offset, key_offset);
                } else if (req_type == GradusHotOccColdOccRequestType::WRITE) {
                    txn->network_size += GradusHotOccColdOccMessageFactory::new_write_response_message(
                        buffers, destination_host, destination_worker, table, success, tid, value_offset, key_offset);
                } else {
                    CHECK(false) << "Invalid request type in invalidate response handler: "
                                 << static_cast<int>(req_type);
                }
                return;
            }

            txn->pendingResponses--;
            DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                       << ", pendingResponses: " << txn->pendingResponses;
            if (!success) {
                DLOG(INFO) << "Failed to invalidate value for table_id: " << table.tableID()
                           << ", partition_id: " << table.partitionID() << " for transaction " << txn->transaction_id;
                txn->set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return;
            }
            CHECK(lmeta.ownership_count() == 1);
            lmeta.store_tid(tid);
            GradusHotOccColdOccRWKey& rw_key = read_write                         ? txn->readSet[key_offset]
                                  : (req_type == GradusHotOccColdOccRequestType::DELETE) ? txn->deleteSet[key_offset]
                                  : (req_type == GradusHotOccColdOccRequestType::WRITE)  ? txn->writeSet[key_offset]
                                                                      : txn->scanSet[key_offset];
            if (read_write) {
                void* value_ptr = cxl_offset_to_pointer(value_offset);
                std::memcpy(rw_key.get_value(), value_ptr, value_size);
                rw_key.set_meta(&lmeta);
                rw_key.set_tid(tid);
            }
        }
    }

  public:
    static std::vector<Handler> get_message_handlers() {
        std::vector<Handler> v;
        // v.resize(static_cast<int>(ControlMessage::NFIELDS));
        v.resize(static_cast<int>(GradusHotOccColdOccMessage::MESSAGE_NUMBER));
        v[static_cast<int>(GradusHotOccColdOccMessage::READ_REQUEST)] = read_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::READ_RESPONSE)] = read_response_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::WRITE_REQUEST)] = write_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::WRITE_RESPONSE)] = write_response_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::SCAN_REQUEST)] = scan_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::SCAN_RESPONSE)] = scan_response_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::INSERT_REQUEST)] = insert_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::INSERT_RESPONSE)] = insert_response_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::DELETE_REQUEST)] = delete_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::DELETE_RESPONSE)] = delete_response_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::REMOVE_REQUEST)] = remove_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::REMOVE_RESPONSE)] = remove_response_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::INVALIDATE_REQUEST)] = invalidate_request_handler;
        v[static_cast<int>(GradusHotOccColdOccMessage::INVALIDATE_RESPONSE)] = invalidate_response_handler;
        return v;
    }

  private:
};
} // namespace star
