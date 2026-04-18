#pragma once

#include "common/CXLMemory.h"
#include "common/Encoder.h"
#include "common/Message.h"
#include "common/MessagePiece.h"
#include "core/ControlMessage.h"
#include "core/Table.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/Gradus/GradusMetadata.h"
#include "protocol/Gradus/GradusRWKey.h"
#include "protocol/Gradus/GradusTransaction.h"

#include <cstddef>
#include <glog/logging.h>

#include <cstdint>
#include <locale>
#include <memory>
#include <mutex>
#include <tuple>
#include <utility>
#include <vector>

#ifdef __x86_64__
#include <x86intrin.h>
#endif

namespace star {

enum class GradusMessage {
    READ_REQUEST = static_cast<int>(ControlMessage::NFIELDS),
    READ_RESPONSE,
    WRITE_REQUEST,
    WRITE_RESPONSE,
    SCAN_REQUEST,
    SCAN_RESPONSE,
    INSERT_REQUEST,
    INSERT_RESPONSE,
    DELETE_REQUEST,
    DELETE_RESPONSE,
    INVALIDATE_REQUEST,
    INVALIDATE_RESPONSE,
    MESSAGE_NUMBER
};

enum class RequestType : uint8_t {
    READ,
    WRITE,
    SCAN,
    DELETE,
};

class GradusMessageFactory {
  public:
    static std::size_t new_read_request_message(Message& message, ITable& table, const void* key, uint32_t key_offset) {
        /*
         * The structure of a read request: (primary key, key_offset)
         */
        DLOG(INFO) << "Creating read request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << message.get_dest_node_id();
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + key_size + sizeof(key_offset);

        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::READ_REQUEST),
                                                                message_size, table_id, partition_id);

        encoder.write_n_bytes(key, key_size);
        encoder << key_offset;

        message.flush();

        return message_size;
    }

    static std::size_t new_read_response_message(Message& message, ITable& table, bool success, uint64_t ccmeta_offset,
                                                 uint64_t cxl_value_offset, uint32_t key_offset) {
        /*
         * The structure of a read response: (success, cc metadata offset, value pointer, key_offset)
         */
        DLOG(INFO) << "Creating read response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto value_size = table.value_size();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset)
                            + sizeof(cxl_value_offset) + sizeof(key_offset);

        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::READ_RESPONSE),
                                                                message_size, table_id, partition_id);

        encoder << success << ccmeta_offset << cxl_value_offset << key_offset;

        message.flush();

        return message_size;
    }

    static std::size_t new_write_request_message(Message& message, ITable& table, const void* key,
                                                 uint32_t key_offset) {
        /*
         * The structure of a write request: (primary key, key_offset)
         */
        DLOG(INFO) << "Creating write request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << message.get_dest_node_id() << ", key ptr: " << key;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + key_size + sizeof(key_offset);

        Encoder encoder(message.data);
        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::WRITE_REQUEST),
                                                                message_size, table_id, partition_id);
        encoder.write_n_bytes(key, key_size);
        encoder << key_offset;
        message.flush();

        return message_size;
    }

    static std::size_t new_write_response_message(Message& message, ITable& table, bool success, uint64_t ccmeta_offset,
                                                  uint64_t cxl_value_offset, uint32_t key_offset) {
        /*
         * The structure of a write response: (success, cc metadata offset, value pointer, key_offset)
         */
        DLOG(INFO) << "Creating write response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset)
                            + sizeof(cxl_value_offset) + sizeof(key_offset);
        Encoder encoder(message.data);
        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::WRITE_RESPONSE),
                                                                message_size, table_id, partition_id);
        encoder << success << ccmeta_offset << cxl_value_offset << key_offset;
        message.flush();

        return message_size;
    }

    static std::size_t new_scan_request_message(Message& message, ITable& table, const void* min_key,
                                                const void* max_key, uint64_t limit, uint32_t key_offset) {
        /*
         * The structure of a scan request: (min_key, max_key, limit, key_offset)
         */
        DLOG(INFO) << "Creating scan request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", min_key: " << table.get_plain_key(min_key)
                   << ", max_key: " << table.get_plain_key(max_key) << ", to: " << message.get_dest_node_id();
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + 2 * key_size + sizeof(limit) + sizeof(key_offset);

        Encoder encoder(message.data);
        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::SCAN_REQUEST),
                                                                message_size, table_id, partition_id);
        encoder.write_n_bytes(min_key, key_size);
        encoder.write_n_bytes(max_key, key_size);
        encoder << limit << key_offset;
        message.flush();

        return message_size;
    }

    static std::size_t new_scan_response_message(Message& message, ITable& table, bool success,
                                                 std::vector<const void*>& key_list, uint32_t key_offset) {
        /*
         * The structure of a scan response: (success, number, key * number, key_offset)
         */
        DLOG(INFO) << "Creating scan response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success
                   << ", key_offset: " << key_offset;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        uint32_t number = key_list.size();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(number) + number * (key_size)
                            + sizeof(key_offset);

        Encoder encoder(message.data);
        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::SCAN_RESPONSE),
                                                                message_size, table_id, partition_id);
        encoder << success << number;
        for (const auto& key : key_list) {
            encoder.write_n_bytes(key, key_size);
        }
        encoder << key_offset;
        message.flush();

        return message_size;
    }

    static std::size_t new_delete_request_message(Message& message, ITable& table, const void* key,
                                                  uint32_t key_offset) {
        DLOG(INFO) << "Creating delete request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << message.get_dest_node_id();
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + key_size + sizeof(key_offset);

        Encoder encoder(message.data);
        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::DELETE_REQUEST),
                                                                message_size, table_id, partition_id);
        encoder.write_n_bytes(key, key_size);
        encoder << key_offset;
        message.flush();

        return message_size;
    }

    static std::size_t new_delete_response_message(Message& message, ITable& table, bool success,
                                                   uint64_t ccmeta_offset, uint64_t cxl_value_offset,
                                                   uint32_t key_offset) {
        DLOG(INFO) << "Creating delete response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset)
                            + sizeof(cxl_value_offset) + sizeof(key_offset);
        Encoder encoder(message.data);
        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::DELETE_RESPONSE),
                                                                message_size, table_id, partition_id);
        encoder << success << ccmeta_offset << cxl_value_offset << key_offset;
        message.flush();

        return message_size;
    }

    static std::size_t new_invalidate_request_message(Message& message, ITable& table, const void* key,
                                                      RequestType req_type, GradusMetadataLocal* meta_ptr,
                                                      uint32_t origin_node_id, uint32_t key_offset) {
        DLOG(INFO) << "Creating invalidate request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << message.get_dest_node_id() << ", req_type: " << static_cast<int>(req_type)
                   << ", key_offset: " << key_offset;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + key_size + sizeof(req_type)
                            + sizeof(meta_ptr) // NOLINT:bugprone-sizeof-expression
                            + sizeof(origin_node_id) + sizeof(key_offset);
        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(
            static_cast<uint32_t>(GradusMessage::INVALIDATE_REQUEST), message_size, table_id, partition_id);

        encoder.write_n_bytes(key, key_size);
        encoder << req_type << meta_ptr << origin_node_id << key_offset;

        message.flush();

        return message_size;
    }

    static std::size_t new_invalidate_response_message(Message& message, ITable& table, bool success,
                                                       uint64_t value_offset, RequestType req_type,
                                                       GradusMetadataLocal* meta_ptr, uint32_t origin_node_id,
                                                       uint32_t key_offset) {
        DLOG(INFO) << "Creating invalidate response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", to: " << message.get_dest_node_id()
                   << ", success: " << success << ", req_type: " << static_cast<int>(req_type);
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(value_offset) + sizeof(req_type)
                            + sizeof(meta_ptr) // NOLINT:bugprone-sizeof-expression
                            + sizeof(origin_node_id) + sizeof(key_offset);

        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(
            static_cast<uint32_t>(GradusMessage::INVALIDATE_RESPONSE), message_size, table_id, partition_id);

        encoder << success << value_offset << req_type << meta_ptr << origin_node_id << key_offset;

        message.flush();

        return message_size;
    }
};

class GradusMessageHandler {
    using Transaction = GradusTransaction;

    static void read_request_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                     std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::READ_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length() == MessagePiece::get_header_size() + key_size + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> key_offset;

        DLOG(INFO) << "Handling read request for table_id: " << table_id << ", partition_id: " << partition_id
                   << ", txn_id: " << txn->transaction_id << ", from node: " << source_node_id
                   << ", key: " << table.get_plain_key(key);

        auto row = table.search(key);
        auto [meta_ptr, data_ptr] = row;
        GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta_ptr);
        void* ldata = static_cast<void*>(data_ptr);

        CHECK(meta_ptr != nullptr && data_ptr != nullptr)
            << "Fatal error: the key does not exist in the table, but we receive a read request for it. key: "
            << table.get_plain_key(key);

        std::lock_guard lg(lmeta->latch);
        uint64_t ccmeta_offset = cxl_pointer_to_offset(lmeta->cc_meta);
        uint64_t cxl_value_offset = cxl_pointer_to_offset(ldata);
        if (!lmeta->is_valid) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_read_response_message(responseMessage, table, false, ccmeta_offset,
                                                            cxl_value_offset, key_offset);
            DLOG(INFO) << "Invalid read request for table_id: " << table.tableID() << " from node: " << source_node_id
                       << ", key: " << table.get_plain_key(key);
            return;
        }
        if (lmeta->pending != 0) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_read_response_message(responseMessage, table, false, ccmeta_offset,
                                                            cxl_value_offset, key_offset);
            DLOG(INFO) << "Conflicting read request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }

        if (lmeta->is_shared) {
            lmeta->ownership.set(source_node_id);
            Message& responseMessage = *(messages[source_node_id]);
            CHECK(lmeta->has_ownership(source_node_id));
            GradusMessageFactory::new_read_response_message(responseMessage, table, true, ccmeta_offset,
                                                            cxl_value_offset, key_offset);
        } else {
            std::size_t owner = lmeta->get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta->has_ownership(source_node_id));
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_read_response_message(responseMessage, table, true, ccmeta_offset,
                                                                cxl_value_offset, key_offset);
                return;
            }

            CHECK(lmeta->ownership.count() == 1);

            std::size_t self = txn->coordinator_id;
            if (owner != self) {
                lmeta->pending += 1;
                CHECK(lmeta->has_ownership(owner));
                Message& responseMessage = *(messages[owner]);
                GradusMessageFactory::new_invalidate_request_message(responseMessage, table, key, RequestType::READ,
                                                                     lmeta, source_node_id, key_offset);
            } else {
                CHECK(lmeta->has_ownership(owner));
                Message& responseMessage = *(messages[source_node_id]);
                if (lmeta->ref_cnt > 0) {
                    GradusMessageFactory::new_read_response_message(responseMessage, table, false, ccmeta_offset,
                                                                    cxl_value_offset, key_offset);
                } else {
                    lmeta->is_shared = true;
                    lmeta->ownership.set(source_node_id);
                    GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                    GradusHelper::clflush(ldata, value_size);
                    CHECK(lmeta->has_ownership(source_node_id));
                    GradusMessageFactory::new_read_response_message(responseMessage, table, true, ccmeta_offset,
                                                                    cxl_value_offset, key_offset);
                }
            }
        }
        DLOG(INFO) << "Finished handling read request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id;
    }

    static void read_response_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                      std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::READ_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        bool success;
        uint64_t ccmeta_offset;
        uint64_t value_offset;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset) + sizeof(value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> ccmeta_offset >> value_offset >> key_offset;

        DLOG(INFO) << "Handling read response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            txn->abort_ownership = true;
            return;
        }

        CCMetadata* ccmeta_ptr = static_cast<CCMetadata*>(cxl_offset_to_pointer(ccmeta_offset));
        void* data_ptr = cxl_offset_to_pointer(value_offset);

        GradusRWKey& rw_key = txn->readSet[key_offset];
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
        }

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);
        void* rdata = static_cast<void*&>(data);
        table.update_alias(rkey, rdata);
        {
            std::lock_guard lg(rmeta->latch);
            rmeta->ownership = GradusMetadataRemote::Ownership::SHARED;
            rmeta->cc_meta = ccmeta_ptr;
            auto [rts, wts] =
                GradusHelper::read(std::make_tuple(&ccmeta_ptr, &data_ptr), rw_key.get_value(), value_size);
            rw_key.set_meta(meta);
            rw_key.set_rts(rts);
            rw_key.set_wts(wts);
        }
    }

    static void write_request_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                      std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::WRITE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length() == MessagePiece::get_header_size() + key_size + sizeof(key_offset));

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

        GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta_ptr);
        void* ldata = static_cast<void*>(data_ptr);

        std::lock_guard lg(lmeta->latch);

        uint64_t ccmeta_offset = cxl_pointer_to_offset(lmeta->cc_meta);
        uint64_t cxl_value_offset = cxl_pointer_to_offset(ldata);

        if (!lmeta->is_valid) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_write_response_message(responseMessage, table, false, ccmeta_offset,
                                                             cxl_value_offset, key_offset);
            DLOG(INFO) << "Invalid write request for table_id: " << table.tableID() << " from node: " << source_node_id
                       << ", key: " << table.get_plain_key(key);
            return;
        }

        if (lmeta->pending != 0) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_write_response_message(responseMessage, table, false, ccmeta_offset,
                                                             cxl_value_offset, key_offset);
            DLOG(INFO) << "Conflicting write request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }

        std::size_t self = txn->coordinator_id;
        if (lmeta->is_shared) {
            for (std::size_t i = 0; i < lmeta->ownership.size(); ++i) {
                if (i == source_node_id || i == self)
                    continue;
                if (lmeta->has_ownership(i)) {
                    lmeta->pending += 1;
                    Message& responseMessage = *(messages[i]);
                    DLOG(INFO) << "Executor sending invalidate request to replica " << i << " for write request from "
                               << source_node_id;
                    GradusMessageFactory::new_invalidate_request_message(
                        responseMessage, table, key, RequestType::WRITE, lmeta, source_node_id, key_offset);
                }
            }
            if (lmeta->has_ownership(self)) {
                lmeta->ownership.reset(self);
                GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                GradusHelper::clflush(ldata, value_size);
            }
            if (lmeta->pending == 0) {
                lmeta->is_shared = false;
                lmeta->ownership.set(source_node_id);
                CHECK(lmeta->ownership.count() == 1 && lmeta->has_ownership(source_node_id));
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_write_response_message(responseMessage, table, true, ccmeta_offset,
                                                                 cxl_value_offset, key_offset);
            }
        } else {
            std::size_t owner = lmeta->get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta->ownership.count() == 1 && lmeta->has_ownership(source_node_id));
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_write_response_message(responseMessage, table, true, ccmeta_offset,
                                                                 cxl_value_offset, key_offset);
                return;
            }
            CHECK(lmeta->ownership.count() == 1);
            if (owner != self) {
                DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for write request from "
                           << source_node_id;

                lmeta->pending += 1;
                CHECK(lmeta->has_ownership(owner));
                Message& responseMessage = *(messages[owner]);
                GradusMessageFactory::new_invalidate_request_message(responseMessage, table, key, RequestType::WRITE,
                                                                     lmeta, source_node_id, key_offset);
            } else {
                Message& responseMessage = *(messages[source_node_id]);
                if (lmeta->ref_cnt > 0) {
                    GradusMessageFactory::new_write_response_message(responseMessage, table, false, ccmeta_offset,
                                                                     cxl_value_offset, key_offset);
                } else {
                    lmeta->is_shared = false;
                    lmeta->ownership.reset(self);
                    lmeta->ownership.set(source_node_id);
                    CHECK(lmeta->ownership.count() == 1 && lmeta->has_ownership(source_node_id));
                    GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                    GradusHelper::clflush(ldata, value_size);
                    GradusMessageFactory::new_write_response_message(responseMessage, table, true, ccmeta_offset,
                                                                     cxl_value_offset, key_offset);
                }
            }
        }
        DLOG(INFO) << "Finished handling write request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id;
    }

    static void write_response_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                       std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::WRITE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        bool success;
        uint64_t ccmeta_offset;
        uint64_t cxl_value_offset;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset) + sizeof(cxl_value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> ccmeta_offset >> cxl_value_offset >> key_offset;

        DLOG(INFO) << "Handling write response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            txn->abort_ownership = true;
            return;
        }

        CCMetadata* ccmeta_ptr = static_cast<CCMetadata*>(cxl_offset_to_pointer(ccmeta_offset));
        void* data_ptr = cxl_offset_to_pointer(cxl_value_offset);

        GradusRWKey& rw_key = txn->writeSet[key_offset];
        const void* wkey = rw_key.get_key();

        auto [meta, data] = table.search(wkey);

        if (meta == nullptr || data == nullptr) {
            bool success = table.insert_alias(wkey, data_ptr);
            std::tie(meta, data) = table.search(wkey);

            CHECK(success) << "Failed to insert ownership record for key: "
                           << std::string_view((const char*)wkey, table.key_size());
        }

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);
        table.update_alias(wkey, data);
        uint64_t wts, rts;
        {
            std::lock_guard lg(rmeta->latch);
            rmeta->ownership = GradusMetadataRemote::Ownership::EXCLUSIVE;
            rmeta->state = GradusMetadataRemote::State::GROWING;
            rmeta->cc_meta = ccmeta_ptr;
            bool lock_success = GradusHelper::remote_write_lock_latched(rmeta);
            if (!lock_success) {
                txn->abort_lock = true;
                return;
            }
            wts = ccmeta_ptr->wts;
            rts = ccmeta_ptr->rts;
        }

        rw_key.set_write_lock_bit();
        rw_key.set_meta(meta);
        rw_key.set_wts(wts);
        rw_key.set_rts(rts);
    }

    static void scan_request_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                     std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::SCAN_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        Decoder dec(stringPiece);
        const void* min_key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        const void* max_key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        uint64_t limit;
        uint32_t key_offset;
        dec >> limit >> key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + 2 * key_size + sizeof(limit) + sizeof(key_offset));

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

            auto* lmeta = static_cast<GradusMetadataLocal*>(meta);
            if (!lmeta->is_valid) {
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
        Message& responseMessage = *(messages[source_node_id]);
        GradusMessageFactory::new_scan_response_message(responseMessage, table, true, key_list, key_offset);
    }

    static void scan_response_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                      std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::SCAN_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());

        Decoder dec(stringPiece);
        bool success;
        uint32_t number;
        uint32_t key_offset;
        dec >> success >> number;
        CHECK(inputPiece.get_message_length()
              == MessagePiece::get_header_size() + sizeof(success) + sizeof(number) + number * key_size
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
        GradusRWKey& scan_key = txn->scanSet[key_offset];
        CHECK(scan_key.get_scan_res_vec() != nullptr);
        auto& scan_results = *static_cast<std::vector<Row>*>(scan_key.get_scan_res_vec());

        DLOG(INFO) << "Start to process read for scan, partition_id: " << partition_id << ", table: " << table.tableID()
                   << ", transaction_id: " << txn->transaction_id
                   << ", number of keys in scan result: " << key_list.size();
        for (const auto& key : key_list) {
            scan_results.emplace_back(key, key_size, nullptr, value_size);
            GradusRWKey readKey;
            readKey.set_table_id(table_id);
            readKey.set_partition_id(partition_id);
            const auto& scan_result = scan_results.back();
            readKey.set_key(scan_result.key);
            readKey.set_value(scan_result.value);

            DLOG(INFO) << "Trying to read for scan result, key: " << table.get_plain_key(scan_result.key);
            txn->add_to_read_set(readKey);
            bool success = txn->readRequestHandler(table_id, partition_id, txn->readSet.size() - 1, scan_result.key,
                                                   scan_result.value, false);
            if (!success) {
                break;
            }
            DLOG(INFO) << "Read success for scan, key: " << table.get_plain_key(scan_result.key);
        }
        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
    }

    static void delete_request_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                       std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::DELETE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length() == MessagePiece::get_header_size() + key_size + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> key_offset;

        DLOG(INFO) << "Handling delete request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto [meta_ptr, data_ptr] = table.search(key);
        CHECK(meta_ptr != nullptr && data_ptr != nullptr)
            << "Fatal error: the key does not exist in the table, but we receive a delete request for it. key: "
            << table.get_plain_key(key);

        GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta_ptr);
        void* ldata = static_cast<void*>(data_ptr);

        std::lock_guard lg(lmeta->latch);

        uint64_t ccmeta_offset = cxl_pointer_to_offset(lmeta->cc_meta);
        uint64_t cxl_value_offset = cxl_pointer_to_offset(ldata);

        if (!lmeta->is_valid) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_delete_response_message(responseMessage, table, false, ccmeta_offset,
                                                              cxl_value_offset, key_offset);
            DLOG(INFO) << "Invalid delete request for table_id: " << table.tableID() << " from node: " << source_node_id
                       << ", key: " << table.get_plain_key(key);
            return;
        }

        if (lmeta->pending != 0) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_delete_response_message(responseMessage, table, false, ccmeta_offset,
                                                              cxl_value_offset, key_offset);
            DLOG(INFO) << "Conflicting delete request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }

        std::size_t self = txn->coordinator_id;
        if (lmeta->is_shared) {
            for (std::size_t i = 0; i < lmeta->ownership.size(); ++i) {
                if (i == source_node_id || i == self)
                    continue;
                if (lmeta->has_ownership(i)) {
                    lmeta->pending += 1;
                    Message& responseMessage = *(messages[i]);
                    DLOG(INFO) << "Executor sending invalidate request to replica " << i << " for delete request from "
                               << source_node_id;
                    GradusMessageFactory::new_invalidate_request_message(
                        responseMessage, table, key, RequestType::DELETE, lmeta, source_node_id, key_offset);
                }
            }
            if (lmeta->has_ownership(self)) {
                lmeta->ownership.reset(self);
                GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                GradusHelper::clflush(ldata, value_size);
            }
            if (lmeta->pending == 0) {
                lmeta->is_shared = false;
                lmeta->ownership.set(source_node_id);
                CHECK(lmeta->ownership.count() == 1 && lmeta->has_ownership(source_node_id));
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_delete_response_message(responseMessage, table, true, ccmeta_offset,
                                                                  cxl_value_offset, key_offset);
            }
        } else {
            std::size_t owner = lmeta->get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta->ownership.count() == 1 && lmeta->has_ownership(source_node_id));
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_delete_response_message(responseMessage, table, true, ccmeta_offset,
                                                                  cxl_value_offset, key_offset);
                return;
            }
            CHECK(lmeta->ownership.count() == 1);
            if (owner != self) {
                DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for delete request from "
                           << source_node_id;

                lmeta->pending += 1;
                CHECK(lmeta->has_ownership(owner));
                Message& responseMessage = *(messages[owner]);
                GradusMessageFactory::new_invalidate_request_message(responseMessage, table, key, RequestType::DELETE,
                                                                     lmeta, source_node_id, key_offset);
            } else {
                Message& responseMessage = *(messages[source_node_id]);
                if (lmeta->ref_cnt > 0) {
                    GradusMessageFactory::new_delete_response_message(responseMessage, table, false, ccmeta_offset,
                                                                      cxl_value_offset, key_offset);
                } else {
                    lmeta->is_shared = false;
                    lmeta->ownership.reset(self);
                    lmeta->ownership.set(source_node_id);
                    CHECK(lmeta->ownership.count() == 1 && lmeta->has_ownership(source_node_id));
                    GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                    GradusHelper::clflush(ldata, value_size);
                    GradusMessageFactory::new_delete_response_message(responseMessage, table, true, ccmeta_offset,
                                                                      cxl_value_offset, key_offset);
                }
            }
        }
        DLOG(INFO) << "Finished handling delete request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id;
    }

    static void delete_response_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                        std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::DELETE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        bool success;
        uint64_t ccmeta_offset;
        uint64_t cxl_value_offset;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset) + sizeof(cxl_value_offset)
                      + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> ccmeta_offset >> cxl_value_offset >> key_offset;

        DLOG(INFO) << "Handling delete response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            txn->abort_ownership = true;
            return;
        }

        CCMetadata* ccmeta_ptr = static_cast<CCMetadata*>(cxl_offset_to_pointer(ccmeta_offset));
        void* data_ptr = cxl_offset_to_pointer(cxl_value_offset);

        GradusRWKey& rw_key = txn->deleteSet[key_offset];
        const void* wkey = rw_key.get_key();

        auto [meta, data] = table.search(wkey);

        if (meta == nullptr || data == nullptr) {
            bool success = table.insert_alias(wkey, data_ptr);
            std::tie(meta, data) = table.search(wkey);

            CHECK(success) << "Failed to insert ownership record for key: "
                           << std::string_view((const char*)wkey, table.key_size());
        }

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);
        void* rdata = static_cast<void*>(data);
        table.update_alias(wkey, rdata);
        uint64_t wts, rts;
        {
            std::lock_guard lg(rmeta->latch);
            rmeta->ownership = GradusMetadataRemote::Ownership::EXCLUSIVE;
            rmeta->state = GradusMetadataRemote::State::GROWING;
            rmeta->cc_meta = ccmeta_ptr;
            bool lock_success = GradusHelper::remote_write_lock_latched(rmeta);
            if (!lock_success) {
                txn->abort_lock = true;
                return;
            }
            wts = ccmeta_ptr->wts;
            rts = ccmeta_ptr->rts;
        }

        rw_key.set_write_lock_bit();
        rw_key.set_meta(meta);
        rw_key.set_wts(wts);
        rw_key.set_rts(rts);
    }

    static void invalidate_request_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                           std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::INVALIDATE_REQUEST));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        RequestType req_type;
        GradusMetadataLocal* lmeta;
        uint32_t origin_node_id;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + key_size + sizeof(req_type)
                      + sizeof(lmeta) // NOLINT::bugprone-sizeof-expression
                      + sizeof(origin_node_id) + sizeof(key_offset));

        Decoder dec(stringPiece);
        const void* key = dec.get_raw_ptr();
        dec.remove_prefix(key_size);
        dec >> req_type >> lmeta >> origin_node_id >> key_offset;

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

        CHECK(meta_ptr != nullptr && data_ptr != nullptr)
            << "Fatal error: the key does not exist in the table, but we receive a invalidate request for it. key: "
            << table.get_plain_key(key);

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta_ptr);
        void* rdata = static_cast<void*>(data_ptr);
        uint64_t value_offset = cxl_pointer_to_offset(rdata);

        bool shared = (req_type == RequestType::READ || req_type == RequestType::SCAN);

        std::lock_guard lg(rmeta->latch);
        if (rmeta->ownership >= GradusMetadataRemote::Ownership::EXCLUSIVE) {
            if (rmeta->ref_cnt > 0) {
                if (shared) {
                    rmeta->state = GradusMetadataRemote::State::SHRINK_FOR_SHARED;
                } else {
                    rmeta->state = GradusMetadataRemote::State::SHRINK_FOR_EXCLUSIVE;
                }
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_invalidate_response_message(responseMessage, table, false, value_offset,
                                                                      req_type, lmeta, origin_node_id, key_offset);
            } else {
                if (shared) {
                    rmeta->ownership = GradusMetadataRemote::Ownership::SHARED;
                } else {
                    rmeta->ownership = GradusMetadataRemote::Ownership::NONE;
                    GradusHelper::clflush(rdata, value_size);
                    GradusHelper::clflush(rmeta->cc_meta, sizeof(CCMetadata));
                }
                rmeta->state = GradusMetadataRemote::State::GROWING;
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_invalidate_response_message(responseMessage, table, true, value_offset,
                                                                      req_type, lmeta, origin_node_id, key_offset);
            }
        } else { // the ownership is SHARED or NONE
            if (shared) {
                rmeta->ownership = GradusMetadataRemote::Ownership::SHARED;
            } else {
                rmeta->ownership = GradusMetadataRemote::Ownership::NONE;
                GradusHelper::clflush(rdata, value_size);
                GradusHelper::clflush(rmeta->cc_meta, sizeof(CCMetadata));
            }
            rmeta->state = GradusMetadataRemote::State::GROWING;
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_invalidate_response_message(responseMessage, table, true, value_offset, req_type,
                                                                  lmeta, origin_node_id, key_offset);
        }
        DLOG(INFO) << "Finished handling invalidate request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", key: " << table.get_plain_key(key);
    }

    static void invalidate_response_handler(MessagePiece inputPiece, std::vector<std::unique_ptr<Message>>& messages,
                                            std::size_t source_node_id, ITable& table, Transaction* txn) {
        DCHECK(inputPiece.get_message_type() == static_cast<uint32_t>(GradusMessage::INVALIDATE_RESPONSE));
        DCHECK(txn != nullptr);

        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();
        auto value_size = table.value_size();
        auto stringPiece = inputPiece.toStringPiece();

        bool success;
        uint64_t value_offset;
        RequestType req_type;
        GradusMetadataLocal* lmeta;
        uint32_t origin_node_id;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + sizeof(success) + sizeof(value_offset) + sizeof(req_type)
                      + sizeof(lmeta) // NOLINT:bugprone-sizeof-expression
                      + sizeof(origin_node_id) + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> value_offset >> req_type >> lmeta >> origin_node_id >> key_offset;

        bool shared = (req_type == RequestType::READ || req_type == RequestType::SCAN);
        bool for_delete = (req_type == RequestType::DELETE);

        DLOG(INFO) << "Handling invalidate response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", success: " << success;

        uint64_t ccmeta_offset = cxl_pointer_to_offset(lmeta->cc_meta);

        if (shared) {
            std::lock_guard lg(lmeta->latch);
            if (--lmeta->pending > 0) {
                return;
            }

            if (success) {
                lmeta->is_shared = true;
                lmeta->ownership.set(origin_node_id);
            }
        } else {
            std::lock_guard lg(lmeta->latch);
            if (success) {
                lmeta->ownership.reset(source_node_id);
            }

            if (--lmeta->pending > 0) {
                return;
            }

            if (success) {
                lmeta->is_shared = false;
                lmeta->ownership.set(origin_node_id);
                CHECK(lmeta->ownership.count() == 1);
            }
        }

        if (origin_node_id != txn->coordinator_id) {
            Message& responseMessage = *(messages[origin_node_id]);
            if (shared) {
                CHECK(lmeta->has_ownership(origin_node_id) || !success);
                GradusMessageFactory::new_read_response_message(responseMessage, table, success, ccmeta_offset,
                                                                value_offset, key_offset);
            } else {
                CHECK((lmeta->ownership.count() == 1 && lmeta->has_ownership(origin_node_id)) || !success);
                if (req_type == RequestType::DELETE) {
                    GradusMessageFactory::new_delete_response_message(responseMessage, table, success, ccmeta_offset,
                                                                      value_offset, key_offset);
                } else if (req_type == RequestType::WRITE) {
                    GradusMessageFactory::new_write_response_message(responseMessage, table, success, ccmeta_offset,
                                                                     value_offset, key_offset);
                } else {
                    CHECK(false) << "Invalid request type in invalidate response handler: "
                                 << static_cast<int>(req_type);
                }
            }
        } else {
            txn->pendingResponses--;
            DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                       << ", pendingResponses: " << txn->pendingResponses;
            if (!success) {
                txn->abort_ownership = true;
                return;
            }

            void* value_ptr = cxl_offset_to_pointer(value_offset);
            if (shared) {
                std::lock_guard lg(lmeta->latch);
                GradusRWKey& readKey = txn->readSet[key_offset];
                auto [rts, wts] =
                    GradusHelper::read(std::make_tuple(lmeta->cc_meta, value_ptr), readKey.get_value(), value_size);
                readKey.set_meta(lmeta);
                readKey.set_rts(rts);
                readKey.set_wts(wts);
            } else {
                GradusRWKey& rw_key = (req_type == RequestType::DELETE)  ? txn->deleteSet[key_offset]
                                      : (req_type == RequestType::WRITE) ? txn->writeSet[key_offset]
                                                                         : txn->scanSet[key_offset];
                bool lock_success = GradusHelper::write_lock(lmeta);
                if (!lock_success) {
                    txn->abort_lock = true;
                    return;
                }

                rw_key.set_write_lock_bit();
            }
        }
    }

  public:
    static std::vector<
        std::function<void(MessagePiece, std::vector<std::unique_ptr<Message>>&, std::size_t, ITable&, Transaction*)>>
    get_message_handlers() {
        std::vector<std::function<void(MessagePiece, std::vector<std::unique_ptr<Message>>&, std::size_t, ITable&,
                                       Transaction*)>>
            v;
        // v.resize(static_cast<int>(ControlMessage::NFIELDS));
        v.resize(static_cast<int>(GradusMessage::MESSAGE_NUMBER));
        v[static_cast<int>(GradusMessage::READ_REQUEST)] = read_request_handler;
        v[static_cast<int>(GradusMessage::READ_RESPONSE)] = read_response_handler;
        v[static_cast<int>(GradusMessage::WRITE_REQUEST)] = write_request_handler;
        v[static_cast<int>(GradusMessage::WRITE_RESPONSE)] = write_response_handler;
        v[static_cast<int>(GradusMessage::SCAN_REQUEST)] = scan_request_handler;
        v[static_cast<int>(GradusMessage::SCAN_RESPONSE)] = scan_response_handler;
        v[static_cast<int>(GradusMessage::DELETE_REQUEST)] = delete_request_handler;
        v[static_cast<int>(GradusMessage::DELETE_RESPONSE)] = delete_response_handler;
        v[static_cast<int>(GradusMessage::INVALIDATE_REQUEST)] = invalidate_request_handler;
        v[static_cast<int>(GradusMessage::INVALIDATE_RESPONSE)] = invalidate_response_handler;
        return v;
    }

  private:
};
} // namespace star