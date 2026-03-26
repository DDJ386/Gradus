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
    INVALIDATE_REQUEST,
    INVALIDATE_RESPONSE,
    MESSAGE_NUMBER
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

    static std::size_t new_write_request_message(Message& message, ITable& table, const void* key, bool for_delete,
                                                 uint32_t key_offset) {
        /*
         * The structure of a write request: (primary key, for_delete?, key_offset)
         */
        DLOG(INFO) << "Creating write request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << message.get_dest_node_id() << ", for_delete: " << for_delete;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + key_size + sizeof(for_delete) + sizeof(key_offset);

        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::WRITE_REQUEST),
                                                                message_size, table_id, partition_id);

        encoder.write_n_bytes(key, key_size);
        encoder << for_delete << key_offset;

        message.flush();

        return message_size;
    }

    static std::size_t new_write_response_message(Message& message, ITable& table, bool success, uint64_t ccmeta_offset,
                                                  uint64_t cxl_value_offset, bool for_delete, uint32_t key_offset) {
        /*
         * The structure of a write response: (success, cc metadata offset, value pointer, for_delete?, key_offset)
         */
        DLOG(INFO) << "Creating write response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", success: " << success
                   << ", for_delete: " << for_delete;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto value_size = table.value_size();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset)
                            + sizeof(cxl_value_offset) + sizeof(for_delete) + sizeof(key_offset);
        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(static_cast<uint32_t>(GradusMessage::WRITE_RESPONSE),
                                                                message_size, table_id, partition_id);

        encoder << success << ccmeta_offset << cxl_value_offset << for_delete << key_offset;

        message.flush();

        return message_size;
    }

    static std::size_t new_invalidate_request_message(Message& message, ITable& table, const void* key, bool shared,
                                                      GradusMetadataLocal* meta_ptr, uint32_t origin_node_id,
                                                      bool for_delete, uint32_t key_offset) {
        /*
         * The structure of a invalidate request: (primary key, shared?, lmeta_ptr, origin_node_id, for_delete?,
         * key_offset)
         */
        DLOG(INFO) << "Creating invalidate request message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", key: " << table.get_plain_key(key)
                   << ", to: " << message.get_dest_node_id() << ", for shared: " << shared
                   << ", for_delete: " << for_delete << ", key_offset: " << key_offset;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();
        auto key_size = table.key_size();

        auto message_size = MessagePiece::get_header_size() + key_size + sizeof(shared)
                            + sizeof(meta_ptr) // NOLINT:bugprone-sizeof-expression
                            + sizeof(origin_node_id) + sizeof(for_delete) + sizeof(key_offset);
        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(
            static_cast<uint32_t>(GradusMessage::INVALIDATE_REQUEST), message_size, table_id, partition_id);

        encoder.write_n_bytes(key, key_size);
        encoder << shared << meta_ptr << origin_node_id << for_delete << key_offset;

        message.flush();

        return message_size;
    }

    static std::size_t new_invalidate_response_message(Message& message, ITable& table, bool success,
                                                       uint64_t value_offset, bool shared,
                                                       GradusMetadataLocal* meta_ptr, uint32_t origin_node_id,
                                                       bool for_delete, uint32_t key_offset) {
        /*
         * The structure of a invalidate response: (success, value_offset, shared?, lmeta_ptr, origin_node_id,
         * for_delete?, key_offset)
         */
        DLOG(INFO) << "Creating invalidate response message for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", to: " << message.get_dest_node_id()
                   << ", success: " << success << ", for_delete: " << for_delete;
        auto table_id = table.tableID();
        auto partition_id = table.partitionID();

        auto message_size = MessagePiece::get_header_size() + sizeof(success) + sizeof(value_offset) + sizeof(shared)
                            + sizeof(meta_ptr) // NOLINT:bugprone-sizeof-expression
                            + sizeof(origin_node_id) + sizeof(for_delete) + sizeof(key_offset);

        Encoder encoder(message.data);

        encoder << MessagePiece::construct_message_piece_header(
            static_cast<uint32_t>(GradusMessage::INVALIDATE_RESPONSE), message_size, table_id, partition_id);

        encoder << success << value_offset << shared << meta_ptr << origin_node_id << for_delete << key_offset;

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

        const void* key = stringPiece.data();
        stringPiece.remove_prefix(key_size);

        Decoder dec(stringPiece);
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
            CHECK(lmeta->ownership[source_node_id]);
            GradusMessageFactory::new_read_response_message(responseMessage, table, true, ccmeta_offset,
                                                            cxl_value_offset, key_offset);
        } else {
            std::size_t owner = lmeta->get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta->ownership[source_node_id]);
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_read_response_message(responseMessage, table, true, ccmeta_offset,
                                                                cxl_value_offset, key_offset);
                return;
            }

            CHECK(lmeta->ownership.count() == 1);

            std::size_t self = txn->coordinator_id;
            if (owner != self) {
                lmeta->pending += 1;
                CHECK(lmeta->ownership[owner]);
                Message& responseMessage = *(messages[owner]);
                GradusMessageFactory::new_invalidate_request_message(responseMessage, table, key, true, lmeta,
                                                                     source_node_id, false, key_offset);
            } else {
                CHECK(lmeta->ownership[owner]);
                Message& responseMessage = *(messages[source_node_id]);
                if (lmeta->ref_cnt > 0) {
                    GradusMessageFactory::new_read_response_message(responseMessage, table, false, ccmeta_offset,
                                                                    cxl_value_offset, key_offset);
                } else {
                    lmeta->is_shared = true;
                    lmeta->ownership.set(source_node_id);
                    GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                    GradusHelper::clflush(ldata, value_size);
                    CHECK(lmeta->ownership[source_node_id]);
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

        GradusRWKey& readKey = txn->readSet[key_offset];
        const void* rkey = readKey.get_key();

        auto [rmeta_ptr, rdata_ptr] = table.search(rkey);

        if (rmeta_ptr == nullptr || rdata_ptr == nullptr) {
            bool success = table.insert_alias(rkey, data_ptr);
            std::tie(rmeta_ptr, rdata_ptr) = table.search(rkey);

            CHECK(success) << "Failed to insert ownership record for key: "
                           << std::string_view((const char*)rkey, table.key_size());
        }

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(rmeta_ptr);
        void* rdata = static_cast<void*&>(rdata_ptr);
        table.update_alias(rkey, rdata);
        {
            std::lock_guard lg(rmeta->latch);
            rmeta->ownership = GradusMetadataRemote::Ownership::SHARED;
            rmeta->cc_meta = ccmeta_ptr;
            auto [wts, rts] = GradusHelper::read(std::make_tuple(&ccmeta_ptr, &data_ptr), readKey.get_value(), value_size);
            readKey.set_wts(wts);
            readKey.set_rts(rts);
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

        bool for_delete;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + key_size + sizeof(for_delete) + sizeof(key_offset));

        const void* key = stringPiece.data();
        stringPiece.remove_prefix(key_size);

        Decoder dec(stringPiece);
        dec >> for_delete >> key_offset;

        DLOG(INFO) << "Handling write request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key)
                   << ", for_delete: " << for_delete;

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

        if (lmeta->pending != 0) {
            Message& responseMessage = *(messages[source_node_id]);
            GradusMessageFactory::new_write_response_message(responseMessage, table, false, ccmeta_offset,
                                                             cxl_value_offset, for_delete, key_offset);
            DLOG(INFO) << "Conflicting write request for table_id: " << table.tableID()
                       << " from node: " << source_node_id << ", key: " << table.get_plain_key(key);
            return;
        }

        std::size_t self = txn->coordinator_id;
        if (lmeta->is_shared) {
            for (std::size_t i = 0; i < lmeta->ownership.size(); ++i) {
                if (i == source_node_id || i == self)
                    continue;
                if (lmeta->ownership[i]) {
                    lmeta->pending += 1;
                    Message& responseMessage = *(messages[i]);
                    DLOG(INFO) << "Executor sending invalidate request to replica " << i << " for write request from "
                               << source_node_id;
                    GradusMessageFactory::new_invalidate_request_message(responseMessage, table, key, false, lmeta,
                                                                         source_node_id, for_delete, key_offset);
                }
            }
            if (lmeta->ownership[self]) {
                lmeta->ownership.reset(self);
                GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                GradusHelper::clflush(ldata, value_size);
            }
            if (lmeta->pending == 0) {
                lmeta->is_shared = false;
                lmeta->ownership.set(source_node_id);
                CHECK(lmeta->ownership.count() == 1 && lmeta->ownership[source_node_id]);
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_write_response_message(responseMessage, table, true, ccmeta_offset,
                                                                 cxl_value_offset, for_delete, key_offset);
            }
        } else {
            std::size_t owner = lmeta->get_owner();
            if (owner == source_node_id) {
                CHECK(lmeta->ownership.count() == 1 && lmeta->ownership[source_node_id]);
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_write_response_message(responseMessage, table, true, ccmeta_offset,
                                                                 cxl_value_offset, for_delete, key_offset);
                return;
            }
            CHECK(lmeta->ownership.count() == 1);
            if (owner != self) {
                DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for write request from "
                           << source_node_id;

                lmeta->pending += 1;
                CHECK(lmeta->ownership[owner]);
                Message& responseMessage = *(messages[owner]);
                GradusMessageFactory::new_invalidate_request_message(responseMessage, table, key, false, lmeta,
                                                                     source_node_id, for_delete, key_offset);
            } else {
                Message& responseMessage = *(messages[source_node_id]);
                if (lmeta->ref_cnt > 0) {
                    GradusMessageFactory::new_write_response_message(responseMessage, table, false, ccmeta_offset,
                                                                     cxl_value_offset, for_delete, key_offset);
                } else {
                    lmeta->is_shared = false;
                    lmeta->ownership.reset(self);
                    lmeta->ownership.set(source_node_id);
                    CHECK(lmeta->ownership.count() == 1 && lmeta->ownership[source_node_id]);
                    GradusHelper::clflush(lmeta->cc_meta, sizeof(CCMetadata));
                    GradusHelper::clflush(ldata, value_size);
                    GradusMessageFactory::new_write_response_message(responseMessage, table, true, ccmeta_offset,
                                                                     cxl_value_offset, for_delete, key_offset);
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
        bool for_delete;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + sizeof(success) + sizeof(ccmeta_offset) + sizeof(cxl_value_offset)
                      + sizeof(for_delete) + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> ccmeta_offset >> cxl_value_offset >> for_delete >> key_offset;

        DLOG(INFO) << "Handling write response for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", for_delete: " << for_delete;

        txn->pendingResponses--;
        DLOG(INFO) << "pending responses decreased for transaction " << txn->transaction_id
                   << ", pendingResponses: " << txn->pendingResponses;
        if (!success) {
            txn->abort_ownership = true;
            return;
        }

        CCMetadata* ccmeta_ptr = static_cast<CCMetadata*>(cxl_offset_to_pointer(ccmeta_offset));
        void* data_ptr = cxl_offset_to_pointer(cxl_value_offset);

        GradusRWKey& writeKey = txn->writeSet[key_offset];
        GradusRWKey& deleteKey = txn->deleteSet[key_offset];
        const void* wkey = for_delete ? deleteKey.get_key() : writeKey.get_key();

        auto [rmeta_ptr, rdata_ptr] = table.search(wkey);

        if (rmeta_ptr == nullptr || rdata_ptr == nullptr) {
            bool success = table.insert_alias(wkey, data_ptr);
            std::tie(rmeta_ptr, rdata_ptr) = table.search(wkey);

            CHECK(success) << "Failed to insert ownership record for key: "
                           << std::string_view((const char*)wkey, table.key_size());
        }

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(rmeta_ptr);
        void* rdata = static_cast<void*>(rdata_ptr);
        table.update_alias(wkey, rdata);
        uint64_t wts, rts;
        {
            std::lock_guard lg(rmeta->latch);
            rmeta->ownership = GradusMetadataRemote::Ownership::EXCLUSIVE;
            rmeta->state = GradusMetadataRemote::State::GROWING;
            rmeta->cc_meta = ccmeta_ptr;
            GradusHelper::remote_write_lock_latched(rmeta);
            wts = ccmeta_ptr->wts;
            rts = ccmeta_ptr->rts;
        }

        if (for_delete) {
            deleteKey.set_write_lock_bit();
            deleteKey.set_wts(wts);
            deleteKey.set_rts(rts);
        } else {
            writeKey.set_write_lock_bit();
            writeKey.set_wts(wts);
            writeKey.set_rts(rts);
        }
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

        bool shared;
        GradusMetadataLocal* lmeta;
        uint32_t origin_node_id;
        bool for_delete;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + key_size + sizeof(shared)
                      + sizeof(lmeta) // NOLINT::bugprone-sizeof-expression
                      + sizeof(origin_node_id) + sizeof(for_delete) + sizeof(key_offset));

        const void* key = stringPiece.data();
        stringPiece.remove_prefix(key_size);

        Decoder dec(stringPiece);
        dec >> shared >> lmeta >> origin_node_id >> for_delete >> key_offset;

        DLOG(INFO) << "Handling invalidate request for table_id: " << table.tableID()
                   << ", partition_id: " << table.partitionID() << ", txn_id: " << txn->transaction_id
                   << ", from node: " << source_node_id << ", key: " << table.get_plain_key(key);

        auto row = table.search(key);
        auto [meta_ptr, data_ptr] = row;
        CHECK(meta_ptr != nullptr && data_ptr != nullptr)
            << "Fatal error: the key does not exist in the table, but we receive a invalidate request for it. key: "
            << table.get_plain_key(key);

        GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta_ptr);
        void* rdata = static_cast<void*>(data_ptr);
        uint64_t value_offset = cxl_pointer_to_offset(rdata);

        std::lock_guard lg(rmeta->latch);
        if (rmeta->ownership >= GradusMetadataRemote::Ownership::EXCLUSIVE) {
            if (rmeta->ref_cnt > 0) {
                if (shared) {
                    rmeta->state = GradusMetadataRemote::State::SHRINK_FOR_SHARED;
                } else {
                    rmeta->state = GradusMetadataRemote::State::SHRINK_FOR_EXCLUSIVE;
                }
                Message& responseMessage = *(messages[source_node_id]);
                GradusMessageFactory::new_invalidate_response_message(
                    responseMessage, table, false, value_offset, shared, lmeta, origin_node_id, for_delete, key_offset);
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
                GradusMessageFactory::new_invalidate_response_message(
                    responseMessage, table, true, value_offset, shared, lmeta, origin_node_id, for_delete, key_offset);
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
            GradusMessageFactory::new_invalidate_response_message(responseMessage, table, true, value_offset, shared,
                                                                  lmeta, origin_node_id, for_delete, key_offset);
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
        bool shared;
        GradusMetadataLocal* lmeta;
        uint32_t origin_node_id;
        bool for_delete;
        uint32_t key_offset;

        DCHECK(table_id == inputPiece.get_table_id());
        DCHECK(partition_id == inputPiece.get_partition_id());
        DCHECK(inputPiece.get_message_length()
               == MessagePiece::get_header_size() + sizeof(success) + sizeof(value_offset) + sizeof(shared)
                      + sizeof(lmeta) // NOLINT:bugprone-sizeof-expression
                      + sizeof(origin_node_id) + sizeof(for_delete) + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> value_offset >> shared >> lmeta >> origin_node_id >> for_delete >> key_offset;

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
                CHECK(lmeta->ownership[origin_node_id] || !success);
                GradusMessageFactory::new_read_response_message(responseMessage, table, success, ccmeta_offset,
                                                                value_offset, key_offset);
            } else {
                CHECK((lmeta->ownership.count() == 1 && lmeta->ownership[origin_node_id]) || !success);
                GradusMessageFactory::new_write_response_message(responseMessage, table, success, ccmeta_offset,
                                                                 value_offset, for_delete, key_offset);
            }
        } else {
            txn->pendingResponses--;
            if (!success) {
                txn->abort_ownership = true;
                return;
            }

            void* value_ptr = cxl_offset_to_pointer(value_offset);
            if (shared) {
                GradusRWKey& readKey = txn->readSet[key_offset];
                GradusHelper::read(std::make_tuple(lmeta->cc_meta, value_ptr), readKey.get_value(), value_size);
            } else {
                GradusRWKey& writeKey = txn->writeSet[key_offset];
                GradusRWKey& deleteKey = txn->deleteSet[key_offset];
                bool lock_success = GradusHelper::write_lock(lmeta);
                if (!lock_success) {
                    txn->abort_lock = true;
                    return;
                }

                if (for_delete) {
                    deleteKey.set_write_lock_bit();
                } else {
                    writeKey.set_write_lock_bit();
                }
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
        v[static_cast<int>(GradusMessage::INVALIDATE_REQUEST)] = invalidate_request_handler;
        v[static_cast<int>(GradusMessage::INVALIDATE_RESPONSE)] = invalidate_response_handler;
        return v;
    }

  private:
};
} // namespace star