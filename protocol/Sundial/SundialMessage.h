#pragma once

#include "common/Encoder.h"
#include "common/MessageBuffers.h"
#include "core/ControlMessage.h"
#include "core/Table.h"
#include "protocol/Sundial/SundialHelper.h"
#include "protocol/Sundial/SundialRWKey.h"
#include "protocol/Sundial/SundialTransaction.h"

#include <algorithm>
#include <cstring>
#include <cstdint>
#include <functional>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

namespace star {

enum class SundialMessage : std::uint8_t {
    SEARCH_REQUEST = static_cast<std::uint8_t>(ControlMessage::NFIELDS),
    SEARCH_RESPONSE,
    READ_VALIDATION_AND_REDO_REQUEST,
    READ_VALIDATION_AND_REDO_RESPONSE,
    WRITE_REQUEST,
    WRITE_RESPONSE,
    REPLICATION_REQUEST,
    REPLICATION_RESPONSE,
    READ_REQUEST,
    READ_RESPONSE,
    WRITE_LOCK_REQUEST,
    WRITE_LOCK_RESPONSE,
    UNLOCK_REQUEST,
    NFIELDS
};

class SundialMessageFactory {
  public:
    static std::size_t new_read_message(MessageBuffers& buffers,
                                        HostId destination_host,
                                        WorkerId destination_worker,
                                        ITable& table,
                                        const void* key,
                                        std::uint64_t transaction_id,
                                        bool write_lock,
                                        std::uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, SundialMessage::READ_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << transaction_id << write_lock << key_offset;
                    });
    }

    static std::size_t new_write_lock_message(MessageBuffers& buffers,
                                              HostId destination_host,
                                              WorkerId destination_worker,
                                              ITable& table,
                                              std::uint64_t transaction_id,
                                              const void* key,
                                              std::uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, SundialMessage::WRITE_LOCK_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << transaction_id << key_offset;
                    });
    }

    static std::size_t new_unlock_message(MessageBuffers& buffers,
                                          HostId destination_host,
                                          WorkerId destination_worker,
                                          ITable& table,
                                          const void* key,
                                          std::uint64_t transaction_id,
                                          std::uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, SundialMessage::UNLOCK_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << transaction_id << key_offset;
                    });
    }

    static std::size_t new_search_message(MessageBuffers& buffers,
                                          HostId destination_host,
                                          WorkerId destination_worker,
                                          ITable& table,
                                          const void* key,
                                          std::uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, SundialMessage::SEARCH_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset;
                    });
    }

    template <class DatabaseType>
    static std::size_t new_read_validation_and_redo_message(
        MessageBuffers& buffers,
        HostId destination_host,
        WorkerId destination_worker,
        const std::vector<SundialRWKey>& validation_read_set,
        const std::vector<SundialRWKey>& redo_write_set,
        std::uint64_t commit_ts,
        DatabaseType& db) {
        return send(buffers, destination_host, destination_worker,
                    SundialMessage::READ_VALIDATION_AND_REDO_REQUEST, 0, 0, [&](Encoder& encoder) {
                        encoder << validation_read_set.size() << commit_ts;
                        for (const auto& read_key : validation_read_set) {
                            const auto table_id = read_key.get_table_id();
                            const auto partition_id = read_key.get_partition_id();
                            auto* table = db.find_table(table_id, partition_id);
                            const auto key_size = table->key_size();
                            encoder << table_id << partition_id << key_size;
                            encoder.write_n_bytes(read_key.get_key(), key_size);
                            encoder << read_key.get_wts();
                        }

                        encoder << redo_write_set.size();
                        for (const auto& write_key : redo_write_set) {
                            const auto table_id = write_key.get_table_id();
                            const auto partition_id = write_key.get_partition_id();
                            auto* table = db.find_table(table_id, partition_id);
                            const auto key_size = table->key_size();
                            const auto value_size = table->value_size();
                            encoder << table_id << partition_id << key_size;
                            encoder.write_n_bytes(write_key.get_key(), key_size);
                            encoder << value_size;
                            encoder.write_n_bytes(write_key.get_value(), value_size);
                        }
                    });
    }

    static std::size_t new_write_message(MessageBuffers& buffers,
                                         HostId destination_host,
                                         WorkerId destination_worker,
                                         ITable& table,
                                         const void* key,
                                         const void* value,
                                         std::uint64_t commit_ts,
                                         std::uint64_t transaction_id,
                                         bool persist_commit_record = false) {
        return send(buffers, destination_host, destination_worker, SundialMessage::WRITE_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder << commit_ts << transaction_id << persist_commit_record;
                        encoder.write_n_bytes(key, table.key_size());
                        table.serialize_value(encoder, value);
                    });
    }

    static std::size_t new_replication_message(MessageBuffers& buffers,
                                               HostId destination_host,
                                               WorkerId destination_worker,
                                               ITable& table,
                                               const void* key,
                                               const void* value,
                                               std::uint64_t commit_ts,
                                               bool sync_redo) {
        return send(buffers, destination_host, destination_worker, SundialMessage::REPLICATION_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        table.serialize_value(encoder, value);
                        encoder << commit_ts << sync_redo;
                    });
    }

  private:
    template <class Encode>
    static std::size_t send(MessageBuffers& buffers,
                            HostId destination_host,
                            WorkerId destination_worker,
                            SundialMessage type,
                            ITable& table,
                            Encode&& encode) {
        return send(buffers, destination_host, destination_worker, type, table.tableID(), table.partitionID(),
                    std::forward<Encode>(encode));
    }

    template <class Encode>
    static std::size_t send(MessageBuffers& buffers,
                            HostId destination_host,
                            WorkerId destination_worker,
                            SundialMessage type,
                            std::uint8_t table_id,
                            std::uint16_t partition_id,
                            Encode&& encode) {
        auto message = buffers.make_direct_message(destination_host,
                                                   destination_worker,
                                                   static_cast<std::uint8_t>(type),
                                                   table_id,
                                                   partition_id);
        std::string payload;
        Encoder encoder(payload);
        encode(encoder);
        message.append_bytes(payload.data(), payload.size());
        const auto size = message.size();
        buffers.send_message(message);
        return size;
    }
};

class SundialMessageHandler {
    using Transaction = SundialTransaction;
    using Handler = std::function<void(const Message&, MessageBuffers&, ITable&, Transaction*)>;

  public:
    static void search_request_handler(const Message& input,
                                       MessageBuffers& buffers,
                                       ITable& table,
                                       Transaction*) {
        check(input, SundialMessage::SEARCH_REQUEST, table);
        auto payload = input.payload();
        const auto key_size = table.key_size();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint32_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> key_offset;

        std::string response_payload(table.value_size(), '\0');
        const auto rwts = SundialHelper::read(table.search(key), response_payload.data(), table.value_size());
        Encoder encoder(response_payload);
        encoder << rwts.first << rwts.second << key_offset;
        send_response_payload(input, buffers, SundialMessage::SEARCH_RESPONSE, table, response_payload);
    }

    static void search_response_handler(const Message& input,
                                        MessageBuffers&,
                                        ITable& table,
                                        Transaction* txn) {
        check(input, SundialMessage::SEARCH_RESPONSE, table);
        const auto value_size = table.value_size();
        CHECK_EQ(input.payload().size(), value_size + sizeof(std::uint64_t) * 2 + sizeof(std::uint32_t));
        auto payload = input.payload();
        const void* value = payload.data();
        payload.remove_prefix(value_size);
        std::uint64_t wts = 0, rts = 0;
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> wts >> rts >> key_offset;
        auto& read_key = txn->readSet[key_offset];
        std::memcpy(read_key.get_value(), value, value_size);
        read_key.set_wts(wts);
        read_key.set_rts(rts);
        txn->commit_ts = std::max(txn->commit_ts, wts);
        --txn->pendingResponses;
        txn->network_size += input.size();
    }

    static void read_validation_and_redo_request_handler(const Message& input,
                                                         MessageBuffers& buffers,
                                                         ITable& table,
                                                         Transaction* txn) {
        CHECK_EQ(input.message_type(),
                 static_cast<std::uint8_t>(SundialMessage::READ_VALIDATION_AND_REDO_REQUEST));
        auto decoder = input.decoder();
        std::size_t validation_read_set_size = 0;
        std::uint64_t commit_ts = 0;
        decoder >> validation_read_set_size >> commit_ts;
        bool success = true;
        for (std::size_t i = 0; i < validation_read_set_size; ++i) {
            std::uint64_t table_id = 0, partition_id = 0;
            std::size_t key_size = 0;
            std::uint64_t wts = 0;
            decoder >> table_id >> partition_id >> key_size;
            auto* validation_table = txn->getTable(table_id, partition_id);
            CHECK_EQ(key_size, validation_table->key_size());
            const void* key = decoder.get_raw_ptr();
            decoder.remove_prefix(key_size);
            decoder >> wts;
            if (!SundialHelper::renew_lease(validation_table->search(key), wts, commit_ts)) {
                success = false;
            }
        }

        std::size_t redo_write_set_size = 0;
        decoder >> redo_write_set_size;
        CHECK(txn->get_logger());
        std::string output;
        for (std::size_t i = 0; i < redo_write_set_size; ++i) {
            std::uint64_t table_id = 0, partition_id = 0;
            std::size_t key_size = 0, value_size = 0;
            decoder >> table_id >> partition_id >> key_size;
            auto* redo_table = txn->getTable(table_id, partition_id);
            CHECK_EQ(key_size, redo_table->key_size());
            const void* key = decoder.get_raw_ptr();
            decoder.remove_prefix(key_size);
            decoder >> value_size;
            CHECK_EQ(value_size, redo_table->value_size());
            const void* value = decoder.get_raw_ptr();
            decoder.remove_prefix(value_size);
            std::ostringstream stream;
            stream << table_id << partition_id << key_size
                   << std::string(static_cast<const char*>(key), key_size) << value_size
                   << std::string(static_cast<const char*>(value), value_size);
            output += stream.str();
        }
        CHECK_EQ(decoder.size(), 0);

        send_response(input, buffers, SundialMessage::READ_VALIDATION_AND_REDO_RESPONSE, table,
                      [&](Encoder& encoder) { encoder << success; });
        std::ostringstream vote;
        vote << success;
        output += vote.str();
        txn->get_logger()->write(output.c_str(), output.size(), true, txn->startTime);
    }

    static void read_validation_and_redo_response_handler(const Message& input,
                                                          MessageBuffers&,
                                                          ITable&,
                                                          Transaction* txn) {
        CHECK_EQ(input.message_type(),
                 static_cast<std::uint8_t>(SundialMessage::READ_VALIDATION_AND_REDO_RESPONSE));
        bool success = false;
        auto decoder = input.decoder();
        decoder >> success;
        CHECK_EQ(decoder.size(), 0);
        --txn->pendingResponses;
        txn->network_size += input.size();
        if (!success) txn->abort_read_validation = true;
    }

    static void write_request_handler(const Message& input,
                                      MessageBuffers& buffers,
                                      ITable& table,
                                      Transaction* txn) {
        check(input, SundialMessage::WRITE_REQUEST, table);
        auto decoder = input.decoder();
        std::uint64_t commit_ts = 0, transaction_id = 0;
        bool persist_commit_record = false;
        decoder >> commit_ts >> transaction_id >> persist_commit_record;
        const void* key = decoder.get_raw_ptr();
        decoder.remove_prefix(table.key_size());
        CHECK_EQ(decoder.size(), table.field_size());
        SundialHelper::update(table.search(key), decoder.get_raw_ptr(), table.field_size(), commit_ts, transaction_id);
        send_response_payload(input, buffers, SundialMessage::WRITE_RESPONSE, table, std::string{});

        if (persist_commit_record) {
            CHECK(txn->get_logger());
            std::ostringstream stream;
            stream << commit_ts << true;
            const auto output = stream.str();
            txn->get_logger()->write(output.c_str(), output.size(), false, txn->startTime);
        }
    }

    static void write_response_handler(const Message& input,
                                       MessageBuffers&,
                                       ITable& table,
                                       Transaction* txn) {
        check(input, SundialMessage::WRITE_RESPONSE, table);
        CHECK_EQ(input.payload().size(), 0);
        --txn->pendingResponses;
        txn->network_size += input.size();
    }

    static void replication_request_handler(const Message&,
                                            MessageBuffers&,
                                            ITable&,
                                            Transaction*) {
        CHECK(0);
    }

    static void replication_response_handler(const Message&,
                                             MessageBuffers&,
                                             ITable&,
                                             Transaction*) {
        CHECK(0);
    }

    static void read_request_handler(const Message& input,
                                     MessageBuffers& buffers,
                                     ITable& table,
                                     Transaction*) {
        check(input, SundialMessage::READ_REQUEST, table);
        auto payload = input.payload();
        const auto key_size = table.key_size();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint64_t) + sizeof(bool) + sizeof(std::uint32_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint64_t transaction_id = 0;
        bool write_lock = false;
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> transaction_id >> write_lock >> key_offset;
        CHECK_EQ(decoder.size(), 0);

        auto row = table.search(key);
        bool success = true;
        std::pair<std::uint64_t, std::uint64_t> locked_rwts;
        if (write_lock) success = SundialHelper::write_lock(row, locked_rwts, transaction_id);

        std::string response_payload(table.value_size(), '\0');
        const auto read_rwts = SundialHelper::read(row, response_payload.data(), table.value_size());
        if (success && write_lock) CHECK(read_rwts == locked_rwts);
        Encoder encoder(response_payload);
        encoder << success << write_lock << read_rwts.first << read_rwts.second << key_offset;
        send_response_payload(input, buffers, SundialMessage::READ_RESPONSE, table, response_payload);
    }

    static void read_response_handler(const Message& input,
                                      MessageBuffers&,
                                      ITable& table,
                                      Transaction* txn) {
        check(input, SundialMessage::READ_RESPONSE, table);
        const auto value_size = table.value_size();
        CHECK_EQ(input.payload().size(),
                 value_size + sizeof(bool) + sizeof(bool) + sizeof(std::uint64_t) * 2
                     + sizeof(std::uint32_t));
        auto payload = input.payload();
        const void* value = payload.data();
        payload.remove_prefix(value_size);
        bool success = false, write_lock = false;
        std::uint64_t wts = 0, rts = 0;
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> success >> write_lock >> wts >> rts >> key_offset;
        CHECK_EQ(decoder.size(), 0);

        auto& read_key = txn->readSet[key_offset];
        std::memcpy(read_key.get_value(), value, value_size);
        --txn->pendingResponses;
        if (!write_lock) {
            CHECK(success);
            read_key.set_wts(wts);
            read_key.set_rts(rts);
            txn->commit_ts = std::max(txn->commit_ts, wts);
        } else if (!success) {
            txn->abort_lock = true;
        } else {
            read_key.set_wts(wts);
            read_key.set_rts(rts);
            read_key.set_write_lock_bit();
            txn->commit_ts = std::max(txn->commit_ts, wts);
        }
    }

    static void write_lock_request_handler(const Message& input,
                                           MessageBuffers& buffers,
                                           ITable& table,
                                           Transaction*) {
        check(input, SundialMessage::WRITE_LOCK_REQUEST, table);
        auto payload = input.payload();
        const auto key_size = table.key_size();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint64_t) + sizeof(std::uint32_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint64_t transaction_id = 0;
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> transaction_id >> key_offset;
        CHECK_EQ(decoder.size(), 0);

        std::pair<std::uint64_t, std::uint64_t> rwts;
        const bool success = SundialHelper::write_lock(table.search(key), rwts, transaction_id);
        send_response(input, buffers, SundialMessage::WRITE_LOCK_RESPONSE, table, [&](Encoder& encoder) {
            encoder << success << rwts.first << rwts.second << key_offset;
        });
    }

    static void write_lock_response_handler(const Message& input,
                                            MessageBuffers&,
                                            ITable& table,
                                            Transaction* txn) {
        check(input, SundialMessage::WRITE_LOCK_RESPONSE, table);
        bool success = false;
        std::uint64_t wts = 0, rts = 0;
        std::uint32_t key_offset = 0;
        auto decoder = input.decoder();
        decoder >> success >> wts >> rts >> key_offset;
        CHECK_EQ(decoder.size(), 0);
        --txn->pendingResponses;

        const auto read_set_offset = txn->writeSet[key_offset].get_read_set_pos();
        if (!success || (read_set_offset != -1 && txn->readSet[read_set_offset].get_wts() != wts)) {
            txn->abort_lock = true;
        } else {
            txn->commit_ts = std::max(txn->commit_ts, rts + 1);
            txn->writeSet[key_offset].set_write_lock_bit();
        }
    }

    static void unlock_request_handler(const Message& input,
                                       MessageBuffers&,
                                       ITable& table,
                                       Transaction*) {
        check(input, SundialMessage::UNLOCK_REQUEST, table);
        auto payload = input.payload();
        const auto key_size = table.key_size();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint64_t) + sizeof(std::uint32_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint64_t transaction_id = 0;
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> transaction_id >> key_offset;
        CHECK_EQ(decoder.size(), 0);
        SundialHelper::unlock(table.search(key), transaction_id);
    }

    static std::vector<Handler> get_message_handlers() {
        std::vector<Handler> handlers(static_cast<std::size_t>(ControlMessage::NFIELDS));
        handlers.push_back(search_request_handler);
        handlers.push_back(search_response_handler);
        handlers.push_back(read_validation_and_redo_request_handler);
        handlers.push_back(read_validation_and_redo_response_handler);
        handlers.push_back(write_request_handler);
        handlers.push_back(write_response_handler);
        handlers.push_back(replication_request_handler);
        handlers.push_back(replication_response_handler);
        handlers.push_back(read_request_handler);
        handlers.push_back(read_response_handler);
        handlers.push_back(write_lock_request_handler);
        handlers.push_back(write_lock_response_handler);
        handlers.push_back(unlock_request_handler);
        return handlers;
    }

  private:
    static void check(const Message& input, SundialMessage type, ITable& table) {
        CHECK_EQ(input.message_type(), static_cast<std::uint8_t>(type));
        CHECK_EQ(input.table_id(), table.tableID());
        CHECK_EQ(input.partition_id(), table.partitionID());
    }

    static void send_response_payload(const Message& input,
                                      MessageBuffers& buffers,
                                      SundialMessage type,
                                      ITable& table,
                                      const std::string& payload) {
        auto response = buffers.make_direct_message(input.source_host_id(),
                                                    input.source_worker_id(),
                                                    static_cast<std::uint8_t>(type),
                                                    table.tableID(),
                                                    table.partitionID());
        response.append_bytes(payload.data(), payload.size());
        buffers.send_message(response);
    }

    template <class Encode>
    static void send_response(const Message& input,
                              MessageBuffers& buffers,
                              SundialMessage type,
                              ITable& table,
                              Encode&& encode) {
        std::string payload;
        Encoder encoder(payload);
        encode(encoder);
        send_response_payload(input, buffers, type, table, payload);
    }
};

} // namespace star
