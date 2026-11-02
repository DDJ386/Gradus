#pragma once

#include "common/Encoder.h"
#include "common/MessageBuffers.h"
#include "core/ControlMessage.h"
#include "core/Table.h"
#include "protocol/Silo/SiloHelper.h"
#include "protocol/Silo/SiloRWKey.h"
#include "protocol/Silo/SiloTransaction.h"

#include <cstdint>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace star {

enum class SiloMessage : std::uint8_t {
    SEARCH_REQUEST = static_cast<std::uint8_t>(ControlMessage::NFIELDS),
    SEARCH_RESPONSE,
    LOCK_REQUEST,
    LOCK_RESPONSE,
    READ_VALIDATION_REQUEST,
    READ_VALIDATION_RESPONSE,
    READ_VALIDATION_AND_REDO_REQUEST,
    READ_VALIDATION_AND_REDO_RESPONSE,
    ABORT_REQUEST,
    WRITE_REQUEST,
    WRITE_RESPONSE,
    REPLICATION_REQUEST,
    REPLICATION_RESPONSE,
    RELEASE_LOCK_REQUEST,
    NFIELDS
};

class SiloMessageFactory {
  public:
    static std::size_t new_search_message(MessageBuffers& buffers,
                                          HostId destination_host,
                                          WorkerId destination_worker,
                                          ITable& table,
                                          const void* key,
                                          std::uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, SiloMessage::SEARCH_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset;
                    });
    }

    static std::size_t new_lock_message(MessageBuffers& buffers,
                                        HostId destination_host,
                                        WorkerId destination_worker,
                                        ITable& table,
                                        const void* key,
                                        std::uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, SiloMessage::LOCK_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset;
                    });
    }

    template <class DatabaseType>
    static std::size_t new_read_validation_and_redo_message(MessageBuffers& buffers,
                                                            HostId destination_host,
                                                            WorkerId destination_worker,
                                                            const std::vector<SiloRWKey>& validation_read_set,
                                                            const std::vector<SiloRWKey>& redo_write_set,
                                                            DatabaseType& db) {
        return send(buffers, destination_host, destination_worker,
                    SiloMessage::READ_VALIDATION_AND_REDO_REQUEST, 0, 0, [&](Encoder& encoder) {
                        encoder << validation_read_set.size();
                        for (const auto& read_key : validation_read_set) {
                            const auto table_id = read_key.get_table_id();
                            const auto partition_id = read_key.get_partition_id();
                            auto* table = db.find_table(table_id, partition_id);
                            const auto key_size = table->key_size();
                            encoder << table_id << partition_id << key_size;
                            encoder.write_n_bytes(read_key.get_key(), key_size);
                            encoder << read_key.get_tid();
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

    static std::size_t new_read_validation_message(MessageBuffers& buffers,
                                                   HostId destination_host,
                                                   WorkerId destination_worker,
                                                   ITable& table,
                                                   const void* key,
                                                   std::uint32_t key_offset,
                                                   std::uint64_t tid) {
        return send(buffers, destination_host, destination_worker, SiloMessage::READ_VALIDATION_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << key_offset << tid;
                    });
    }

    static std::size_t new_abort_message(MessageBuffers& buffers,
                                         HostId destination_host,
                                         WorkerId destination_worker,
                                         ITable& table,
                                         const void* key) {
        return send(buffers, destination_host, destination_worker, SiloMessage::ABORT_REQUEST, table,
                    [&](Encoder& encoder) { encoder.write_n_bytes(key, table.key_size()); });
    }

    static std::size_t new_write_message(MessageBuffers& buffers,
                                         HostId destination_host,
                                         WorkerId destination_worker,
                                         ITable& table,
                                         const void* key,
                                         const void* value,
                                         std::uint64_t commit_tid,
                                         bool persist_commit_record = false) {
        return send(buffers, destination_host, destination_worker, SiloMessage::WRITE_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder << commit_tid << persist_commit_record;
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
                                               std::uint64_t commit_tid,
                                               bool sync_redo) {
        return send(buffers, destination_host, destination_worker, SiloMessage::REPLICATION_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        table.serialize_value(encoder, value);
                        encoder << commit_tid << sync_redo;
                    });
    }

    static std::size_t new_release_lock_message(MessageBuffers& buffers,
                                                HostId destination_host,
                                                WorkerId destination_worker,
                                                ITable& table,
                                                const void* key,
                                                std::uint64_t commit_tid) {
        return send(buffers, destination_host, destination_worker, SiloMessage::RELEASE_LOCK_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << commit_tid;
                    });
    }

  private:
    template <class Encode>
    static std::size_t send(MessageBuffers& buffers,
                            HostId destination_host,
                            WorkerId destination_worker,
                            SiloMessage type,
                            ITable& table,
                            Encode&& encode) {
        return send(buffers, destination_host, destination_worker, type, table.tableID(), table.partitionID(),
                    std::forward<Encode>(encode));
    }

    template <class Encode>
    static std::size_t send(MessageBuffers& buffers,
                            HostId destination_host,
                            WorkerId destination_worker,
                            SiloMessage type,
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

class SiloMessageHandler {
    using Transaction = SiloTransaction;
    using Handler = std::function<void(const Message&, MessageBuffers&, ITable&, Transaction*)>;

  public:
    static void search_request_handler(const Message& input,
                                       MessageBuffers& buffers,
                                       ITable& table,
                                       Transaction*) {
        check(input, SiloMessage::SEARCH_REQUEST, table);
        const auto key_size = table.key_size();
        const auto value_size = table.value_size();
        auto payload = input.payload();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint32_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> key_offset;

        std::string response_payload(value_size, '\0');
        const auto tid = SiloHelper::read(table.search(key), response_payload.data(), value_size);
        Encoder encoder(response_payload);
        encoder << tid << key_offset;
        send_response_payload(input, buffers, SiloMessage::SEARCH_RESPONSE, table, response_payload);
    }

    static void search_response_handler(const Message& input,
                                        MessageBuffers&,
                                        ITable& table,
                                        Transaction* txn) {
        check(input, SiloMessage::SEARCH_RESPONSE, table);
        const auto value_size = table.value_size();
        CHECK_EQ(input.payload().size(), value_size + sizeof(std::uint64_t) + sizeof(std::uint32_t));
        auto payload = input.payload();
        const void* value = payload.data();
        payload.remove_prefix(value_size);
        std::uint64_t tid = 0;
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> tid >> key_offset;
        auto& read_key = txn->readSet[key_offset];
        std::memcpy(read_key.get_value(), value, value_size);
        read_key.set_tid(tid);
        --txn->pendingResponses;
        txn->network_size += input.size();
    }

    static void lock_request_handler(const Message& input,
                                     MessageBuffers& buffers,
                                     ITable& table,
                                     Transaction*) {
        check(input, SiloMessage::LOCK_REQUEST, table);
        auto payload = input.payload();
        const auto key_size = table.key_size();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint32_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint32_t key_offset = 0;
        Decoder decoder(payload);
        decoder >> key_offset;
        auto& tid = *static_cast<SiloHelper::MetaDataType*>(table.search_metadata(key));
        bool success = false;
        const auto latest_tid = SiloHelper::lock(tid, success);
        send_response(input, buffers, SiloMessage::LOCK_RESPONSE, table, [&](Encoder& encoder) {
            encoder << success << latest_tid << key_offset;
        });
    }

    static void lock_response_handler(const Message& input,
                                      MessageBuffers&,
                                      ITable& table,
                                      Transaction* txn) {
        check(input, SiloMessage::LOCK_RESPONSE, table);
        bool success = false;
        std::uint64_t latest_tid = 0;
        std::uint32_t key_offset = 0;
        auto decoder = input.decoder();
        decoder >> success >> latest_tid >> key_offset;
        CHECK_EQ(decoder.size(), 0);
        auto& write_key = txn->writeSet[key_offset];
        bool tid_changed = false;
        if (success) {
            auto* read_key = txn->get_read_key(write_key.get_key());
            CHECK(read_key != nullptr);
            tid_changed = latest_tid != read_key->get_tid();
            write_key.set_tid(latest_tid);
            write_key.set_write_lock_bit();
        }
        --txn->pendingResponses;
        txn->network_size += input.size();
        if (!success || tid_changed) txn->abort_lock = true;
    }

    static void read_validation_and_redo_request_handler(const Message& input,
                                                         MessageBuffers& buffers,
                                                         ITable& table,
                                                         Transaction* txn) {
        CHECK_EQ(input.message_type(), static_cast<std::uint8_t>(SiloMessage::READ_VALIDATION_AND_REDO_REQUEST));
        auto decoder = input.decoder();
        std::size_t validation_size = 0;
        decoder >> validation_size;
        bool success = true;
        for (std::size_t i = 0; i < validation_size; ++i) {
            std::uint64_t table_id = 0, partition_id = 0;
            std::size_t key_size = 0;
            std::uint64_t tid = 0;
            decoder >> table_id >> partition_id >> key_size;
            auto* validation_table = txn->getTable(table_id, partition_id);
            CHECK_EQ(key_size, validation_table->key_size());
            const void* key = decoder.get_raw_ptr();
            decoder.remove_prefix(key_size);
            decoder >> tid;
            const auto latest_tid =
                static_cast<SiloHelper::MetaDataType*>(validation_table->search_metadata(key))->load();
            if (SiloHelper::remove_lock_bit(latest_tid) != tid || SiloHelper::is_locked(latest_tid)) success = false;
        }

        std::size_t redo_size = 0;
        decoder >> redo_size;
        CHECK(txn->get_logger());
        std::string output;
        for (std::size_t i = 0; i < redo_size; ++i) {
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
            stream << table_id << partition_id << key_size << std::string(static_cast<const char*>(key), key_size)
                   << value_size << std::string(static_cast<const char*>(value), value_size);
            output += stream.str();
        }
        CHECK_EQ(decoder.size(), 0);
        send_response(input, buffers, SiloMessage::READ_VALIDATION_AND_REDO_RESPONSE, table,
                      [&](Encoder& encoder) { encoder << success; });
        std::ostringstream vote;
        vote << success;
        output += vote.str();
        txn->get_logger()->write(output.c_str(), output.size(), true, txn->startTime);
    }

    static void read_validation_request_handler(const Message& input,
                                                MessageBuffers& buffers,
                                                ITable& table,
                                                Transaction*) {
        check(input, SiloMessage::READ_VALIDATION_REQUEST, table);
        auto payload = input.payload();
        const auto key_size = table.key_size();
        CHECK_EQ(payload.size(), key_size + sizeof(std::uint32_t) + sizeof(std::uint64_t));
        const void* key = payload.data();
        payload.remove_prefix(key_size);
        std::uint32_t key_offset = 0;
        std::uint64_t tid = 0;
        Decoder decoder(payload);
        decoder >> key_offset >> tid;
        const auto latest_tid = static_cast<SiloHelper::MetaDataType*>(table.search_metadata(key))->load();
        const bool success = SiloHelper::remove_lock_bit(latest_tid) == tid && !SiloHelper::is_locked(latest_tid);
        send_response(input, buffers, SiloMessage::READ_VALIDATION_RESPONSE, table, [&](Encoder& encoder) {
            encoder << success << key_offset;
        });
    }

    static void read_validation_response_handler(const Message& input,
                                                 MessageBuffers&,
                                                 ITable& table,
                                                 Transaction* txn) {
        check(input, SiloMessage::READ_VALIDATION_RESPONSE, table);
        bool success = false;
        std::uint32_t key_offset = 0;
        auto decoder = input.decoder();
        decoder >> success >> key_offset;
        CHECK_EQ(decoder.size(), 0);
        --txn->pendingResponses;
        txn->network_size += input.size();
        if (!success) txn->abort_read_validation = true;
    }

    static void read_validation_and_redo_response_handler(const Message& input,
                                                          MessageBuffers&,
                                                          ITable&,
                                                          Transaction* txn) {
        CHECK_EQ(input.message_type(), static_cast<std::uint8_t>(SiloMessage::READ_VALIDATION_AND_REDO_RESPONSE));
        bool success = false;
        auto decoder = input.decoder();
        decoder >> success;
        CHECK_EQ(decoder.size(), 0);
        --txn->pendingResponses;
        txn->network_size += input.size();
        if (!success) txn->abort_read_validation = true;
    }

    static void abort_request_handler(const Message& input,
                                      MessageBuffers&,
                                      ITable& table,
                                      Transaction*) {
        check(input, SiloMessage::ABORT_REQUEST, table);
        CHECK_EQ(input.payload().size(), table.key_size());
        auto& tid = *static_cast<SiloHelper::MetaDataType*>(table.search_metadata(input.payload().data()));
        SiloHelper::unlock(tid);
    }

    static void write_request_handler(const Message& input,
                                      MessageBuffers& buffers,
                                      ITable& table,
                                      Transaction* txn) {
        check(input, SiloMessage::WRITE_REQUEST, table);
        auto decoder = input.decoder();
        std::uint64_t commit_tid = 0;
        bool persist_commit_record = false;
        decoder >> commit_tid >> persist_commit_record;
        const void* key = decoder.get_raw_ptr();
        decoder.remove_prefix(table.key_size());
        auto value = decoder.bytes;
        table.deserialize_value(key, value);
        CHECK_EQ(value.size(), 0);
        send_response_payload(input, buffers, SiloMessage::WRITE_RESPONSE, table, std::string{});
        if (persist_commit_record) {
            CHECK(txn->get_logger());
            std::ostringstream stream;
            stream << commit_tid << true;
            const auto output = stream.str();
            txn->get_logger()->write(output.c_str(), output.size(), false, txn->startTime);
        }
    }

    static void write_response_handler(const Message& input,
                                       MessageBuffers&,
                                       ITable& table,
                                       Transaction* txn) {
        check(input, SiloMessage::WRITE_RESPONSE, table);
        CHECK_EQ(input.payload().size(), 0);
        --txn->pendingResponses;
        txn->network_size += input.size();
    }

    static void replication_request_handler(const Message& input,
                                            MessageBuffers& buffers,
                                            ITable& table,
                                            Transaction*) {
        check(input, SiloMessage::REPLICATION_REQUEST, table);
        auto payload = input.payload();
        const void* key = payload.data();
        payload.remove_prefix(table.key_size());
        auto value = payload;
        payload.remove_prefix(table.field_size());
        std::uint64_t commit_tid = 0;
        bool sync_redo = false;
        Decoder decoder(payload);
        decoder >> commit_tid >> sync_redo;
        CHECK_EQ(decoder.size(), 0);
        auto& tid = *static_cast<SiloHelper::MetaDataType*>(table.search_metadata(key));
        const auto last_tid = SiloHelper::lock(tid);
        CHECK_LT(last_tid, commit_tid);
        table.deserialize_value(key, value);
        SiloHelper::unlock(tid, commit_tid);
        send_response_payload(input, buffers, SiloMessage::REPLICATION_RESPONSE, table, std::string{});
    }

    static void replication_response_handler(const Message& input,
                                             MessageBuffers&,
                                             ITable& table,
                                             Transaction* txn) {
        check(input, SiloMessage::REPLICATION_RESPONSE, table);
        CHECK_EQ(input.payload().size(), 0);
        --txn->pendingResponses;
        txn->network_size += input.size();
    }

    static void release_lock_request_handler(const Message& input,
                                             MessageBuffers&,
                                             ITable& table,
                                             Transaction*) {
        check(input, SiloMessage::RELEASE_LOCK_REQUEST, table);
        auto payload = input.payload();
        const void* key = payload.data();
        payload.remove_prefix(table.key_size());
        std::uint64_t commit_tid = 0;
        Decoder decoder(payload);
        decoder >> commit_tid;
        CHECK_EQ(decoder.size(), 0);
        auto& tid = *static_cast<SiloHelper::MetaDataType*>(table.search_metadata(key));
        SiloHelper::unlock(tid, commit_tid);
    }

    static std::vector<Handler> get_message_handlers() {
        std::vector<Handler> handlers(static_cast<std::size_t>(ControlMessage::NFIELDS));
        handlers.push_back(search_request_handler);
        handlers.push_back(search_response_handler);
        handlers.push_back(lock_request_handler);
        handlers.push_back(lock_response_handler);
        handlers.push_back(read_validation_request_handler);
        handlers.push_back(read_validation_response_handler);
        handlers.push_back(read_validation_and_redo_request_handler);
        handlers.push_back(read_validation_and_redo_response_handler);
        handlers.push_back(abort_request_handler);
        handlers.push_back(write_request_handler);
        handlers.push_back(write_response_handler);
        handlers.push_back(replication_request_handler);
        handlers.push_back(replication_response_handler);
        handlers.push_back(release_lock_request_handler);
        return handlers;
    }

  private:
    static void check(const Message& input, SiloMessage type, ITable& table) {
        CHECK_EQ(input.message_type(), static_cast<std::uint8_t>(type));
        CHECK_EQ(input.table_id(), table.tableID());
        CHECK_EQ(input.partition_id(), table.partitionID());
    }

    static void send_response_payload(const Message& input,
                                      MessageBuffers& buffers,
                                      SiloMessage type,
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
                              SiloMessage type,
                              ITable& table,
                              Encode&& encode) {
        std::string payload;
        Encoder encoder(payload);
        encode(encoder);
        send_response_payload(input, buffers, type, table, payload);
    }
};

} // namespace star
