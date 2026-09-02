//
// Created by Yi Lu on 9/11/18.
//

#pragma once
#include "common/Encoder.h"
#include "common/MessageBuffers.h"
#include "core/ControlMessage.h"
#include "core/Table.h"
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include "protocol/TwoPLPashaLog/TwoPLPashaLogHelper.h"
#include "protocol/TwoPLPashaLog/TwoPLPashaLogRWKey.h"
#include "protocol/TwoPLPashaLog/TwoPLPashaLogTransaction.h"

namespace star {

enum class TwoPLPashaLogMessage : std::uint8_t {
    DATA_MIGRATION_REQUEST = static_cast<std::uint8_t>(ControlMessage::NFIELDS),
    DATA_MIGRATION_RESPONSE,
    DATA_MIGRATION_REQUEST_FOR_SCAN,
    DATA_MIGRATION_RESPONSE_FOR_SCAN,
    DATA_MOVEOUT_HINT,
    REMOTE_INSERT_REQUEST,
    REMOTE_INSERT_RESPONSE,
    REMOTE_DELETE_REQUEST,
    REPLICATION_REQUEST,
    REPLICATION_RESPONSE,
    NFIELDS
};

class TwoPLPashaLogMessageFactory {
  public:
    static std::size_t new_data_migration_message(MessageBuffers& buffers,
                                                  HostId destination_host,
                                                  WorkerId destination_worker,
                                                  ITable& table,
                                                  const void* key,
                                                  uint64_t transaction_id,
                                                  uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, TwoPLPashaLogMessage::DATA_MIGRATION_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder << transaction_id << key_offset;
                    });
    }

    static std::size_t new_data_migration_message_for_scan(MessageBuffers& buffers,
                                                           HostId destination_host,
                                                           WorkerId destination_worker,
                                                           ITable& table,
                                                           const void* min_key,
                                                           const void* max_key,
                                                           uint64_t limit,
                                                           uint64_t transaction_id,
                                                           uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker,
                    TwoPLPashaLogMessage::DATA_MIGRATION_REQUEST_FOR_SCAN, table, [&](Encoder& encoder) {
                        encoder.write_n_bytes(min_key, table.key_size());
                        encoder.write_n_bytes(max_key, table.key_size());
                        encoder << limit << transaction_id << key_offset;
                    });
    }

    static std::size_t new_data_move_out_hint_message(MessageBuffers& buffers,
                                                      HostId destination_host,
                                                      WorkerId destination_worker) {
        return send(buffers, destination_host, destination_worker,
                    TwoPLPashaLogMessage::DATA_MOVEOUT_HINT, 0, 0, [](Encoder&) {});
    }

    static std::size_t new_replication_message(MessageBuffers&,
                                               HostId,
                                               WorkerId,
                                               ITable& table,
                                               const void* key,
                                               const void* value,
                                               uint64_t commit_tid,
                                               bool sync_redo) {
        CHECK(0);
    }

    static std::size_t new_remote_insert_message(MessageBuffers& buffers,
                                                 HostId destination_host,
                                                 WorkerId destination_worker,
                                                 ITable& table,
                                                 const void* key,
                                                 void* value,
                                                 uint64_t transaction_id,
                                                 uint32_t key_offset) {
        return send(buffers, destination_host, destination_worker, TwoPLPashaLogMessage::REMOTE_INSERT_REQUEST, table,
                    [&](Encoder& encoder) {
                        encoder.write_n_bytes(key, table.key_size());
                        encoder.write_n_bytes(value, table.value_size());
                        encoder << transaction_id << key_offset;
                    });
    }

    static std::size_t new_remote_delete_message(MessageBuffers& buffers,
                                                 HostId destination_host,
                                                 WorkerId destination_worker,
                                                 ITable& table,
                                                 const void* key) {
        return send(buffers, destination_host, destination_worker, TwoPLPashaLogMessage::REMOTE_DELETE_REQUEST, table,
                    [&](Encoder& encoder) { encoder.write_n_bytes(key, table.key_size()); });
    }

  private:
    template <class Encode>
    static std::size_t send(MessageBuffers& buffers,
                            HostId destination_host,
                            WorkerId destination_worker,
                            TwoPLPashaLogMessage type,
                            ITable& table,
                            Encode&& encode) {
        return send(buffers, destination_host, destination_worker, type, table.tableID(), table.partitionID(),
                    std::forward<Encode>(encode));
    }

    template <class Encode>
    static std::size_t send(MessageBuffers& buffers,
                            HostId destination_host,
                            WorkerId destination_worker,
                            TwoPLPashaLogMessage type,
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

class TwoPLPashaLogMessageHandler {
    using Transaction = TwoPLPashaLogTransaction;
    using Handler = std::function<void(const Message&, MessageBuffers&, ITable&, Transaction*)>;

  public:
    static void data_migration_request_handler(const Message& input,
                                               MessageBuffers& buffers,
                                               ITable& table,
                                               Transaction*) {
        check(input, TwoPLPashaLogMessage::DATA_MIGRATION_REQUEST, table);
        auto key_size = table.key_size();

        /*
         * The structure of a data migration request: (key, transaction_id,
         * key_offset) The structure of a data migration response: (success,
         * key_offset)
         */

        auto stringPiece = input.payload();
        uint32_t key_offset;
        uint64_t transaction_id;
        bool success = false;

        CHECK_EQ(stringPiece.size(), key_size + sizeof(transaction_id) + sizeof(key_offset));

        // get row and offset
        const void* key = stringPiece.data();
        auto row = table.search(key);

        stringPiece.remove_prefix(key_size);
        star::Decoder dec(stringPiece);
        dec >> transaction_id >> key_offset;

        DCHECK(dec.size() == 0);

        // move the tuple to the shared region if it is not currently there
        // the return value does not matter
        // Hold a reference until the requester consumes the migration response.
        migration_result res = migration_manager->move_row_in(&table, key, row, true);
        if (res == migration_result::FAIL_OOM) {
            success = false;
        } else {
            success = true;
        }

        if (migration_manager->when_to_move_out == MigrationManager::OnDemand) {
            // after moving in the tuple, we move out tuples
            migration_manager->move_row_out(table.partitionID());
        }

        send_response(input, buffers, TwoPLPashaLogMessage::DATA_MIGRATION_RESPONSE, table,
                      [&](Encoder& encoder) { encoder << success << key_offset; });
    }

    static void data_migration_response_handler(const Message& input,
                                                MessageBuffers&,
                                                ITable& table,
                                                Transaction* txn) {
        check(input, TwoPLPashaLogMessage::DATA_MIGRATION_RESPONSE, table);
        auto table_id = input.table_id();
        auto partition_id = input.partition_id();
        auto value_size = table.value_size();

        /*
         * The structure of a data migration request: (key, transaction_id,
         * key_offset) The structure of a data migration response: (success,
         * key_offset)
         */

        auto stringPiece = input.payload();
        uint32_t key_offset;
        bool success;

        CHECK_EQ(stringPiece.size(), sizeof(success) + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> key_offset;

        if (success == false) {
            txn->abort_lock = true;
            txn->pendingResponses--;
            return;
        }

        TwoPLPashaLogRWKey& readKey = txn->readSet[key_offset];
        uint64_t tid = 0;

        // search cxl table and get the data
        TwoPLPashaSharedDataSCC* cached_scc_data = nullptr;
        char* migrated_row = twopl_pasha_log_global_helper->get_migrated_row(
            table_id, partition_id, readKey.get_key(), false, &cached_scc_data);
        if (migrated_row == nullptr) {
            txn->abort_lock = true;
        } else {
            // Transfer the migration reservation to the transaction. It is
            // released by release_migrated_rows() after commit or abort.
            readKey.set_reference_counted();

            // perform execution phase operations
            if (readKey.get_write_lock_request_bit()) {
                tid = twopl_pasha_log_global_helper->remote_take_write_lock_and_read(
                    migrated_row, readKey.get_value(), value_size, false, success);
            } else {
                tid = twopl_pasha_log_global_helper->remote_take_read_lock_and_read(
                    migrated_row, readKey.get_value(), value_size, false, success);
            }

            if (success) {
                if (readKey.get_value_slot() != nullptr) {
                    txn->bind_read_value(readKey, cached_scc_data->data.get(), value_size);
                }
                readKey.set_tid(tid);
                readKey.set_cached_migrated_row(migrated_row);
                readKey.set_cached_scc_data(cached_scc_data);
                DCHECK(readKey.get_local_index_read_bit() == 0);
                if (readKey.get_read_lock_request_bit()) {
                    readKey.set_read_lock_bit();
                }
                if (readKey.get_write_lock_request_bit()) {
                    readKey.set_write_lock_bit();
                }

            } else {
                txn->abort_lock = true;
            }
        }

        txn->pendingResponses--;
    }

    static void data_migration_request_for_scan_handler(const Message& input,
                                                        MessageBuffers& buffers,
                                                        ITable& table,
                                                        Transaction*) {
        check(input, TwoPLPashaLogMessage::DATA_MIGRATION_REQUEST_FOR_SCAN, table);
        auto key_size = table.key_size();

        /*
         * The structure of a data migration request: (min_key, max_key, limit,
         * transaction_id, key_offset) The structure of a data migration
         * response: (success, key_offset)
         */

        auto stringPiece = input.payload();
        uint64_t limit;
        uint64_t transaction_id;
        uint32_t key_offset;
        bool success = false;

        CHECK_EQ(stringPiece.size(),
                 key_size * 2 + sizeof(limit) + sizeof(transaction_id) + sizeof(key_offset));

        // get min_key
        const void* min_key = stringPiece.data();
        stringPiece.remove_prefix(key_size);

        // get max_key
        const void* max_key = stringPiece.data();
        stringPiece.remove_prefix(key_size);

        // get limit, transaction_id, and key_offset
        star::Decoder dec(stringPiece);
        dec >> limit >> transaction_id >> key_offset;

        DCHECK(dec.size() == 0);

        // do a scan to find all the tuples within the range plus the next tuple
        std::vector<RowRef> scan_results;
        std::vector<std::unique_ptr<char[]>> scan_value_buffers;
        std::vector<void*> scan_result_meta;
        auto scan_processor = [&](const void* key,
                                  void* meta_ptr,
                                  void* data_ptr,
                                  bool is_last_tuple) -> bool {
            DCHECK(key != nullptr);
            DCHECK(meta_ptr != nullptr);
            DCHECK(data_ptr != nullptr);

            bool migrating_next_key = false;

            if (limit != 0 && scan_results.size() == limit) {
                migrating_next_key = true;
            } else if (table.compare_key(key, max_key) > 0) {
                migrating_next_key = true;
            }

            if (table.compare_key(key, min_key) >= 0) {
                if (scan_results.size() > 0) {
                    if (table.compare_key(key, scan_results[scan_results.size() - 1].key) <= 0) {
                        return false;
                    }
                }
            } else {
                return false;
            }

            // record the current row in scan_results
            // we do not care about the return value of move_row_in
            auto value = std::make_unique<char[]>(table.value_size());
            std::memcpy(value.get(), data_ptr, table.value_size());
            scan_results.emplace_back(key, table.key_size(), value.get());
            scan_value_buffers.push_back(std::move(value));
            scan_result_meta.push_back(meta_ptr);

            if (migrating_next_key == true) {
                return true;
            } else {
                return false;
            }
        };
        table.scan(min_key, scan_processor);

        // there can be a race condition between scan and data move in
        // since a tuple can be deleted after a scan is done

        // move in every tuple - the return value does not matter
        // note that we do NOT increase reference count here!
        for (int i = 0; i < scan_results.size(); i++) {
            std::tuple<void*, void*> row_tuple(scan_result_meta[i], scan_results[i].value);
            migration_manager->move_row_in(&table, scan_results[i].key, row_tuple, false);
        }

        if (migration_manager->when_to_move_out == MigrationManager::OnDemand) {
            // after moving in the tuple, we move out tuples
            migration_manager->move_row_out(table.partitionID());
        }

        success = true;
        send_response(input, buffers, TwoPLPashaLogMessage::DATA_MIGRATION_RESPONSE_FOR_SCAN, table,
                      [&](Encoder& encoder) { encoder << success << key_offset; });
    }

    static void data_migration_response_for_scan_handler(const Message& input,
                                                         MessageBuffers&,
                                                         ITable& table,
                                                         Transaction* txn) {
        check(input, TwoPLPashaLogMessage::DATA_MIGRATION_RESPONSE_FOR_SCAN, table);
        auto table_id = input.table_id();
        auto partition_id = input.partition_id();

        /*
         * The structure of a data migration request: (key, transaction_id,
         * key_offset) The structure of a data migration response: (success,
         * key_offset)
         */

        auto stringPiece = input.payload();
        uint32_t key_offset;
        bool success;

        CHECK_EQ(stringPiece.size(), sizeof(success) + sizeof(key_offset));

        Decoder dec(stringPiece);
        dec >> success >> key_offset;
        DCHECK(success == true);

        TwoPLPashaLogRWKey& scanKey = txn->scanSet[key_offset];
        uint64_t tid = 0;

        const void* min_key = scanKey.get_scan_min_key();
        const void* max_key = scanKey.get_scan_max_key();
        uint64_t limit = scanKey.get_scan_limit();
        int type = scanKey.get_request_type();
        auto& scan_results = *reinterpret_cast<std::vector<RowRef>*>(scanKey.get_scan_res_vec());
        auto& scan_result_meta =
            *reinterpret_cast<std::vector<void*>*>(scanKey.get_scan_res_meta_vec());

        // we do the next-key locking logic inside this function
        bool scan_success = false; // it is possible that the range is empty -
                                   // we return fail and abort in this case
        bool migration_required = false;
        auto remote_scan_processor =
            [&](const void* key, void* cxl_row, bool is_last_tuple) -> bool {
            DCHECK(key != nullptr);
            DCHECK(cxl_row != nullptr);
            DCHECK(scan_results.size() <= limit);

            bool locking_next_tuple = false;

            if (is_last_tuple == true) {
                locking_next_tuple = true;
            } else if (limit != 0 && scan_results.size() == limit) {
                locking_next_tuple = true;
            } else if (table.compare_key(key, max_key) > 0) {
                locking_next_tuple = true;
            }

            if (table.compare_key(key, min_key) >= 0) {
                if (scan_results.size() > 0) {
                    if (table.compare_key(key, scan_results[scan_results.size() - 1].key) <= 0) {
                        return false;
                    }
                }
            } else {
                return false;
            }

            // check if the previous key and the next key are real
            TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(cxl_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();
            if (table.compare_key(key, min_key) == 0) {
                // if the first key matches the min_key, then we do not care
                // about the previous key
                if (smeta->get_next_key_real_bit() == false) {
                    migration_required = true;
                }
            } else if (scan_results.size() == limit) {
                // we do not care about the next key of the next key
                if (smeta->get_prev_key_real_bit() == false) {
                    migration_required = true;
                }
            } else {
                // for intermediate keys, we care about both the next and
                // previous keys
                if (smeta->get_next_key_real_bit() == false
                    || smeta->get_prev_key_real_bit() == false) {
                    migration_required = true;
                }
            }
            smeta->unlock();

            // stop immediately if data migration is needed
            if (migration_required == true) {
                scan_success = false;
                return true;
            }

            // TODO: Theoretically, we need to check if the current tuple is
            // already locked by previous queries. But we can ignore it for now
            // because we never generate transactions with duplicated or
            // overlapped queries.

            // try to acquire the lock and increase the reference count if
            // locking succeeds
            bool lock_success = false;
            if (type == TwoPLPashaLogRWKey::SCAN_FOR_READ) {
                twopl_pasha_log_global_helper->remote_read_lock_and_inc_ref_cnt(
                    reinterpret_cast<char*>(cxl_row), table.value_size(), lock_success);
            } else if (type == TwoPLPashaLogRWKey::SCAN_FOR_UPDATE) {
                twopl_pasha_log_global_helper->remote_write_lock_and_inc_ref_cnt(
                    reinterpret_cast<char*>(cxl_row), table.value_size(), lock_success);
            } else if (type == TwoPLPashaLogRWKey::SCAN_FOR_INSERT) {
                twopl_pasha_log_global_helper->remote_write_lock_and_inc_ref_cnt(
                    reinterpret_cast<char*>(cxl_row), table.value_size(), lock_success);
            } else if (type == TwoPLPashaLogRWKey::SCAN_FOR_DELETE) {
                twopl_pasha_log_global_helper->remote_write_lock_and_inc_ref_cnt(
                    reinterpret_cast<char*>(cxl_row), table.value_size(), lock_success);
            } else {
                DCHECK(0);
            }

            if (lock_success == true) {
                // acquiring lock succeeds
                if (locking_next_tuple == false) {
                    auto* value = txn->allocate_value_buffer(table.tableID(), table.partitionID());
                    std::memcpy(value, scc_data->data.get(), table.value_size());
                    scan_results.emplace_back(key, table.key_size(), value);
                    scan_result_meta.push_back(cxl_row);
                    // continue scan
                    return false;
                } else {
                    // scan succeeds - store the next-tuple and quit
                    scanKey.set_next_row_meta(cxl_row);
                    scanKey.set_next_row_locked();
                    scan_success = true;
                    return true;
                }
            } else {
                // stop and fail immediately if we fail to acquire a lock
                scan_success = false;
                return true;
            }
        };

        CXLTableBase* target_cxl_table =
            twopl_pasha_log_global_helper->get_cxl_table(table_id, partition_id);
        target_cxl_table->scan(min_key, remote_scan_processor);

        if (migration_required == true) {
            // if race condition happens, we abort and try again later
            // race condition example: the row is moved out before we access it
            DCHECK(scan_success == false);
            txn->abort_lock = true;
        } else {
            if (scan_success == false) {
                txn->abort_lock = true;
            } else {
                // remote scan succeed!
                // do nothing
            }
        }

        // mark it as reference counted so that we know if we need to release it
        // upon commit/abort
        scanKey.set_reference_counted();

        txn->pendingResponses--;
    }

    static void data_move_out_hint_handler(const Message& input,
                                           MessageBuffers&,
                                           ITable& table,
                                           Transaction*) {
        check(input, TwoPLPashaLogMessage::DATA_MOVEOUT_HINT, table);
        CHECK_EQ(input.payload().size(), 0);
        migration_manager->move_row_out(table.partitionID());
    }

    static void remote_insert_request_handler(const Message& input,
                                              MessageBuffers& buffers,
                                              ITable& table,
                                              Transaction*) {
        check(input, TwoPLPashaLogMessage::REMOTE_INSERT_REQUEST, table);
        auto key_size = table.key_size();
        auto value_size = table.value_size();

        /*
         * The structure of a remote insert request: (primary key, value)
         */

        auto stringPiece = input.payload();
        uint64_t transaction_id;
        uint32_t key_offset;

        CHECK_EQ(stringPiece.size(),
                 key_size + value_size + sizeof(transaction_id) + sizeof(key_offset));

        // get the key
        const void* key = stringPiece.data();
        stringPiece.remove_prefix(key_size);

        // get the value
        const void* value = stringPiece.data();
        stringPiece.remove_prefix(value_size);

        // get transaction_id, and key_offset
        star::Decoder dec(stringPiece);
        dec >> transaction_id >> key_offset;

        DCHECK(dec.size() == 0);

        // insert a placeholder
        void* next_row_meta = nullptr;
        bool insert_success = twopl_pasha_log_global_helper->insert_and_update_next_key_info(
            &table, key, value, false, next_row_meta);
        DCHECK(insert_success == true);

        // move it into CXL memory
        auto row = table.search(key);
        migration_manager->move_row_in(&table, key, row, true);

        send_response(input, buffers, TwoPLPashaLogMessage::REMOTE_INSERT_RESPONSE, table,
                      [&](Encoder& encoder) { encoder << insert_success << key_offset; });
    }

    static void remote_insert_response_handler(const Message& input,
                                               MessageBuffers&,
                                               ITable& table,
                                               Transaction* txn) {
        check(input, TwoPLPashaLogMessage::REMOTE_INSERT_RESPONSE, table);
        auto table_id = input.table_id();
        auto partition_id = input.partition_id();

        /*
         * The structure of a remote insert response: (success, key_offset)
         */

        auto stringPiece = input.payload();
        bool success;
        uint32_t key_offset;

        CHECK_EQ(stringPiece.size(), sizeof(success) + sizeof(key_offset));

        // get success and key_offset
        star::Decoder dec(stringPiece);
        dec >> success >> key_offset;

        // always succeeds
        DCHECK(success == true);

        TwoPLPashaLogRWKey& insertKey = txn->insertSet[key_offset];
        DCHECK(insertKey.get_processed() == true);

        // mark the placeholder as valid
        auto key = insertKey.get_key();
        CXLTableBase* target_cxl_table =
            twopl_pasha_log_global_helper->get_cxl_table(table_id, partition_id);
        char* cxl_row = reinterpret_cast<char*>(target_cxl_table->search(key));
        TwoPLPashaLogHelper::remote_modify_tuple_valid_bit(cxl_row, true);

        // record it locally
        insertKey.set_inserted_cxl_row(cxl_row);

        // mark it as reference counted so that we know if we need to release it
        // upon commit/abort
        insertKey.set_reference_counted();

        txn->pendingResponses--;
    }

    static void remote_delete_request_handler(const Message& input,
                                              MessageBuffers&,
                                              ITable& table,
                                              Transaction*) {
        check(input, TwoPLPashaLogMessage::REMOTE_DELETE_REQUEST, table);
        auto key_size = table.key_size();

        /*
         * The structure of a remote delete request: (primary key)
         */

        auto stringPiece = input.payload();
        CHECK_EQ(stringPiece.size(), key_size);

        // get the key
        const void* key = stringPiece.data();

        // delete the key and untrack it if necessary
        migration_manager->delete_specific_row_and_move_out(&table, key, false);
    }

    static void replication_request_handler(const Message&,
                                            MessageBuffers&,
                                            ITable& table,
                                            Transaction*) {
        DCHECK(0);
    }

    static void replication_response_handler(const Message&,
                                             MessageBuffers&,
                                             ITable& table,
                                             Transaction*) {
        DCHECK(0);
    }

  public:
    static std::vector<Handler> get_message_handlers() {
        std::vector<Handler> v(static_cast<std::size_t>(ControlMessage::NFIELDS));
        v.push_back(data_migration_request_handler);
        v.push_back(data_migration_response_handler);
        v.push_back(data_migration_request_for_scan_handler);
        v.push_back(data_migration_response_for_scan_handler);
        v.push_back(data_move_out_hint_handler);
        v.push_back(remote_insert_request_handler);
        v.push_back(remote_insert_response_handler);
        v.push_back(remote_delete_request_handler);
        // replication is not supported
        // v.push_back(replication_request_handler);
        // v.push_back(replication_response_handler);
        return v;
    }

  private:
    static void check(const Message& input, TwoPLPashaLogMessage type, ITable& table) {
        CHECK_EQ(input.message_type(), static_cast<std::uint8_t>(type));
        CHECK_EQ(input.table_id(), table.tableID());
        CHECK_EQ(input.partition_id(), table.partitionID());
    }

    template <class Encode>
    static void send_response(const Message& input,
                              MessageBuffers& buffers,
                              TwoPLPashaLogMessage type,
                              ITable& table,
                              Encode&& encode) {
        std::string payload;
        Encoder encoder(payload);
        encode(encoder);
        auto response = buffers.make_direct_message(input.source_host_id(),
                                                    input.source_worker_id(),
                                                    static_cast<std::uint8_t>(type),
                                                    table.tableID(),
                                                    table.partitionID());
        response.append_bytes(payload.data(), payload.size());
        buffers.send_message(response);
    }
};

} // namespace star
