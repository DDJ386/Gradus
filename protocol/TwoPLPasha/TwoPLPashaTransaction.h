//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include "common/Message.h"
#include "common/Operation.h"
#include "common/WALLogger.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/TwoPLPasha/TwoPLPashaRWKey.h"
#include <chrono>
#include <glog/logging.h>
#include <memory>
#include <unordered_set>
#include <vector>

namespace star {
class TwoPLPashaTransaction {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    TwoPLPashaTransaction(std::size_t coordinator_id,
                          std::size_t partition_id,
                          Partitioner& partitioner,
                          std::size_t ith_replica)
        : coordinator_id(coordinator_id), partition_id(partition_id),
          startTime(std::chrono::steady_clock::now()), partitioner(partitioner),
          ith_replica(ith_replica) {
        reset();
    }

    virtual ~TwoPLPashaTransaction() = default;

    virtual size_t get_txn_type() = 0;

    void set_logger(WALLogger* logger) { this->logger = logger; }

    WALLogger* get_logger() { return this->logger; }

    std::size_t commit_unlock_time_us = 0;
    std::size_t commit_work_time_us = 0;
    std::size_t commit_write_back_time_us = 0;
    std::size_t remote_work_time_us = 0;
    std::size_t local_work_time_us = 0;
    std::size_t handle_request_time_us = 0;

    std::size_t commit_prepare_time_us = 0;
    std::size_t commit_persistence_time_us = 0;
    std::size_t commit_replication_time_us = 0;
    std::size_t commit_acquire_lock_time_us = 0;
    std::size_t read_validation_time_us = 0;
    std::size_t insert_prepare_time_us = 0;
    std::size_t local_process_time_us = 0;
    virtual void record_commit_acquire_lock_time(uint64_t us) { commit_acquire_lock_time_us += us; }
    virtual size_t get_commit_acquire_lock_time() { return commit_acquire_lock_time_us; }
    virtual void record_read_validation_time(uint64_t us) { read_validation_time_us += us; }
    virtual size_t get_read_validation_time() { return read_validation_time_us; }
    virtual void record_insert_prepare_time(uint64_t us) { insert_prepare_time_us += us; }
    virtual size_t get_insert_prepare_time() { return insert_prepare_time_us; }
    virtual void record_local_process_time(uint64_t us) { local_process_time_us += us; }
    virtual size_t get_local_process_time() { return local_process_time_us; }
    virtual void record_commit_replication_time(uint64_t us) { commit_replication_time_us += us; }

    virtual size_t get_commit_replication_time() { return commit_replication_time_us; }
    virtual void record_commit_persistence_time(uint64_t us) { commit_persistence_time_us += us; }

    virtual size_t get_commit_persistence_time() { return commit_persistence_time_us; }

    virtual void record_commit_prepare_time(uint64_t us) { commit_prepare_time_us += us; }

    virtual size_t get_commit_prepare_time() { return commit_prepare_time_us; }

    virtual void record_remote_work_time(uint64_t us) { remote_work_time_us += us; }

    virtual size_t get_remote_work_time() { return remote_work_time_us; }

    virtual void record_local_work_time(uint64_t us) { local_work_time_us += us; }

    virtual size_t get_local_work_time() { return local_work_time_us; }

    virtual void record_commit_work_time(uint64_t us) { commit_work_time_us += us; }

    virtual size_t get_commit_work_time() { return commit_work_time_us; }

    virtual void record_commit_write_back_time(uint64_t us) { commit_write_back_time_us += us; }

    virtual size_t get_commit_write_back_time() { return commit_write_back_time_us; }

    virtual void record_commit_unlock_time(uint64_t us) { commit_unlock_time_us += us; }

    virtual size_t get_commit_unlock_time() { return commit_unlock_time_us; }

    virtual void record_handle_request_time(uint64_t us) { handle_request_time_us += us; }

    virtual size_t get_handle_request_time() { return handle_request_time_us; }

    virtual void deserialize_lock_status(Decoder& dec) {}

    virtual void serialize_lock_status(Encoder& enc) {}

    virtual int32_t get_partition_count() = 0;

    virtual int32_t get_partition(int i) = 0;

    virtual bool is_single_partition() = 0;

    virtual const std::string serialize(std::size_t ith_replica = 0) = 0;

    virtual ITable* getTable(size_t tableId, size_t partitionId) {
        return get_table(tableId, partitionId);
    }

    void reset() {
        pendingResponses = 0;
        network_size = 0;
        abort_lock = false;
        abort_read_validation = false;
        abort_insert = false;
        abort_delete = false;
        commit_acquire_lock_time_us = 0;
        read_validation_time_us = 0;
        insert_prepare_time_us = 0;
        local_process_time_us = 0;
        commit_unlock_time_us = 0;
        commit_work_time_us = 0;
        commit_write_back_time_us = 0;
        remote_work_time_us = 0;
        local_work_time_us = 0;
        handle_request_time_us = 0;
        commit_prepare_time_us = 0;
        commit_persistence_time_us = 0;
        commit_replication_time_us = 0;
        distributed_transaction = false;
        access_count = 0;
        access_with_req_count = 0;
        cxl_table_lookup_count = 0;
        cxl_table_hit_count = 0;
        execution_phase = true;
        operation.clear();
        readSet.clear();
        writeSet.clear();
        scanSet.clear();
        insertSet.clear();
        deleteSet.clear();
        valueBufferArena.clear();
    }

    bool should_abort() {
        return abort_lock || abort_read_validation || abort_insert || abort_delete;
    }

    virtual TransactionResult execute(std::size_t worker_id) = 0;

    virtual void reset_query() = 0;

    template <class KeyType, class ValueType>
    void search_local_index(std::size_t table_id,
                            std::size_t partition_id,
                            const KeyType& key,
                            ValueType& value,
                            bool readonly) {
        TwoPLPashaRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value(&value);

        readKey.set_local_index_read_bit();
        readKey.set_read_lock_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_local_index(std::size_t table_id,
                            std::size_t partition_id,
                            const KeyType& key,
                            ValueType*& value,
                            bool readonly) {
        TwoPLPashaRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        readKey.set_local_index_read_bit();
        readKey.set_read_lock_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_read(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& key,
                         ValueType& value) {
        TwoPLPashaRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value(&value);

        readKey.set_read_lock_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_read(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& key,
                         ValueType*& value) {
        TwoPLPashaRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        readKey.set_read_lock_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_update(std::size_t table_id,
                           std::size_t partition_id,
                           const KeyType& key,
                           ValueType& value) {
        TwoPLPashaRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value(&value);

        readKey.set_write_lock_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_update(std::size_t table_id,
                           std::size_t partition_id,
                           const KeyType& key,
                           ValueType*& value) {
        TwoPLPashaRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        readKey.set_write_lock_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void update(std::size_t table_id,
                std::size_t partition_id,
                const KeyType& key,

                
                const ValueType& value) {
        TwoPLPashaRWKey writeKey;

        writeKey.set_table_id(table_id);
        writeKey.set_partition_id(partition_id);

        writeKey.set_key(&key);
        // the object pointed by value will not be updated
        writeKey.set_value(const_cast<ValueType*>(&value));

        auto read_set_pos = get_read_key_pos(writeKey);
        writeKey.set_read_set_pos(read_set_pos);

        add_to_write_set(writeKey);
    }

    template <class KeyType, class ValueType>
    void update(std::size_t table_id,
                std::size_t partition_id,
                const KeyType& key,
                ValueType* value) {
        TwoPLPashaRWKey writeKey;

        writeKey.set_table_id(table_id);
        writeKey.set_partition_id(partition_id);

        writeKey.set_key(&key);
        writeKey.set_value(value);

        auto read_set_pos = get_read_key_pos(writeKey);
        writeKey.set_read_set_pos(read_set_pos);

        add_to_write_set(writeKey);
    }

    template <class KeyType>
    void scan_for_read(std::size_t table_id,
                       std::size_t partition_id,
                       const KeyType& min_key,
                       const KeyType& max_key,
                       uint64_t limit,
                       void* results) {
        TwoPLPashaRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_scan_args(&min_key, &max_key, limit, results, TwoPLPashaRWKey::SCAN_FOR_READ);

        add_to_scan_set(scanKey);
    }

    template <class KeyType>
    void scan_for_update(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& min_key,
                         const KeyType& max_key,
                         uint64_t limit,
                         void* results) {
        TwoPLPashaRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_scan_args(&min_key, &max_key, limit, results, TwoPLPashaRWKey::SCAN_FOR_UPDATE);

        add_to_scan_set(scanKey);
    }

    template <class KeyType>
    void scan_for_insert(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& min_key,
                         const KeyType& max_key,
                         uint64_t limit,
                         void* results) {
        TwoPLPashaRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_scan_args(&min_key, &max_key, limit, results, TwoPLPashaRWKey::SCAN_FOR_INSERT);

        add_to_scan_set(scanKey);
    }

    template <class KeyType>
    void scan_for_delete(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& min_key,
                         const KeyType& max_key,
                         uint64_t limit,
                         void* results) {
        TwoPLPashaRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_scan_args(&min_key, &max_key, limit, results, TwoPLPashaRWKey::SCAN_FOR_DELETE);

        add_to_scan_set(scanKey);
    }

    /*
     * The current code does not correctly handle repeated access within a
     * single transaction - repeated read/write, overlapped scan, consecutive
     * insert/delete. This is because we did not implement the ownership of
     * locks so we cannot check if a lock is already held by a transaction.
     * Right now, for consecutive inserts, we only lock the last key.
     */
    template <class KeyType, class ValueType>
    void insert_row(std::size_t table_id,
                    std::size_t partition_id,
                    const KeyType& key,
                    ValueType& value,
                    bool require_lock_next_key = false) {
        TwoPLPashaRWKey insertKey;

        insertKey.set_table_id(table_id);
        insertKey.set_partition_id(partition_id);

        insertKey.set_key(&key);
        insertKey.set_value(&value);

        if (require_lock_next_key == true)
            insertKey.set_require_lock_next_row();

        add_to_insert_set(insertKey);
    }

    template <class KeyType, class ValueType>
    void insert_row(std::size_t table_id,
                    std::size_t partition_id,
                    const KeyType& key,
                    ValueType*& value,
                    bool require_lock_next_key = false) {
        TwoPLPashaRWKey insertKey;

        insertKey.set_table_id(table_id);
        insertKey.set_partition_id(partition_id);

        insertKey.set_key(&key);
        insertKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        if (require_lock_next_key) {
            insertKey.set_require_lock_next_row();
        }

        add_to_insert_set(insertKey);
    }

    template <class KeyType>
    void delete_row(std::size_t table_id,
                    std::size_t partition_id,
                    const KeyType& key) {
        TwoPLPashaRWKey deleteKey;

        deleteKey.set_table_id(table_id);
        deleteKey.set_partition_id(partition_id);

        deleteKey.set_key(&key);

        auto read_set_pos = get_read_key_pos(deleteKey);
        deleteKey.set_read_set_pos(read_set_pos);

        add_to_delete_set(deleteKey);
    }

    bool process_requests(std::size_t worker_id, bool last_call_in_transaction = true) {
        bool ret = false;
        ScopedTimer t_local_process([&, this](uint64_t us) { this->record_local_process_time(us); });

        // processing read requests
        for (int i = int(readSet.size()) - 1; i >= 0; i--) {
            // early return
            if (readSet[i].get_processed() == true) {
                break;
            }

            const TwoPLPashaRWKey& readKey = readSet[i];
            std::tuple<void*, void*> cached_local_row;
            char* cached_migrated_row = nullptr;
            bool success = false, remote = false;
            auto tid = lock_request_handler(readKey.get_table_id(),
                                            readKey.get_partition_id(),
                                            i,
                                            readKey.get_key(),
                                            readKey.get_value(),
                                            readSet[i].get_local_index_read_bit(),
                                            readSet[i].get_write_lock_request_bit(),
                                            cached_local_row,
                                            cached_migrated_row,
                                            success,
                                            remote);

            if (!remote) {
                readSet[i].set_cached_local_row(cached_local_row);
                readSet[i].set_cached_migrated_row(cached_migrated_row);
                if (success) {
                    readSet[i].set_tid(tid);
                    if (readSet[i].get_read_lock_request_bit()
                        && !readSet[i].get_local_index_read_bit()) {
                        readSet[i].set_read_lock_bit();
                    }

                    if (readSet[i].get_write_lock_request_bit()) {
                        readSet[i].set_write_lock_bit();
                    }
                } else {
                    abort_lock = true;
                    ret = true;
                    goto process_net_req_and_ret;
                }
            }
            readSet[i].set_processed();
        }

        // processing scan requests
        for (int i = int(scanSet.size()) - 1; i >= 0; i--) {
            // early return
            if (scanSet[i].get_processed() == true) {
                break;
            }

            const TwoPLPashaRWKey& scanKey = scanSet[i];
            void* next_row_meta = nullptr;
            bool migration_required = false;
            bool success = scanRequestHandler(scanKey.get_table_id(),
                                              scanKey.get_partition_id(),
                                              i,
                                              scanKey.get_scan_min_key(),
                                              scanKey.get_scan_max_key(),
                                              scanKey.get_scan_limit(),
                                              scanKey.get_request_type(),
                                              scanKey.get_scan_res_vec(),
                                              scanKey.get_scan_res_meta_vec(),
                                              next_row_meta,
                                              migration_required);
            if (migration_required == false) {
                if (success == false) {
                    // we fail because of failing to get locks
                    this->abort_lock = true;
                    ret = true;
                    goto process_net_req_and_ret;
                }
                // scan succeeds
                scanSet[i].set_next_row_meta(next_row_meta);
                scanSet[i].set_next_row_locked();
            } else {
                // do nothing
            }
            scanSet[i].set_processed();
        }

        // processing insert requests
        for (int i = int(insertSet.size()) - 1; i >= 0; i--) {
            // early return
            if (insertSet[i].get_processed() == true) {
                break;
            }

            const TwoPLPashaRWKey& insertKey = insertSet[i];
            void* next_row_meta = nullptr;
            if (insertSet[i].get_value_slot() != nullptr) {
                insertSet[i].bind_value(allocate_value_buffer(insertKey.get_table_id(), insertKey.get_partition_id()));
            }
            bool success = insertRequestHandler(insertKey.get_table_id(),
                                                insertKey.get_partition_id(),
                                                i,
                                                insertKey.get_key(),
                                                insertKey.get_value(),
                                                insertKey.get_require_lock_next_row(),
                                                next_row_meta);
            if (success == false) {
                this->abort_insert = true;
                ret = true;
                goto process_net_req_and_ret;
            }
            if (insertKey.get_require_lock_next_row() == true) {
                insertSet[i].set_next_row_meta(next_row_meta);
                insertSet[i].set_next_row_locked();
            }
            insertSet[i].set_processed();
        }

        // processing delete requests
        for (int i = int(deleteSet.size()) - 1; i >= 0; i--) {
            // early return
            if (deleteSet[i].get_processed() == true) {
                break;
            }

            const TwoPLPashaRWKey& deleteKey = deleteSet[i];
            bool success = deleteRequestHandler(
                deleteKey.get_table_id(), deleteKey.get_partition_id(), i, deleteKey.get_key());
            if (success == false) {
                this->abort_delete = true;
                ret = true;
                goto process_net_req_and_ret;
            }
            deleteSet[i].set_processed();
        }

    process_net_req_and_ret:
        t_local_process.end();
        if (pendingResponses > 0) {
            ScopedTimer t_remote_work(
                [&, this](uint64_t us) { this->record_remote_work_time(us); });
            while (pendingResponses > 0) {
                remote_request_handler(0);
            }
        }

        // we may decide to abort after processing some messages
        if (should_abort()) {
            ret = true;
        }

        return ret;
    }

    TwoPLPashaRWKey* get_read_key(const void* key) {
        for (auto i = 0u; i < readSet.size(); i++) {
            if (readSet[i].get_key() == key) {
                return &readSet[i];
            }
        }

        return nullptr;
    }

    int get_read_key_pos(const TwoPLPashaRWKey& key) {
        auto table_id = key.get_table_id();
        auto partition_id = key.get_partition_id();
        for (auto i = 0u; i < readSet.size(); i++) {
            auto& read_key = readSet[i];
            if (table_id == read_key.get_table_id() && partition_id == read_key.get_partition_id()
                && get_table(table_id, partition_id)->compare_key(read_key.get_key(), key.get_key()) == 0) {
                return i;
            }
        }
        return -1;
    }

    std::size_t add_to_read_set(const TwoPLPashaRWKey& key) {
        readSet.push_back(key);
        return readSet.size() - 1;
    }

    std::size_t add_to_write_set(const TwoPLPashaRWKey& key) {
        writeSet.push_back(key);
        return writeSet.size() - 1;
    }

    void bind_matching_write_values(const TwoPLPashaRWKey& readKey) {
        for (auto& writeKey : writeSet) {
            if (writeKey.get_value() != nullptr) {
                continue;
            }
            if (writeKey.get_table_id() == readKey.get_table_id()
                && writeKey.get_partition_id() == readKey.get_partition_id()
                && writeKey.get_key() == readKey.get_key()) {
                writeKey.set_value(readKey.get_value());
            }
        }
    }

    void bind_read_value(TwoPLPashaRWKey& read_key, void* source, std::size_t value_size) {
        CHECK(source != nullptr);
        if (read_key.get_write_lock_request_bit()) {
            void* undo = allocate_value_buffer(value_size);
            std::memcpy(undo, source, value_size);
            read_key.set_undo_value(undo);
        }
        read_key.bind_value(source);
    }

    void bind_write_values_from_read_set() {
        for (auto& write_key : writeSet) {
            const auto pos = write_key.get_read_set_pos();
            if (pos != -1 && write_key.get_value() == nullptr) {
                CHECK(static_cast<std::size_t>(pos) < readSet.size());
                write_key.set_value(readSet[pos].get_value());
            }
        }
    }

    std::size_t add_to_scan_set(const TwoPLPashaRWKey& key) {
        scanSet.push_back(key);
        return scanSet.size() - 1;
    }

    std::size_t add_to_insert_set(const TwoPLPashaRWKey& key) {
        insertSet.push_back(key);
        return insertSet.size() - 1;
    }

    std::size_t add_to_delete_set(const TwoPLPashaRWKey& key) {
        deleteSet.push_back(key);
        return deleteSet.size() - 1;
    }

    void* allocate_value_buffer(std::size_t table_id, std::size_t partition_id) {
        auto* table = get_table(table_id, partition_id);
        CHECK(table != nullptr);
        auto buffer = std::make_unique<char[]>(table->value_size());
        auto* value = buffer.get();
        valueBufferArena.push_back(std::move(buffer));
        return value;
    }

    void* allocate_value_buffer(std::size_t value_size) {
        auto buffer = std::make_unique<char[]>(value_size);
        auto* value = buffer.get();
        valueBufferArena.push_back(std::move(buffer));
        return value;
    }

  public:
    std::size_t coordinator_id, partition_id;
    std::chrono::steady_clock::time_point startTime;
    std::size_t pendingResponses;
    std::size_t network_size;
    bool abort_lock, abort_read_validation, abort_insert, abort_delete;
    bool distributed_transaction;
    uint64_t access_count{0};
    uint64_t access_with_req_count{0};
    uint64_t cxl_table_lookup_count{0};
    uint64_t cxl_table_hit_count{0};

    void record_access(uint64_t count = 1) { access_count += count; }

    void record_request() { distributed_transaction = true; }

    void record_access_with_req(uint64_t count = 1) {
        access_with_req_count += count;
        record_request();
    }

    uint64_t get_access_count() const { return access_count; }

    uint64_t get_access_with_req_count() const { return access_with_req_count; }

    void record_cxl_table_lookup(bool hit) {
        cxl_table_lookup_count++;
        cxl_table_hit_count += hit;
    }

    uint64_t get_cxl_table_lookup_count() const { return cxl_table_lookup_count; }

    uint64_t get_cxl_table_hit_count() const { return cxl_table_hit_count; }
    bool execution_phase;

    // table id, partition id, key_offset, key, value, local_index_read?, write_lock?,
    // success?, remote?
    std::function<uint64_t(std::size_t,
                           std::size_t,
                           uint32_t,
                           const void*,
                           void*,
                           bool,
                           bool,
                           std::tuple<void*, void*>&,
                           char*&,
                           bool&,
                           bool&)>
        lock_request_handler;
    // table id, partition id, key_offset, min_key, max_key, results
    std::function<bool(std::size_t,
                       std::size_t,
                       uint32_t,
                       const void*,
                       const void*,
                       uint64_t,
                       int,
                       void*,
                       void*,
                       void*&, 
                       bool&)>
        scanRequestHandler;
    // table id, partition id, key_offset, key, value
    std::function<bool(
        std::size_t, std::size_t, uint32_t, const void*, void*, bool, void*&)> 
        insertRequestHandler;
    // table id, partition id, key_offset, key
    std::function<bool(std::size_t, std::size_t, uint32_t, const void*)> deleteRequestHandler;
    // processed a request?
    std::function<std::size_t(std::size_t id)> remote_request_handler;

    std::function<ITable*(std::size_t, std::size_t)> get_table;

    Partitioner& partitioner;
    std::size_t ith_replica;
    Operation operation;
    std::vector<TwoPLPashaRWKey> readSet, writeSet, scanSet, insertSet, deleteSet;
    std::vector<std::unique_ptr<char[]>> valueBufferArena;
    WALLogger* logger = nullptr;
    uint64_t txn_random_seed_start = 0;
    uint64_t transaction_id = 0;
    uint64_t straggler_wait_time = 0;

    std::unordered_set<std::size_t> remote_hosts_involved;
};
} // namespace star
