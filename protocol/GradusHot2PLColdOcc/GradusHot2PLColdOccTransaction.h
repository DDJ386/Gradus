#pragma once

#include "common/CXLMemory.h"
#include "common/Operation.h"
#include "common/Time.h"
#include "common/ValueBufferPool.h"
#include "common/WALLogger.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/GradusHot2PLColdOcc/GradusHot2PLColdOccRWKey.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <utility>
namespace star {

enum class GradusHot2PLColdOccAbortSource : uint8_t {
    NONE = 0,

    LOCK_HOTSET_READ,
    LOCK_HOTSET_WRITE,
    LOCK_HOTSET_INSERT,
    LOCK_COMMIT_LOCAL,
    LOCK_COMMIT_REMOTE,
    LOCK_WRITE_RESPONSE,
    LOCK_DELETE_RESPONSE,
    LOCK_INVALIDATE_RESPONSE,
    LOCK_ACQUIRE_WRITE_LOCKS_OWNERSHIP,
    LOCK_ACQUIRE_WRITE_LOCKS_UNKNOWN,
    LOCK_UNKNOWN,

    READ_VALIDATION,
    INSERT,
    DELETE,
    OWNERSHIP,
};

class GradusHot2PLColdOccTransaction {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    GradusHot2PLColdOccTransaction(std::size_t coordinator_id, std::size_t partition_id, Partitioner& partitioner,
                      std::size_t ith_replica)
        : coordinator_id(coordinator_id), partition_id(partition_id), partitioner(partitioner),
          startTime(std::chrono::steady_clock::now()), ith_replica(ith_replica) {}

    virtual ~GradusHot2PLColdOccTransaction() { release_value_buffers(); }

    void set_logger(WALLogger* logger) { this->logger = logger; }

    virtual size_t get_txn_type() = 0;

    WALLogger* get_logger() { return this->logger; }

    virtual void record_commit_acquire_lock_time(uint64_t us) { commit_acquire_lock_time_us += us; }

    virtual size_t get_commit_acquire_lock_time() { return commit_acquire_lock_time_us; }

    virtual void record_read_validation_time(uint64_t us) { read_validation_time_us += us; }

    virtual size_t get_read_validation_time() { return read_validation_time_us; }

    virtual void record_insert_prepare_time(uint64_t us) { insert_prepare_time_us += us; }

    virtual size_t get_insert_prepare_time() { return insert_prepare_time_us; }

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

    virtual void record_local_process_time(uint64_t us) { local_process_time_us += us; }

    virtual size_t get_local_process_time() { return local_process_time_us; }

    virtual void record_allocate_value_buffer_time(uint64_t ns) { allocate_value_buffer_time_ns += ns; }

    virtual size_t get_allocate_value_buffer_time_ns() { return allocate_value_buffer_time_ns; }

    virtual void record_commit_work_time(uint64_t us) { commit_work_time_us += us; }

    virtual size_t get_commit_work_time() { return commit_work_time_us; }

    virtual void record_commit_write_back_time(uint64_t ns) { commit_write_back_time_ns += ns; }

    virtual size_t get_commit_write_back_time() { return commit_write_back_time_ns / 1000; }

    virtual size_t get_commit_write_back_time_ns() { return commit_write_back_time_ns; }

    virtual void record_commit_unlock_time(uint64_t ns) { commit_unlock_time_ns += ns; }

    virtual size_t get_commit_unlock_time() { return commit_unlock_time_ns / 1000; }

    virtual size_t get_commit_unlock_time_ns() { return commit_unlock_time_ns; }

    virtual void set_stall_time(uint64_t us) { stall_time_us = us; }

    virtual size_t get_stall_time() { return stall_time_us; }

    virtual void record_handle_request_time(uint64_t us) { handle_request_time_us += us; }

    virtual size_t get_handle_request_time() { return handle_request_time_us; }

    virtual void deserialize_lock_status(Decoder& dec) {}

    virtual void serialize_lock_status(Encoder& enc) {}

    virtual int32_t get_partition_count() = 0;

    virtual int32_t get_partition(int i) = 0;

    virtual int32_t get_partition_granule_count(int i) = 0;

    virtual int32_t get_granule(int partition_id, int j) = 0;

    virtual bool is_single_partition() = 0;

    virtual const std::string serialize(std::size_t ith_replica = 0) = 0;

    // virtual ITable *getTable(size_t tableId, size_t partitionId) { return get_table(tableId,
    // partitionId); }

    void set_value_buffer_pool(ValueBufferPool* pool) {
        CHECK(pool != nullptr);
        release_value_buffers();
        value_buffer_pool = pool;
    }

    void reset() {
        release_value_buffers();
        pendingResponses = 0;
        network_size = 0;
        abort_source = GradusHot2PLColdOccAbortSource::NONE;
        local_validated = false;
        si_in_serializable = false;
        distributed_transaction = false;
        execution_phase = true;
        n_abort += 1;
        operation.clear();
        readSet.clear();
        writeSet.clear();
        scanSet.clear();
        insertSet.clear();
        deleteSet.clear();
        commit_acquire_lock_time_us = 0;
        read_validation_time_us = 0;
        insert_prepare_time_us = 0;
        commit_unlock_time_ns = 0;
        commit_work_time_us = 0;
        commit_write_back_time_ns = 0;
        remote_work_time_us = 0;
        commit_prepare_time_us = 0;
        commit_persistence_time_us = 0;
        commit_replication_time_us = 0;
        local_work_time_us = 0;
        local_process_time_us = 0;
        stall_time_us = 0;
        handle_request_time_us = 0;
        allocate_value_buffer_time_ns = 0;
    }

    virtual void reset_query() = 0;

    virtual TransactionResult execute(std::size_t worker_id) = 0;

    void set_abort_source(GradusHot2PLColdOccAbortSource source) {
        if (abort_source == GradusHot2PLColdOccAbortSource::NONE) {
            abort_source = source;
        }
    }

    void clear_abort_source() { abort_source = GradusHot2PLColdOccAbortSource::NONE; }

    GradusHot2PLColdOccAbortSource get_abort_source() const { return abort_source; }

    bool has_abort_source() const { return abort_source != GradusHot2PLColdOccAbortSource::NONE; }

    bool is_abort_lock() const {
        switch (abort_source) {
        case GradusHot2PLColdOccAbortSource::LOCK_HOTSET_READ:
        case GradusHot2PLColdOccAbortSource::LOCK_HOTSET_WRITE:
        case GradusHot2PLColdOccAbortSource::LOCK_HOTSET_INSERT:
        case GradusHot2PLColdOccAbortSource::LOCK_COMMIT_LOCAL:
        case GradusHot2PLColdOccAbortSource::LOCK_COMMIT_REMOTE:
        case GradusHot2PLColdOccAbortSource::LOCK_WRITE_RESPONSE:
        case GradusHot2PLColdOccAbortSource::LOCK_DELETE_RESPONSE:
        case GradusHot2PLColdOccAbortSource::LOCK_INVALIDATE_RESPONSE:
        case GradusHot2PLColdOccAbortSource::LOCK_ACQUIRE_WRITE_LOCKS_OWNERSHIP:
        case GradusHot2PLColdOccAbortSource::LOCK_ACQUIRE_WRITE_LOCKS_UNKNOWN:
        case GradusHot2PLColdOccAbortSource::LOCK_UNKNOWN:
            return true;
        default:
            return false;
        }
    }

    bool is_abort_read_validation() const { return abort_source == GradusHot2PLColdOccAbortSource::READ_VALIDATION; }

    bool is_abort_insert() const { return abort_source == GradusHot2PLColdOccAbortSource::INSERT; }

    bool is_abort_delete() const { return abort_source == GradusHot2PLColdOccAbortSource::DELETE; }

    bool is_abort_ownership() const { return abort_source == GradusHot2PLColdOccAbortSource::OWNERSHIP; }

    template <class KeyType, class ValueType>
    void search_local_index(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType& value,
                            bool readonly, std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey readKey;
        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value(&value);

        readKey.set_local_index_read_bit();
        readKey.set_read_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_local_index(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType*& value,
                            bool readonly, std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey readKey;
        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        readKey.set_local_index_read_bit();
        readKey.set_read_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_read(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType& value,
                         std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value(&value);

        readKey.set_read_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_read(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType*& value,
                         std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey readKey;

        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        readKey.set_read_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_update(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType& value,
                           std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey readKey;
        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value(&value);

        readKey.set_read_request_bit();
        readKey.set_write_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void search_for_update(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType*& value,
                           std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey readKey;
        readKey.set_table_id(table_id);
        readKey.set_partition_id(partition_id);

        readKey.set_key(&key);
        readKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        readKey.set_read_request_bit();
        readKey.set_write_request_bit();

        add_to_read_set(readKey);
    }

    template <class KeyType, class ValueType>
    void update(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType& value,
                std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey writeKey;

        writeKey.set_table_id(table_id);
        writeKey.set_partition_id(partition_id);

        writeKey.set_key(&key);
        writeKey.set_value(&value);

        auto read_set_pos = get_read_key_pos(writeKey);
        CHECK(read_set_pos != -1);
        writeKey.set_read_set_pos(read_set_pos);

        add_to_write_set(writeKey);
    }

    template <class KeyType, class ValueType>
    void update(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType* value,
                std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey writeKey;

        writeKey.set_table_id(table_id);
        writeKey.set_partition_id(partition_id);

        writeKey.set_key(&key);
        writeKey.set_value(value);

        auto read_set_pos = get_read_key_pos(writeKey);
        CHECK(read_set_pos != -1);
        writeKey.set_read_set_pos(read_set_pos);

        add_to_write_set(writeKey);
    }

    template <class KeyType>
    void scan_for_read(std::size_t table_id, std::size_t partition_id, const KeyType& min_key, const KeyType& max_key,
                       uint64_t limit, void* results, std::size_t granule_id = 0) {

        GradusHot2PLColdOccRWKey scanKey;
        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_read_request_bit();
        scanKey.set_scan_args(&min_key, &max_key, limit, results);

        add_to_scan_set(scanKey);
    }

    template <class KeyType>
    void scan_for_update(std::size_t table_id, std::size_t partition_id, const KeyType& min_key, const KeyType& max_key,
                         uint64_t limit, void* results, std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_write_request_bit();
        scanKey.set_scan_args(&min_key, &max_key, limit, results);

        add_to_scan_set(scanKey);
    }

    template <class KeyType>
    void scan_for_insert(std::size_t table_id, std::size_t partition_id, const KeyType& min_key, const KeyType& max_key,
                         uint64_t limit, void* results, std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_write_request_bit();
        scanKey.set_scan_args(&min_key, &max_key, limit, results);

        add_to_scan_set(scanKey);
    }

    template <class KeyType>
    void scan_for_delete(std::size_t table_id, std::size_t partition_id, const KeyType& min_key, const KeyType& max_key,
                         uint64_t limit, void* results, std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey scanKey;

        scanKey.set_table_id(table_id);
        scanKey.set_partition_id(partition_id);

        scanKey.set_delete_request_bit();
        scanKey.set_scan_args(&min_key, &max_key, limit, results);

        add_to_scan_set(scanKey);
    }

    template <class KeyType, class ValueType>
    void insert_row(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType& value,
                    std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey insertKey;

        insertKey.set_table_id(table_id);
        insertKey.set_partition_id(partition_id);

        insertKey.set_key(&key);
        insertKey.set_value(&value);

        add_to_insert_set(insertKey);
    }

    template <class KeyType, class ValueType>
    void insert_row(std::size_t table_id, std::size_t partition_id, const KeyType& key, ValueType*& value,
                    std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey insertKey;

        insertKey.set_table_id(table_id);
        insertKey.set_partition_id(partition_id);

        insertKey.set_key(&key);
        insertKey.set_value_slot(reinterpret_cast<void**>(&value));
        value = nullptr;

        add_to_insert_set(insertKey);
    }

    template <class KeyType>
    void delete_row(std::size_t table_id, std::size_t partition_id, const KeyType& key, std::size_t granule_id = 0) {
        GradusHot2PLColdOccRWKey deleteKey;

        deleteKey.set_table_id(table_id);
        deleteKey.set_partition_id(partition_id);

        deleteKey.set_key(&key);
        deleteKey.set_delete_request_bit();

        auto read_set_pos = get_read_key_pos(deleteKey);
        CHECK(read_set_pos != -1);
        deleteKey.set_read_set_pos(read_set_pos);

        add_to_delete_set(deleteKey);
    }

    void process_net_request() {
        if (pendingResponses > 0) {
            DLOG(INFO) << "Processing network requests for transaction " << transaction_id
                       << " with pending responses: " << pendingResponses;
            ScopedTimer t_remote_work([&, this](uint64_t us) { this->record_remote_work_time(us); });
            message_flusher();
            while (pendingResponses > 0) {
                remote_request_handler(0);
            }
            DLOG(INFO) << "Finished processing network requests for transaction " << transaction_id;
        }
    }

    bool process_requests(std::size_t worker_id, bool last_call_in_transaction = true) {
        bool ret = false;
        ScopedTimer t_local_process([&, this](uint64_t us) { this->record_local_process_time(us); });

        DLOG(INFO) << "Processing read requests for transaction " << transaction_id;
        // processing read requests
        for (int i = int(readSet.size()) - 1; i >= 0; i--) {
            if (readSet[i].get_processed() == true) {
                break;
            }

            DLOG(INFO) << "Processing read request for table_id: " << readSet[i].get_table_id()
                       << ", partition_id: " << readSet[i].get_partition_id() << ", key_offset: " << i;

            const GradusHot2PLColdOccRWKey& readKey = readSet[i];
            if (readSet[i].get_value_slot() != nullptr) {
                readSet[i].bind_value(allocate_value_buffer(readKey.get_table_id(), readKey.get_partition_id()));
            }
            bool success = readRequestHandler(readKey.get_table_id(), readKey.get_partition_id(), i, readKey.get_key(),
                                              readKey.get_value());

            DLOG(INFO) << "Finished processing read request for table_id: " << readKey.get_table_id()
                       << ", partition_id: " << readKey.get_partition_id() << ", key_offset: " << i
                       << ", success: " << success;
            if (success == false) {
                t_local_process.end();
                process_net_request();
                return true;
            }
            readSet[i].set_processed();
        }
        CHECK(readSet.size() < 10240) << readSet.size();

        DLOG(INFO) << "Processing scan requests for transaction " << transaction_id;
        // processing scan requests
        for (int i = int(scanSet.size()) - 1; i >= 0; i--) {
            if (scanSet[i].get_processed() == true) {
                break;
            }

            const GradusHot2PLColdOccRWKey& scanKey = scanSet[i];
            bool success =
                scanRequestHandler(scanKey.get_table_id(), scanKey.get_partition_id(), i, scanKey.get_scan_min_key(),
                                   scanKey.get_scan_max_key(), scanKey.get_scan_limit(), scanKey.get_scan_res_vec());
            if (success == false) {
                t_local_process.end();
                process_net_request();
                return true;
            }
            scanSet[i].set_processed();
        }

        DLOG(INFO) << "Processing insert requests for transaction " << transaction_id;
        // processing insert requests
        for (int i = int(insertSet.size()) - 1; i >= 0; i--) {
            if (insertSet[i].get_processed() == true) {
                break;
            }

            const GradusHot2PLColdOccRWKey& insertKey = insertSet[i];
            if (insertSet[i].get_value_slot() != nullptr) {
                insertSet[i].bind_value(allocate_value_buffer(insertKey.get_table_id(), insertKey.get_partition_id()));
            }
            bool success = insertRequestHandler(insertKey.get_table_id(), insertKey.get_partition_id(), i,
                                                insertKey.get_key(), insertKey.get_value());
            if (success == false) {
                this->set_abort_source(GradusHot2PLColdOccAbortSource::INSERT);
                t_local_process.end();
                process_net_request();
                return true;
            }
            insertSet[i].set_processed();
        }

        DLOG(INFO) << "Processing delete requests for transaction " << transaction_id;
        // processing delete requests
        for (int i = int(deleteSet.size()) - 1; i >= 0; i--) {
            if (deleteSet[i].get_processed() == true) {
                break;
            }

            const GradusHot2PLColdOccRWKey& deleteKey = deleteSet[i];
            bool success =
                deleteRequestHandler(deleteKey.get_table_id(), deleteKey.get_partition_id(), i, deleteKey.get_key());
            if (success == false) {
                this->set_abort_source(GradusHot2PLColdOccAbortSource::DELETE);
                t_local_process.end();
                process_net_request();
                return true;
            }
            deleteSet[i].set_processed();
        }

        t_local_process.end();
        process_net_request();
        if (this->has_abort_source()) {
            ret = true;
        }
        return ret;
    }

    int get_read_key_pos(const GradusHot2PLColdOccRWKey& key) {
        auto table_id = key.get_table_id();
        auto partition_id = key.get_partition_id();
        for (auto i = 0u; i < readSet.size(); i++) {
            auto& read_key = readSet[i];
            auto read_table_id = read_key.get_table_id();
            auto read_partition_id = read_key.get_partition_id();
            if ((table_id == read_table_id) && (partition_id == read_partition_id)
                && get_table(table_id, partition_id)->compare_key(read_key.get_key(), key.get_key()) == 0) {
                return i;
            }
        }
        return -1;
    }

    std::size_t add_to_read_set(const GradusHot2PLColdOccRWKey& key) {
        readSet.push_back(key);
        return readSet.size() - 1;
    }

    std::size_t add_to_write_set(const GradusHot2PLColdOccRWKey& key) {
        writeSet.push_back(key);
        return writeSet.size() - 1;
    }

    std::size_t add_to_scan_set(const GradusHot2PLColdOccRWKey& key) {
        scanSet.push_back(key);
        return scanSet.size() - 1;
    }

    std::size_t add_to_insert_set(const GradusHot2PLColdOccRWKey& key) {
        insertSet.push_back(key);
        return insertSet.size() - 1;
    }

    std::size_t add_to_delete_set(const GradusHot2PLColdOccRWKey& key) {
        deleteSet.push_back(key);
        return deleteSet.size() - 1;
    }

    void* allocate_value_buffer(std::size_t table_id, std::size_t partition_id) {
        ScopedTimerNs timer([&, this](uint64_t ns) { this->record_allocate_value_buffer_time(ns); });
        auto* table = get_table(table_id, partition_id);
        CHECK(table != nullptr);
        const auto value_size = table->value_size();
        auto* value = value_buffer_pool->allocate(value_size);
        allocated_value_buffers.emplace_back(value_size, value);
        return value;
    }

    void release_value_buffers() {
        if (value_buffer_pool == nullptr) {
            allocated_value_buffers.clear();
            return;
        }
        for (auto& buffer : allocated_value_buffers) {
            value_buffer_pool->release(buffer.first, buffer.second);
        }
        allocated_value_buffers.clear();
    }

  public:
    size_t coordinator_id, partition_id;
    uint64_t transaction_id;
    Partitioner& partitioner;
    std::size_t pendingResponses{0};
    GradusHot2PLColdOccAbortSource abort_source{GradusHot2PLColdOccAbortSource::NONE};
    bool local_validated{false};
    bool distributed_transaction{false};

    std::vector<GradusHot2PLColdOccRWKey> readSet, writeSet, scanSet, insertSet, deleteSet;
    ValueBufferPool* value_buffer_pool{&ValueBufferPool::local()};
    std::vector<std::pair<std::size_t, void*>> allocated_value_buffers;
    uint64_t commit_tid{0};

    WALLogger* logger = nullptr;

    std::function<bool(std::size_t table_id, std::size_t partition_id, uint32_t key_offset, const void* key,
                       void* value)>
        readRequestHandler;
    std::function<bool(std::size_t, std::size_t table_id, uint32_t partition_id, const void* min_key,
                       const void* max_key, uint64_t key_offset, void* results)>
        scanRequestHandler;
    std::function<bool(std::size_t table_id, std::size_t partition_id, uint32_t key_offset, const void* key,
                       void* value)>
        insertRequestHandler;
    std::function<bool(std::size_t table_id, std::size_t partition_id, uint32_t key_offset, const void* key)>
        deleteRequestHandler;
    std::function<std::size_t(std::size_t)> remote_request_handler;

    std::function<ITable*(std::size_t table_id, std::size_t partition_id)> get_table;

    std::function<void()> message_flusher;

    std::function<void(void*, std::size_t, CXLCCType)> retire_object;

    // The following variables are used for logging purposes and are not required by the protocol
    // itself.
    std::atomic<int32_t> network_size;
    std::chrono::steady_clock::time_point startTime;
    size_t commit_acquire_lock_time_us = 0;
    size_t read_validation_time_us = 0;
    size_t insert_prepare_time_us = 0;
    size_t commit_unlock_time_ns = 0;
    size_t commit_work_time_us = 0;
    size_t commit_write_back_time_ns = 0;
    size_t remote_work_time_us = 0;
    size_t commit_prepare_time_us = 0;
    size_t commit_persistence_time_us = 0;
    size_t commit_replication_time_us = 0;
    size_t local_work_time_us = 0;
    size_t local_process_time_us = 0;
    size_t stall_time_us = 0;
    size_t handle_request_time_us = 0;
    size_t allocate_value_buffer_time_ns = 0;
    size_t n_abort = 0;

    // Some of the following variables are used by other protocols in the project, while others I'm
    // not yet sure about their purpose. They are retained here for compatibility.

    size_t ith_replica;         // Seems only Lutos(H-store) uses this variable for specific optimization.
    Operation operation;        // Used to replicate the operation. May be used in Star.
    bool execution_phase{true}; // Used in other protocols.
    bool si_in_serializable{false};
    uint64_t txn_random_seed_start = 0;
    uint64_t straggler_wait_time = 0;
};

} // namespace star
