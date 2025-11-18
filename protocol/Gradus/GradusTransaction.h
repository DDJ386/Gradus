#pragma once

#include "common/Operation.h"
#include "common/WALLogger.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/Gradus/GradusRWKey.h"

#include <chrono>
#include <cstdint>
#include <string>
namespace star {

class GradusTransaction {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    GradusTransaction(std::size_t coordinator_id,
                      std::size_t partition_id,
                      Partitioner& partitioner,
                      std::size_t ith_replica)
        : coordinator_id(coordinator_id), partition_id(partition_id),
          startTime(std::chrono::steady_clock::now()), partitioner(partitioner),
          ith_replica(ith_replica) {
        reset();
    }

    virtual ~GradusTransaction() = default;

    void set_logger(WALLogger* logger) { this->logger = logger; }

    WALLogger* get_logger() { return this->logger; }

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

    virtual void set_stall_time(uint64_t us) { stall_time_us = us; }

    virtual size_t get_stall_time() { return stall_time_us; }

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

    void reset() {}

    virtual void reset_query() = 0;

    virtual TransactionResult execute(std::size_t worker_id) = 0;

    template <class KeyType, class ValueType>
    void search_local_index(std::size_t table_id,
                            std::size_t partition_id,
                            const KeyType& key,
                            ValueType& value,
                            bool readonly,
                            std::size_t granule_id = 0) {}

    template <class KeyType, class ValueType>
    void search_for_read(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& key,
                         ValueType& value,
                         std::size_t granule_id = 0) {}

    template <class KeyType, class ValueType>
    void search_for_update(std::size_t table_id,
                           std::size_t partition_id,
                           const KeyType& key,
                           ValueType& value,
                           std::size_t granule_id = 0) {}

    template <class KeyType, class ValueType>
    void update(std::size_t table_id,
                std::size_t partition_id,
                const KeyType& key,
                ValueType& value,
                std::size_t granule_id = 0) {}

    template <class KeyType>
    void scan_for_read(std::size_t table_id,
                       std::size_t partition_id,
                       const KeyType& min_key,
                       const KeyType& max_key,
                       uint64_t limit,
                       void* results,
                       std::size_t granule_id = 0) {}

    template <class KeyType>
    void scan_for_update(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& min_key,
                         const KeyType& max_key,
                         uint64_t limit,
                         void* results,
                         std::size_t granule_id = 0) {}

    template <class KeyType>
    void scan_for_insert(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& min_key,
                         const KeyType& max_key,
                         uint64_t limit,
                         void* results,
                         std::size_t granule_id = 0) {}

    template <class KeyType>
    void scan_for_delete(std::size_t table_id,
                         std::size_t partition_id,
                         const KeyType& min_key,
                         const KeyType& max_key,
                         uint64_t limit,
                         void* results,
                         std::size_t granule_id = 0) {}

    template <class KeyType, class ValueType>
    void insert_row(std::size_t table_id,
                    std::size_t partition_id,
                    const KeyType& key,
                    ValueType& value,
                    std::size_t granule_id = 0) {}

    template <class KeyType>
    void delete_row(std::size_t table_id,
                    std::size_t partition_id,
                    const KeyType& key,
                    std::size_t granule_id = 0) {}

    bool process_requests(std::size_t worker_id, bool last_call_in_transaction = true) {
        return true;
    }

  public:
    size_t coordinator_id, partition_id, id;
    uint64_t transaction_id;
    uint64_t txn_random_seed_start = 0;
    uint64_t straggler_wait_time = 0;
    std::chrono::steady_clock::time_point startTime;
    std::atomic<int32_t> network_size;
    Partitioner& partitioner;
    size_t ith_replica;
    bool abort_lock, abort_read_validation, abort_insert, abort_delete, local_validated,
        si_in_serializable;
    bool distributed_transaction;
    bool execution_phase;
    Operation operation;

    std::function<std::size_t(std::size_t)> remote_request_handler;

  private:
    size_t commit_unlock_time_us = 0;
    size_t commit_work_time_us = 0;
    size_t commit_write_back_time_us = 0;
    size_t remote_work_time_us = 0;
    size_t local_work_time_us = 0;
    size_t stall_time_us = 0;

    size_t commit_prepare_time_us = 0;
    size_t commit_persistence_time_us = 0;
    size_t commit_replication_time_us = 0;

    WALLogger* logger = nullptr;
};

} // namespace star