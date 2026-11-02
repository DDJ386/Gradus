//
// Created by Xinjing Zhou Lu on 04/26/22.
//

#pragma once

#include "core/Executor.h"
#include "protocol/Sundial/Sundial.h"

#include <cstring>

namespace star {
template <class Workload>
class SundialExecutor : public Executor<Workload, Sundial<typename Workload::DatabaseType>>

{
  public:
    using base_type = Executor<Workload, Sundial<typename Workload::DatabaseType>>;

    using WorkloadType = Workload;
    using ProtocolType = Sundial<typename Workload::DatabaseType>;
    using DatabaseType = typename WorkloadType::DatabaseType;
    using TransactionType = typename WorkloadType::TransactionType;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using MessageType = typename ProtocolType::MessageType;
    using MessageFactoryType = typename ProtocolType::MessageFactoryType;
    using MessageHandlerType = typename ProtocolType::MessageHandlerType;

    using StorageType = typename WorkloadType::StorageType;

    SundialExecutor(std::size_t coordinator_id,
                    std::size_t id,
                    DatabaseType& db,
                    const ContextType& context,
                    std::atomic<uint32_t>& worker_status,
                    std::atomic<uint32_t>& n_complete_workers,
                    std::atomic<uint32_t>& n_started_workers)
        : base_type(
            coordinator_id, id, db, context, worker_status, n_complete_workers, n_started_workers) {
    }

    ~SundialExecutor() = default;

    void setupHandlers(TransactionType& txn) override {
        txn.readRequestHandler = [this, &txn](std::size_t table_id,
                                              std::size_t partition_id,
                                              uint32_t key_offset,
                                              const void* key,
                                              void* value,
                                              bool local_index_read,
                                              bool write_lock) -> bool {
            bool local_read = false;
            bool ret = true;

            if (this->partitioner->has_master_partition(partition_id)
                || (this->partitioner->is_partition_replicated_on(partition_id,
                                                                  this->coordinator_id)
                    && this->context.read_on_replica)) {
                local_read = true;
            }

            if (local_index_read || local_read) {
                ITable* table = this->db.find_table(table_id, partition_id);
                auto value_size = table->value_size();
                auto row = table->search(key);
                if (std::get<0>(row) == nullptr || std::get<1>(row) == nullptr) {
                    txn.abort_lock = true;
                    return false;
                }
                bool success = true;

                std::pair<uint64_t, uint64_t> rwts;
                if (write_lock) {
                    DCHECK(local_index_read == false);
                    success = SundialHelper::write_lock(row, rwts, txn.transaction_id);
                }
                auto read_rwts = SundialHelper::read(row, value, value_size);
                txn.readSet[key_offset].set_wts(read_rwts.first);
                txn.readSet[key_offset].set_rts(read_rwts.second);
                if (write_lock) {
                    DCHECK(local_index_read == false);
                    if (success) {
                        DCHECK(rwts == read_rwts);
                        txn.readSet[key_offset].set_write_lock_bit();
                    } else {
                        txn.abort_lock = true;
                        ret = false;
                    }
                }
            } else {
                ITable* table = this->db.find_table(table_id, partition_id);
                auto coordinatorID = this->partitioner->master_coordinator(partition_id);
                txn.network_size += MessageFactoryType::new_read_message(this->message_buffers,
                                                                         coordinatorID,
                                                                         this->message_buffers.worker_id(),
                                                                         *table,
                                                                         key,
                                                                         txn.transaction_id,
                                                                         write_lock,
                                                                         key_offset);
                txn.pendingResponses++;
                txn.distributed_transaction = true;
            }

            return ret;
        };

        txn.scanRequestHandler = [this, &txn](std::size_t table_id,
                                              std::size_t partition_id,
                                              uint32_t key_offset,
                                              const void* min_key,
                                              const void* max_key,
                                              uint64_t limit,
                                              void* results,
                                              void* results_meta) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);
            auto& scan_results = *reinterpret_cast<std::vector<RowRef>*>(results);
            auto& scan_result_meta = *reinterpret_cast<std::vector<void*>*>(results_meta);
            auto value_size = table->value_size();
            bool local_scan = false;

            if (this->partitioner->has_master_partition(partition_id)
                || (this->partitioner->is_partition_replicated_on(partition_id,
                                                                  this->coordinator_id)
                    && this->context.read_on_replica)) {
                local_scan = true;
            }

            if (local_scan) {
                auto local_scan_processor = [&](const void* key,
                                                void* meta_ptr,
                                                void* data_ptr,
                                                bool is_last_tuple) -> bool {
                    CHECK(key != nullptr);
                    CHECK(meta_ptr != nullptr);
                    CHECK(data_ptr != nullptr);

                    if (limit != 0 && scan_results.size() == limit) {
                        return true;
                    }

                    if (table->compare_key(key, max_key) > 0) {
                        return true;
                    }

                    if (table->compare_key(key, min_key) >= 0) {
                        if (scan_results.size() > 0) {
                            if (table->compare_key(key, scan_results[scan_results.size() - 1].key)
                                <= 0) {
                                return false;
                            }
                        }
                    } else {
                        return false;
                    }

                    if (!SundialHelper::is_tuple_valid(meta_ptr)) {
                        return false;
                    }

                    auto* value = txn.allocate_value_buffer(table_id, partition_id);
                    std::memcpy(value, data_ptr, value_size);
                    scan_results.emplace_back(key, table->key_size(), value);
                    scan_result_meta.push_back(meta_ptr);

                    // continue scan
                    return false;
                };

                table->scan(min_key, local_scan_processor);
            } else {
                CHECK(0); // right now we only support local scan
            }

            return true;
        };

        txn.insertRequestHandler = [this, &txn](std::size_t table_id,
                                                std::size_t partition_id,
                                                uint32_t key_offset,
                                                const void* key,
                                                void* value) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);
            auto value_size = table->value_size();
            bool local_insert = false;
            bool ret = true;

            if (this->partitioner->has_master_partition(partition_id)
                || (this->partitioner->is_partition_replicated_on(partition_id,
                                                                  this->coordinator_id)
                    && this->context.read_on_replica)) {
                local_insert = true;
            }

            if (local_insert) {
                bool success = table->insert(key, value, true);
                if (success == false) {
                    txn.abort_insert = true;
                    ret = false;
                }
            } else {
                CHECK(0); // right now we only support local insert
            }

            return ret;
        };

        txn.deleteRequestHandler = [this, &txn](std::size_t table_id,
                                                std::size_t partition_id,
                                                uint32_t key_offset,
                                                const void* key) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);
            auto value_size = table->value_size();
            bool local_delete = false;

            if (this->partitioner->has_master_partition(partition_id)
                || (this->partitioner->is_partition_replicated_on(partition_id,
                                                                  this->coordinator_id)
                    && this->context.read_on_replica)) {
                local_delete = true;
            }

            if (local_delete) {
                auto row = table->search(key);
                if (std::get<0>(row) == nullptr && std::get<1>(row) == nullptr) {
                    // someone else has deleted the row, so we abort
                    txn.abort_delete = true;
                    return false;
                }

                std::pair<uint64_t, uint64_t> rwts;
                bool success = SundialHelper::write_lock(row, rwts, txn.transaction_id);
                if (success) {
                    // do nothing
                } else {
                    txn.abort_delete = true;
                    return false;
                }
            } else {
                CHECK(0); // right now we only support local delete
            }

            return true;
        };

        txn.remote_request_handler = [this](std::size_t) { return this->process_request(); };
        txn.get_table = [this](std::size_t tableId, std::size_t partitionId) {
            return this->db.find_table(tableId, partitionId);
        };
        txn.set_logger(this->logger);
    };
};
} // namespace star
