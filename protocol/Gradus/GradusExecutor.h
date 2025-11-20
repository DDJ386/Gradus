#pragma once

#include "core/Executor.h"
#include "protocol/Gradus/Gradus.h"
#include "protocol/Gradus/GradusHelper.h"

#include <glog/logging.h>
namespace star {

template <class Workload>
class GradusExecutor : public Executor<Workload, Gradus<typename Workload::DatabaseType>> {
  public:
    using base_type = Executor<Workload, Gradus<typename Workload::DatabaseType>>;

    using WorkloadType = Workload;
    using ProtocolType = Gradus<typename WorkloadType::DatabaseType>;
    using DatabaseType = typename WorkloadType::DatabaseType;
    using TransactionType = typename WorkloadType::TransactionType;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using MessageType = typename ProtocolType::MessageType;
    using MessageFactoryType = typename ProtocolType::MessageFactoryType;
    using MessageHandlerType = typename ProtocolType::MessageHandlerType;

    using StorageType = typename WorkloadType::StorageType;

    GradusExecutor(std::size_t coordinator_id,
                   std::size_t id,
                   DatabaseType& db,
                   const ContextType& context,
                   std::atomic<uint32_t>& worker_status,
                   std::atomic<uint32_t>& n_complete_workers,
                   std::atomic<uint32_t>& n_started_workers)
        : base_type(
            coordinator_id, id, db, context, worker_status, n_complete_workers, n_started_workers) {
    }

    void setupHandlers(TransactionType& txn) override {

        // txn.readRequestHandler = [this, &txn](std::size_t table_id, std::size_t partition_id,
        // uint32_t key_offset,
        //                                       const void *key, void *value, bool
        //                                       local_index_read, bool write_lock) -> bool {
        //     ITable *table = this->db.find_table(table_id, partition_id);
        //     auto value_size = table->value_size();
        //     bool local_read = false;
        //     bool ret = true;

        //     if (this->partitioner->has_master_partition(partition_id) ||
        //         (this->partitioner->is_partition_replicated_on(partition_id,
        //         this->coordinator_id) &&
        //          this->context.read_on_replica)) {
        //         local_read = true;
        //     }

        //     if (local_index_read || local_read) {
        //         // statistics
        //         this->n_local_access.fetch_add(1);

        //         // I am the owner of the data
        //         auto row = table->search(key);
        //         CHECK(std::get<0>(row) != nullptr && std::get<1>(row) != nullptr);
        //         bool success = true;

        //         std::pair<uint64_t, uint64_t> rwts;
        //         if (write_lock) {
        //             DCHECK(local_index_read == false);
        //             success = GradusHelper::write_lock(row, rwts, txn.transaction_id);
        //         }
        //         auto read_rwts = gradus_global_helper->read(row, value, value_size,
        //         this->n_local_cxl_access); txn.readSet[key_offset].set_wts(read_rwts.first);
        //         txn.readSet[key_offset].set_rts(read_rwts.second);
        //         if (write_lock) {
        //             DCHECK(local_index_read == false);
        //             if (success) {
        //                 DCHECK(rwts == read_rwts);
        //                 txn.readSet[key_offset].set_write_lock_bit();
        //             } else {
        //                 txn.abort_lock = true;
        //                 ret = false;
        //             }
        //         }
        //     } else {
        //         // statistics
        //         this->n_remote_access.fetch_add(1);

        //         // I am not the owner of the data
        //         char *migrated_row = gradus_global_helper->get_migrated_row(table_id,
        //         partition_id, key, true); if (migrated_row != nullptr) {
        //             // data is in the shared region
        //             bool success = true;

        //             std::pair<uint64_t, uint64_t> rwts;
        //             if (write_lock) {
        //                 DCHECK(local_index_read == false);
        //                 success = GradusHelper::remote_write_lock(migrated_row, rwts,
        //                 txn.transaction_id);
        //             }
        //             auto read_rwts = gradus_global_helper->remote_read(migrated_row, value,
        //             value_size); txn.readSet[key_offset].set_wts(read_rwts.first);
        //             txn.readSet[key_offset].set_rts(read_rwts.second);
        //             if (write_lock) {
        //                 DCHECK(local_index_read == false);
        //                 if (success) {
        //                     DCHECK(rwts == read_rwts);
        //                     txn.readSet[key_offset].set_write_lock_bit();
        //                 } else {
        //                     txn.abort_lock = true;
        //                     ret = false;
        //                 }
        //             }
        //             // mark it as reference counted so that we know if we need
        //             // to release it upon commit/abort
        //             txn.readSet[key_offset].set_reference_counted();
        //         } else {
        //             // statistics
        //             this->n_remote_access_with_req.fetch_add(1);

        //             // data is not in the shared region
        //             // ask the remote host to do the data migration
        //             auto coordinatorID = this->partitioner->master_coordinator(partition_id);
        //             txn.network_size += MessageFactoryType::new_data_migration_message(
        //                 *(this->messages[coordinatorID]), *table, key, txn.transaction_id,
        //                 key_offset);
        //             txn.pendingResponses++;
        //         }
        //         // multi-host transaction
        //         txn.distributed_transaction = true;

        //         if (migration_manager->when_to_move_out == MigrationManager::Reactive) {
        //             // update remote hosts involved
        //             auto coordinatorID = this->partitioner->master_coordinator(partition_id);
        //             txn.remote_hosts_involved.insert(coordinatorID);
        //         }
        //     }

        //     return ret;
        // };
    }
};

} // namespace star