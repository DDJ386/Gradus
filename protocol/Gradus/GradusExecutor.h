#pragma once

#include "benchmark/tpcc/Schema.h"
#include "common/CXLMemory.h"
#include "common/Time.h"
#include "core/Table.h"
#include "core/Worker.h"
#include "protocol/Gradus/Gradus.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/Gradus/GradusHot.h"
#include "protocol/Gradus/GradusMessage.h"
#include "protocol/Gradus/GradusMetadata.h"
#include "protocol/Gradus/GradusRWKey.h"

// profiler
#include <gperftools/profiler.h>

#include <glog/logging.h>

#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <tuple>
#include <vector>

namespace star {

template <class Workload> class GradusExecutor : public Worker {
  public:
    using WorkloadType = Workload;
    using ProtocolType = Gradus<typename WorkloadType::DatabaseType>;
    using DatabaseType = typename WorkloadType::DatabaseType;
    using TransactionType = typename WorkloadType::TransactionType;
    using StorageType = typename WorkloadType::StorageType;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using MessageType = typename ProtocolType::MessageType;
    using MessageFactoryType = typename ProtocolType::MessageFactoryType;
    using MessageHandlerType = typename ProtocolType::MessageHandlerType;

    GradusExecutor(std::size_t coordinator_id, std::size_t id, DatabaseType& db, const ContextType& context,
                   std::atomic<uint32_t>& worker_status, std::atomic<uint32_t>& n_complete_workers,
                   std::atomic<uint32_t>& n_started_workers)
        : Worker(coordinator_id, id), db(db), context(context), worker_status(worker_status),
          n_complete_workers(n_complete_workers), n_started_workers(n_started_workers),
          partitioner(
              PartitionerFactory::create_partitioner(context.partitioner, coordinator_id, context.coordinator_num)),
          random(reinterpret_cast<uint64_t>(this)), protocol(db, context, *partitioner),
          workload(coordinator_id, db, random, *partitioner) {
        for (auto i = 0u; i < context.coordinator_num; i++) {
            messages.emplace_back(std::make_unique<Message>());
            init_message(messages[i].get(), i);
        }

        messageHandlers = MessageHandlerType::get_message_handlers();
        message_stats.resize(messageHandlers.size(), 0);
        message_sizes.resize(messageHandlers.size(), 0);

        if (context.log_path != "" && context.wal_group_commit_time != 0) {
            logger = context.slave_loggers[id];
        } else {
            logger = context.master_logger;
        }
    }

    void setupHandlers(TransactionType& txn) {
        txn.readRequestHandler = [this, &txn](std::size_t table_id, std::size_t partition_id, uint32_t key_offset,
                                              const void* key, void* value) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);
            auto value_size = table->value_size();
            const bool local_index_read = txn.readSet[key_offset].get_local_index_read_bit();

            DLOG(INFO) << "Handling read request for table_id: " << table_id << ", partition_id: " << partition_id
                       << " for transaction " << txn.transaction_id << ", key: " << table->get_plain_key(key)
                       << ", key ptr: " << key;

            bool hotset_handled = false;
            if (try_read_hotset_row(txn, key_offset, table, key, value, value_size, hotset_handled)) {
                return true;
            }
            if (hotset_handled) {
                return false;
            }

            auto row = table->search(key);
            auto [meta, data] = row;

            if (local_index_read || this->partitioner->has_master_partition(partition_id)) {
                return read_local_row(txn, key_offset, table, key, meta, data, value, value_size);
            } else {
                return read_remote_row(txn, key_offset, table, key, meta, data, value, value_size);
            }
            // If it’s none of the above, then something must be wrong.
            DCHECK(false) << "Should never reach here.";
            return false;
        };

        txn.scanRequestHandler = [this, &txn](std::size_t table_id, std::size_t partition_id, uint32_t key_offset,
                                              const void* min_key, const void* max_key, uint64_t limit,
                                              void* results) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);
            auto& scan_results = *static_cast<std::vector<Row>*>(results);
            auto key_size = table->key_size();
            auto value_size = table->value_size();
            bool local_scan = false;

            DLOG(INFO) << "Handling scan request for table_id: " << table_id << ", partition_id: " << partition_id
                       << " for transaction " << txn.transaction_id << ", min_key: " << table->get_plain_key(min_key);

            CHECK(scan_results.empty());
            struct ScanResult {
                uint64_t offset;
                const void* key;
                void* meta;
                const void* data;
                void* value;

                ScanResult(uint64_t offset, const void* key, void* meta, const void* data, void* value)
                    : offset(offset), key(key), meta(meta), data(data), value(value) {}
            };

            if (this->partitioner->has_master_partition(partition_id)) {
                std::vector<ScanResult> local_scan_results;
                auto local_scan_processor = [&](const void* key, void* meta, void* data, bool is_last_tuple) -> bool {
                    CHECK(key != nullptr);
                    CHECK(meta != nullptr);
                    CHECK(data != nullptr);

                    if (limit != 0 && scan_results.size() == limit) {
                        return true;
                    }

                    if (table->compare_key(key, max_key) > 0) {
                        return true;
                    }

                    if (table->compare_key(key, min_key) < 0) {
                        return false;
                    }

                    if (scan_results.size() > 0 && table->compare_key(key, scan_results.back().key) <= 0) {
                        return false;
                    }

                    auto& lmeta = *static_cast<GradusMetadataLocal*>(meta);
                    if (!lmeta.is_valid()) {
                        return false;
                    }

                    // Here we just prepare the space to contain the scan results,
                    // and insert a new item in readSet for each scan result.
                    scan_results.emplace_back(key, key_size, nullptr, value_size);
                    GradusRWKey readKey;
                    readKey.set_table_id(table_id);
                    readKey.set_partition_id(partition_id);
                    const auto& scan_result = scan_results.back();
                    // Just like normal reads, the lifetime of the space in scan result is as long as Storage,
                    // so we can read the data into the scan result directly without worrying about the dangling
                    // pointer.
                    CHECK(scan_result.key != nullptr && scan_result.value != nullptr);
                    readKey.set_key(scan_result.key);
                    readKey.set_value(scan_result.value);

                    if (txn.scanSet[key_offset].get_write_request_bit()) {
                        readKey.set_write_request_bit();
                    }
                    if (txn.scanSet[key_offset].get_delete_request_bit()) {
                        readKey.set_delete_request_bit();
                    }

                    auto offset = txn.add_to_read_set(readKey);

                    local_scan_results.emplace_back(offset, scan_result.key, meta, data, scan_result.value);

                    // Hint: To avoid phantom reads, you can add specific information to the scan operation here.

                    DLOG(INFO) << "Scan processor for table_id: " << table_id << ", partition_id: " << partition_id
                               << " for transaction " << txn.transaction_id << ", key: " << table->get_plain_key(key)
                               << ", is_last_tuple: " << is_last_tuple
                               << ", current read set size: " << txn.readSet.size() << ", key ptr: " << scan_result.key;
                    // continue scan
                    return false;
                };

                table->scan(min_key, local_scan_processor);
                for (auto [offset, key, meta, data, value] : local_scan_results) {
                    bool hotset_handled = false;
                    bool read_success = try_read_hotset_row(txn, offset, table, key, value, value_size, hotset_handled);
                    if (!read_success && !hotset_handled) {
                        read_success = read_local_row(txn, offset, table, key, meta, data, value, value_size);
                    }
                    if (read_success == false) {
                        return false;
                    }
                    txn.readSet[offset].set_processed();
                }

                DLOG(INFO) << "Finish local scan for table_id: " << table_id << ", partition_id: " << partition_id
                           << " for transaction " << txn.transaction_id
                           << ", min_key: " << table->get_plain_key(min_key) << " find " << scan_results.size()
                           << " results. read set size: " << txn.readSet.size();

                return true;
            } else {
                DLOG(INFO) << "Sending scan request to coordinator node for table_id: " << table_id
                           << ", partition_id: " << partition_id << ", txn_id: " << txn.transaction_id
                           << ", min_key: " << table->get_plain_key(min_key);
                txn.pendingResponses++;
                DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                           << ", pendingResponses: " << txn.pendingResponses;
                auto coordinatorID = this->partitioner->master_coordinator(partition_id);
                txn.network_size += MessageFactoryType::new_scan_request_message(
                    *(this->messages[coordinatorID]), *table, min_key, max_key, limit, key_offset);
                return true;
            }
            DCHECK(false) << "Should never reach here.";
            return false;
        };

        txn.insertRequestHandler = [this, &txn](std::size_t table_id, std::size_t partition_id, uint32_t key_offset,
                                                const void* key, void* value) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);

            DLOG(INFO) << "Handling insert request for table_id: " << table_id << ", partition_id: " << partition_id
                       << " for transaction " << txn.transaction_id << ", key: " << table->get_plain_key(key);

            if (!try_lock_hotset_for_insert(txn, key_offset, table, key)) {
                return false;
            }

            bool local_insert = [this, partition_id]() {
                return this->partitioner->has_master_partition(partition_id);
            }();

            if (local_insert) {
                // Insert is defered until commit time
                return true;
            } else {
                // Remote insert is defered until validate.
                return true;
            }

            DCHECK(false) << "Should never reach here.";
            return false;
        };

        txn.deleteRequestHandler = [this, &txn](std::size_t table_id, std::size_t partition_id, uint32_t key_offset,
                                                const void* key) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);

            DLOG(INFO) << "Handling delete request for table_id: " << table_id << ", partition_id: " << partition_id
                       << " for transaction " << txn.transaction_id << ", key: " << table->get_plain_key(key)
                       << ", key ptr: " << key;

            bool local_delete = [this, partition_id]() {
                return this->partitioner->has_master_partition(partition_id);
            }();

            if (local_delete) {
                // Delete is defered until commit time
                return true;
            } else {
                // Remote delete is handled in commit after ownership is acquired.
                return true;
            }

            DCHECK(false) << "Should never reach here.";
            return false;
        };
        txn.remote_request_handler = [this](std::size_t) { return this->process_request(); };
        txn.message_flusher = [this]() { this->flush_messages(); };
        txn.get_table = [this](std::size_t tableId, std::size_t partitionId) {
            return this->db.find_table(tableId, partitionId);
        };
        txn.retire_object = [this](void* ptr, std::size_t size, CXLCCType cc_type) {
            this->context.global_ebr_meta->add_retired_object(ptr, size, cc_type);
        };
        txn.set_logger(this->logger);
    }

    bool try_read_hotset_row(TransactionType& txn, std::size_t key_offset, ITable* table, const void* key, void* value,
                             std::size_t value_size, bool& handled) {
        handled = false;
        const bool local_index_read = txn.readSet[key_offset].get_local_index_read_bit();
        if (local_index_read || context.gradus_hot_runtime == nullptr) {
            return false;
        }
        auto* hotset = context.gradus_hot_runtime->hotset();
        if (hotset == nullptr) {
            return false;
        }

        GradusHotKey hot_key(key, table->key_size(), table->tableID());
        auto* hot_entry = hotset->find(hot_key);
        if (hot_entry == nullptr) {
            return false;
        }
        handled = true;

        auto& read_key = txn.readSet[key_offset];
        auto& hot_meta = hot_entry->metadata;
        const bool needs_write_lock = read_key.get_write_request_bit() || read_key.get_delete_request_bit();

        if (needs_write_lock) {
            if (!hot_meta.try_lock()) {
                txn.set_abort_source(GradusAbortSource::LOCK_HOTSET_WRITE);
                return false;
            }
            if (!hot_meta.is_valid() || hot_entry->cxl_value_offset == 0) {
                hot_meta.unlock();
                txn.set_abort_source(GradusAbortSource::READ_VALIDATION);
                return false;
            }
            auto* data = cxl_offset_to_pointer(hot_entry->cxl_value_offset);
            if (!hot_meta.has_ownership(this->coordinator_id)) {
                GradusHelper::clflush(data, value_size);
            }
            hot_meta.clear_ownership();
            std::memcpy(value, data, value_size);
            read_key.set_hot_entry(hot_entry);
            read_key.set_hot_lock_mode(GradusRWKey::HotLockMode::WRITE);
            read_key.set_read_request_bit();
            return true;
        }

        if (!hot_meta.try_lock_shared()) {
            txn.set_abort_source(GradusAbortSource::LOCK_HOTSET_READ);
            return false;
        }
        if (!hot_meta.is_valid() || hot_entry->cxl_value_offset == 0) {
            hot_meta.unlock_shared();
            txn.set_abort_source(GradusAbortSource::READ_VALIDATION);
            return false;
        }
        auto* data = cxl_offset_to_pointer(hot_entry->cxl_value_offset);
        if (!hot_meta.has_ownership(this->coordinator_id)) {
            GradusHelper::clflush(data, value_size);
            hot_meta.set_ownership(this->coordinator_id);
        }
        std::memcpy(value, data, value_size);
        read_key.set_hot_entry(hot_entry);
        read_key.set_hot_lock_mode(GradusRWKey::HotLockMode::READ);
        read_key.set_read_request_bit();
        return true;
    }

    bool try_lock_hotset_for_insert(TransactionType& txn, std::size_t key_offset, ITable* table, const void* key) {
        if (context.gradus_hot_runtime == nullptr) {
            return true;
        }
        auto* hotset = context.gradus_hot_runtime->hotset();
        if (hotset == nullptr) {
            return true;
        }

        GradusHotKey hot_key(key, table->key_size(), table->tableID());
        auto* hot_entry = hotset->find(hot_key);
        if (hot_entry == nullptr) {
            return true;
        }

        auto& hot_meta = hot_entry->metadata;
        if (!hot_meta.try_lock()) {
            txn.set_abort_source(GradusAbortSource::LOCK_HOTSET_INSERT);
            return false;
        }
        if (hot_meta.is_valid()) {
            hot_meta.unlock();
            txn.set_abort_source(GradusAbortSource::INSERT);
            return false;
        }

        auto& insert_key = txn.insertSet[key_offset];
        insert_key.set_hot_entry(hot_entry);
        insert_key.set_hot_lock_mode(GradusRWKey::HotLockMode::WRITE);
        return true;
    }

    bool read_local_row(TransactionType& txn, std::size_t key_offset, ITable* table, const void* key, void* meta,
                        const void* src, void* dest, std::size_t size) {
        auto& read_key = txn.readSet[key_offset];
        // local_index_read indicates whether this index is read only, this name is a bit misleading but we keep
        // it for now to avoid changing too much code.

        // If this node is the primary node
        if (meta == nullptr || src == nullptr) {
            // The record has been deleted by other transaction, so we return false to indicate the read
            // failure.
            txn.set_abort_source(GradusAbortSource::READ_VALIDATION);
            return false;
        }
        auto& lmeta = *static_cast<GradusMetadataLocal*>(meta);

        std::unique_lock lg(lmeta);
        while (lmeta.is_row_locked()) {
            lg.unlock();
            process_request();
            lg.lock();
        }
        if (!lmeta.is_valid()) {
            txn.set_abort_source(GradusAbortSource::READ_VALIDATION);
            return false;
        }

        if (lmeta.get_pending() != 0) {
            txn.set_abort_source(GradusAbortSource::OWNERSHIP);
            return false;
        }
        if (lmeta.has_ownership(this->coordinator_id) || lmeta.is_shared()) {
            if (!lmeta.has_ownership(this->coordinator_id)) {
                lmeta.set_ownership(this->coordinator_id);
            }

            // If this node has the read(or higher) ownership, read it locally
            auto tid = GradusHelper::read(lmeta, dest, src, size);
            txn.readSet[key_offset].set_meta(meta);
            txn.readSet[key_offset].set_tid(tid);

            return true;
        } else {
            if (!lmeta.is_valid()) {
                txn.set_abort_source(GradusAbortSource::READ_VALIDATION);
                return false;
            }

            if (lmeta.get_pending() != 0) {
                txn.set_abort_source(GradusAbortSource::OWNERSHIP);
                return false;
            }
            // Otherwise, we need to send a invalidate request to the owner node
            CHECK(lmeta.is_exclusive());
            txn.pendingResponses++;
            DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                       << ", pendingResponses: " << txn.pendingResponses;
            std::size_t coordinatorID;
            coordinatorID = lmeta.get_owner();

            lmeta.set_pending(1);
            Message& requesetMessage = *(messages[coordinatorID]);
            txn.network_size += MessageFactoryType::new_invalidate_request_message(
                requesetMessage, *table, key, RequestType::READ, &lmeta, this->coordinator_id, key_offset);

            txn.distributed_transaction = true;
            return true;
        }
    }

    bool read_remote_row(TransactionType& txn, std::size_t key_offset, ITable* table, const void* key, void* meta,
                         const void* src, void* dest, std::size_t size) {
        auto table_id = table->tableID();
        auto partition_id = table->partitionID();

        if (meta != nullptr && src != nullptr) {
            // If this node is not the primary node, check
            // whether this node has the ownership
            auto& rmeta = *static_cast<GradusMetadataRemote*>(meta);

            std::shared_lock lg(rmeta);
            while (rmeta.is_row_locked()) {
                lg.unlock();
                process_request();
                lg.lock();
            }

            if (!rmeta.is_valid()) {
                txn.set_abort_source(GradusAbortSource::READ_VALIDATION);
                return false;
            }

            if (rmeta.get_ownership() >= GradusMetadataRemote::Ownership::SHARED) {
                // if we have the ownership, and the ownership is at
                // least SHARED, then read it locally
                auto tid = GradusHelper::read(rmeta, dest, src, size);
                txn.readSet[key_offset].set_meta(meta);
                txn.readSet[key_offset].set_tid(tid);
                return true;
            } else {
                // If do not have the ownership, then send a read request to the primary node
                auto coordinatorID = this->partitioner->master_coordinator(partition_id);
                txn.network_size += MessageFactoryType::new_read_request_message(*(this->messages[coordinatorID]),
                                                                                 *table, key, key_offset);

                txn.pendingResponses++;
                DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                           << ", pendingResponses: " << txn.pendingResponses;

                txn.distributed_transaction = true;
                return true;
            }
        } else {
            // If do not have the ownership, then send a read request to the primary node
            auto coordinatorID = this->partitioner->master_coordinator(partition_id);
            txn.network_size +=
                MessageFactoryType::new_read_request_message(*(this->messages[coordinatorID]), *table, key, key_offset);

            txn.pendingResponses++;
            DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                       << ", pendingResponses: " << txn.pendingResponses;

            txn.distributed_transaction = true;
            return true;
        }
    }

    void start() override {
        LOG(INFO) << "Executor " << id << " starts.";

        init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 1, id, context.coordinator_num,
                                       context.coordinator_id);

        // init per-thread EBR metadata
        if (context.global_ebr_meta != nullptr) {
            context.global_ebr_meta->thread_init_ebr_meta(context.coordinator_id, id);
        }

        uint64_t last_seed = 0;

        ExecutorStatus status;

        while ((status = static_cast<ExecutorStatus>(worker_status.load())) != ExecutorStatus::START) {
            std::this_thread::yield();
        }

        n_started_workers.fetch_add(1);

        bool retry_transaction = false;
        auto start_time = std::chrono::steady_clock::now();

        LOG(INFO) << "Executor " << id << " starts running transactions.";

        ProfilerRegisterThread();
        do {
            process_request();
            if (partitioner->is_backup()) {
                // backup node stands by for replication
                continue;
            }

            last_seed = random.get_seed();

            if (retry_transaction) {
                transaction->reset();
            } else {
                auto partition_id = get_partition_id();

                transaction = workload.next_transaction(context, partition_id, this->id);
                CHECK(transaction != nullptr);
                setupHandlers(*transaction);
            }

            context.global_ebr_meta->enter_critical_section();
            auto result = transaction->execute(id);
            if (result == TransactionResult::READY_TO_COMMIT) {
                bool commit = protocol.commit(*transaction, messages);
                n_network_size.fetch_add(transaction->network_size);
                if (commit) {
                    // for correctness test
                    db.global_total_commit.fetch_add(1);

                    n_commit.fetch_add(1);
                    if (transaction->si_in_serializable) {
                        n_si_in_serializable.fetch_add(1);
                    }
                    if (transaction->local_validated) {
                        n_local.fetch_add(1);
                    }
                    retry_transaction = false;
                    auto latency = std::chrono::duration_cast<std::chrono::microseconds>(
                                       std::chrono::steady_clock::now() - transaction->startTime)
                                       .count();

                    // sample committed transaction for hotset
                    sample_committed_transaction(*transaction);
                } else {
                    record_abort(*transaction);

                    if (context.sleep_on_retry) {
                        std::this_thread::sleep_for(
                            std::chrono::microseconds(random.uniform_dist(0, context.sleep_time)));
                    }
                    random.set_seed(last_seed);
                    retry_transaction = true;
                }
            } else if (result == TransactionResult::ABORT_NORETRY) {
                protocol.abort(*transaction, messages);
                n_abort_no_retry.fetch_add(1);
                retry_transaction = false;
            } else {
                CHECK(result == TransactionResult::ABORT);
                protocol.abort(*transaction, messages);
                record_abort(*transaction);

                if (context.sleep_on_retry) {
                    std::this_thread::sleep_for(std::chrono::microseconds(random.uniform_dist(0, context.sleep_time)));
                }

                random.set_seed(last_seed);
                retry_transaction = true;
            }
            handle_request_time.add(transaction->get_handle_request_time());
            local_work_time.add(transaction->get_local_work_time());
            remote_work_time.add(transaction->get_remote_work_time());
            commit_acquire_lock_time.add(transaction->get_commit_acquire_lock_time());
            read_validation_time.add(transaction->get_read_validation_time());
            insert_prepare_time.add(transaction->get_insert_prepare_time());
            commit_prepare_time.add(transaction->get_commit_prepare_time());
            commit_work_time.add(transaction->get_commit_work_time());
            commit_write_back_time.add(transaction->get_commit_write_back_time());
            commit_unlock_time.add(transaction->get_commit_unlock_time());

            handle_hotset_rebuild_if_needed();

        } while (static_cast<ExecutorStatus>(worker_status.load()) != ExecutorStatus::STOP);

        LOG(INFO) << "Executor " << id << " receives stop signal.";

        n_complete_workers.fetch_add(1);

        while (static_cast<ExecutorStatus>(worker_status.load()) != ExecutorStatus::CLEANUP) {
            handle_hotset_rebuild_if_needed();
            process_request();
        }

        process_request();
        n_complete_workers.fetch_add(1);

        context.global_ebr_meta->print_statistics();

        LOG(INFO) << "Executor " << id << " Gradus profiling summary: local_work=" << local_work_time.avg()
                  << "us remote_work=" << remote_work_time.avg() << "us handle_request=" << handle_request_time.avg()
                  << "us commit_prepare=" << commit_prepare_time.avg() << "us commit_work=" << commit_work_time.avg()
                  << "us commit_write_back=" << commit_write_back_time.avg()
                  << "us commit_unlock=" << commit_unlock_time.avg()
                  << "us commit_acquire_lock=" << commit_acquire_lock_time.avg()
                  << "us read_validation=" << read_validation_time.avg()
                  << "us insert_prepare=" << insert_prepare_time.avg() << "us.";

        LOG(INFO) << "Executor " << id << " exits.";
    }

    void onExit() override {}

    void record_abort(const TransactionType& txn) {
        if (txn.is_abort_lock()) {
            n_abort_lock.fetch_add(1);
            record_abort_lock_detail(txn.get_abort_source());
            return;
        }
        if (txn.is_abort_read_validation()) {
            n_abort_read_validation.fetch_add(1);
            return;
        }
        if (txn.is_abort_insert()) {
            n_abort_insert.fetch_add(1);
            return;
        }
        if (txn.is_abort_delete()) {
            n_abort_delete.fetch_add(1);
            return;
        }
        if (txn.is_abort_ownership()) {
            n_abort_ownership.fetch_add(1);
            return;
        }
        CHECK(false) << "Unknown abort reason.";
    }

    void record_abort_lock_detail(GradusAbortSource source) {
        switch (source) {
        case GradusAbortSource::LOCK_HOTSET_READ:
            n_gradus_abort_lock_hotset_read.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_HOTSET_WRITE:
            n_gradus_abort_lock_hotset_write.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_HOTSET_INSERT:
            n_gradus_abort_lock_hotset_insert.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_COMMIT_LOCAL:
            n_gradus_abort_lock_commit_local.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_COMMIT_REMOTE:
            n_gradus_abort_lock_commit_remote.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_WRITE_RESPONSE:
            n_gradus_abort_lock_write_response.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_DELETE_RESPONSE:
            n_gradus_abort_lock_delete_response.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_INVALIDATE_RESPONSE:
            n_gradus_abort_lock_invalidate_response.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_ACQUIRE_WRITE_LOCKS_OWNERSHIP:
            n_gradus_abort_lock_acquire_ownership.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_ACQUIRE_WRITE_LOCKS_UNKNOWN:
            n_gradus_abort_lock_acquire_unknown.fetch_add(1);
            break;
        case GradusAbortSource::LOCK_UNKNOWN:
            n_gradus_abort_lock_unknown.fetch_add(1);
            break;
        default:
            CHECK(false) << "Non-lock abort source reached lock-source profiler.";
        }
    }

    std::size_t get_partition_id() {
        std::size_t partition_id;

        if (context.partitioner == "pb") {
            partition_id = random.uniform_dist(0, context.partition_num - 1);
        } else {
            auto partition_num_per_node = context.partition_num / context.coordinator_num;
            partition_id = (id % partition_num_per_node) * context.coordinator_num + coordinator_id;
            // random.uniform_dist(0, partition_num_per_node - 1) * context.coordinator_num + coordinator_id;
        }
        CHECK(partitioner->has_master_partition(partition_id));
        return partition_id;
    }

    void handle_hotset_rebuild_if_needed() {
        auto* runtime = context.gradus_hot_runtime;
        if (runtime == nullptr) {
            return;
        }
        if (id == 0) {
            runtime->maybe_rebuild_hotset(context, db, *partitioner, [this]() { this->process_request(); });
        } else {
            runtime->wait_if_rebuilding(id, [this]() { this->process_request(); });
        }
    }

    void sample_committed_transaction(TransactionType& txn) {
        auto* runtime = context.gradus_hot_runtime;
        if (runtime == nullptr || context.gradus_hotset_sample_probability <= 0) {
            return;
        }
        if (random.next_double() >= context.gradus_hotset_sample_probability) {
            return;
        }

        auto sample_key = [this, runtime, &txn](const GradusRWKey& rw_key) {
            auto* table = txn.get_table(rw_key.get_table_id(), rw_key.get_partition_id());
            CHECK(table != nullptr);
            GradusHotKey hot_key(rw_key.get_key(), table->key_size(), rw_key.get_table_id());
            runtime->record_sample(hot_key, rw_key.get_partition_id());
        };

        for (const auto& read_key : txn.readSet) {
            sample_key(read_key);
        }
        for (const auto& write_key : txn.writeSet) {
            sample_key(write_key);
        }
        for (const auto& delete_key : txn.deleteSet) {
            sample_key(delete_key);
        }
        for (const auto& insert_key : txn.insertSet) {
            sample_key(insert_key);
        }
    }

    void push_message(Message* message) override { in_queue.push(message); }

    void push_replica_message(Message* message) override { CHECK(false); }

    Message* pop_message() override {
        if (out_queue.empty())
            return nullptr;

        Message* message = out_queue.front();

        bool ok = out_queue.pop();
        CHECK(ok);

        return message;
    }

    std::size_t process_request() {
        std::size_t size = 0;

        if (transaction == nullptr) {
            return 0;
        }

        ScopedTimer request_timer([this](uint64_t us) { transaction->record_handle_request_time(us); });

        while (!in_queue.empty()) {
            // size++;
            std::unique_ptr<Message> message(in_queue.front());
            CHECK(message != nullptr);
            bool ok = in_queue.pop();
            CHECK(ok);

            for (auto it = message->begin(); it != message->end(); it++) {
                MessagePiece messagePiece = *it;
                auto type = messagePiece.get_message_type();
                CHECK(type < messageHandlers.size());
                ITable* table = db.find_table(messagePiece.get_table_id(), messagePiece.get_partition_id());
                CHECK(table != nullptr) << "Table not found for table_id: " << messagePiece.get_table_id()
                                        << ", partition_id: " << messagePiece.get_partition_id();
                DLOG(INFO) << "Processing message of type " << type;
                messageHandlers[type](messagePiece, messages, message->get_source_node_id(), *table, transaction.get());
                message_stats[type]++;
                message_sizes[type] += messagePiece.get_message_length();
            }

            size += message->get_message_count();
            flush_messages();
        }
        return size;
    }

    void flush_messages() {
        for (auto i = 0u; i < messages.size(); i++) {
            if (i == coordinator_id) {
                continue;
            }

            if (messages[i]->get_message_count() == 0) {
                continue;
            }

            if (context.use_output_thread == true) {
                out_queue.push(messages[i].release());
                // message is reclaimed by the output thread
            } else {
                context.cxl_transport->send(messages[i].get());
                // must reclaim the message here - otherwise memory leakage
                // would occur we do it by not releasing it
            }

            messages[i] = std::make_unique<Message>();
            init_message(messages[i].get(), i);
        }
    }

    void init_message(Message* message, std::size_t dest_node_id) {
        message->set_source_node_id(coordinator_id);
        message->set_dest_node_id(dest_node_id);
        message->set_worker_id(id);
    }

  public:
    DatabaseType& db;
    const ContextType& context;
    std::atomic<uint32_t>&worker_status, &n_complete_workers, &n_started_workers;
    std::unique_ptr<Partitioner> partitioner;
    RandomType random;
    ProtocolType protocol;
    WorkloadType workload;
    std::unique_ptr<TransactionType> transaction;
    std::vector<std::unique_ptr<Message>> messages;
    WALLogger* logger = nullptr;

    alignas(64) LockfreeQueue<Message*> in_queue;
    alignas(64) LockfreeQueue<Message*> out_queue;

    std::vector<std::function<void(MessagePiece, std::vector<std::unique_ptr<Message>>&, std::size_t, ITable&,
                                   TransactionType*)>>
        messageHandlers;

    // statistics records
    std::vector<uint64_t> message_stats;
    std::vector<uint64_t> message_sizes;
    Percentile<uint64_t> handle_request_time, local_work_time, remote_work_time, commit_prepare_time, commit_work_time,
        commit_write_back_time, commit_unlock_time, commit_acquire_lock_time, read_validation_time, insert_prepare_time;
};

} // namespace star
