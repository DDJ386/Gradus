#pragma once

#include "benchmark/tpcc/Schema.h"
#include "common/CXLMemory.h"
#include "common/Time.h"
#include "core/Executor.h"
#include "core/Table.h"
#include "core/WorkerPartitionSelector.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PL.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/Gradus/GradusPromotionRuntime.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLHot.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMessage.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMetadata.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLRWKey.h"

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

template <class Workload> class GradusHotOccCold2PLExecutor : public Executor<Workload, GradusHotOccCold2PL<typename Workload::DatabaseType>> {
  public:
    using WorkloadType = Workload;
    using ProtocolType = GradusHotOccCold2PL<typename WorkloadType::DatabaseType>;
    using base_type = Executor<Workload, ProtocolType>;
    using DatabaseType = typename WorkloadType::DatabaseType;
    using TransactionType = typename WorkloadType::TransactionType;
    using StorageType = typename WorkloadType::StorageType;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using MessageType = typename ProtocolType::MessageType;
    using MessageFactoryType = typename ProtocolType::MessageFactoryType;
    using MessageHandlerType = typename ProtocolType::MessageHandlerType;
    using base_type::context;
    using base_type::coordinator_id;
    using base_type::db;
    using base_type::id;
    using base_type::message_buffers;
    using base_type::messageHandlers;
    using base_type::message_sizes;
    using base_type::message_stats;
    using base_type::partitioner;
    using base_type::random;
    using base_type::transaction;
    using base_type::logger;

    GradusHotOccCold2PLExecutor(std::size_t coordinator_id, std::size_t id, DatabaseType& db, const ContextType& context,
                   std::atomic<uint32_t>& worker_status, std::atomic<uint32_t>& n_complete_workers,
                   std::atomic<uint32_t>& n_started_workers)
        : base_type(coordinator_id, id, db, context, worker_status, n_complete_workers, n_started_workers) {}

    void setupHandlers(TransactionType& txn) override {
        txn.gradus_promotion_runtime = context.gradus_promotion_runtime;
        txn.readRequestHandler = [this, &txn](std::size_t table_id, std::size_t partition_id, uint32_t key_offset,
                                              const void* key, void* value) -> bool {
            ITable* table = this->db.find_table(table_id, partition_id);
            auto value_size = table->value_size();
            const bool local_index_read = txn.readSet[key_offset].get_local_index_read_bit();
            if (!local_index_read) {
                txn.record_access();
            }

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
            auto& scan_results = *static_cast<std::vector<RowRef>*>(results);
            auto key_size = table->key_size();
            auto value_size = table->value_size();
            bool local_scan = false;

            DLOG(INFO) << "Handling scan request for table_id: " << table_id << ", partition_id: " << partition_id
                       << " for transaction " << txn.transaction_id << ", min_key: " << table->get_plain_key(min_key);

            CHECK(scan_results.empty());
            struct ScanResult {
                uint64_t result_pos;
                void* meta;
                const void* data;

                ScanResult(uint64_t result_pos, void* meta, const void* data)
                    : result_pos(result_pos), meta(meta), data(data) {}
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

                    auto& lmeta = *static_cast<GradusHotOccCold2PLMetadataLocal*>(meta);
                    if (!lmeta.is_valid()) {
                        return false;
                    }

                    scan_results.emplace_back(key, key_size, nullptr);
                    const auto result_pos = scan_results.size() - 1;
                    local_scan_results.emplace_back(result_pos, meta, data);

                    // Hint: To avoid phantom reads, you can add specific information to the scan operation here.

                    DLOG(INFO) << "Scan processor for table_id: " << table_id << ", partition_id: " << partition_id
                               << " for transaction " << txn.transaction_id << ", key: " << table->get_plain_key(key)
                               << ", is_last_tuple: " << is_last_tuple
                               << ", current read set size: " << txn.readSet.size()
                               << ", key ptr: " << scan_results.back().key;
                    // continue scan
                    return false;
                };

                table->scan(min_key, local_scan_processor);
                for (auto [result_pos, meta, data] : local_scan_results) {
                    txn.record_access();
                    auto& scan_result = scan_results[result_pos];
                    CHECK(scan_result.key != nullptr);
                    GradusHotOccCold2PLRWKey readKey;
                    readKey.set_table_id(table_id);
                    readKey.set_partition_id(partition_id);
                    readKey.set_key(scan_result.key);
                    readKey.set_value_slot(&scan_result.value);

                    if (txn.scanSet[key_offset].get_write_request_bit()) {
                        readKey.set_write_request_bit();
                    }
                    if (txn.scanSet[key_offset].get_delete_request_bit()) {
                        readKey.set_delete_request_bit();
                    }

                    auto offset = txn.add_to_read_set(readKey);

                    bool hotset_handled = false;
                    bool read_success =
                        try_read_hotset_row(txn, offset, table, scan_result.key, scan_result.value, value_size, hotset_handled);
                    if (!read_success && !hotset_handled) {
                        read_success =
                            read_local_row(txn, offset, table, scan_result.key, meta, data, scan_result.value, value_size);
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
                txn.scanSet[key_offset].set_hotset_sample_bit();
                txn.network_size += MessageFactoryType::new_scan_request_message(
                    this->message_buffers, coordinatorID, this->message_buffers.group_id(), *table,
                    min_key, max_key, limit, key_offset);
                txn.record_access_with_req();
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

            if (!try_track_hotset_for_insert(txn, key_offset, table, key)) {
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
        auto* hotset = static_cast<GradusHotOccCold2PLHotRuntime*>(context.gradus_hot_runtime)->hotset();
        if (hotset == nullptr) {
            return false;
        }
        if (!hotset->contains_table(table->tableID())) {
            return false;
        }

        GradusHotOccCold2PLHotKey hot_key(key, table->key_size(), table->tableID());
        auto* hot_entry = hotset->find(hot_key);
        if (hot_entry == nullptr) {
            return false;
        }
        handled = true;

        auto& read_key = txn.readSet[key_offset];
        const bool lock_for_write = read_key.get_write_request_bit() || read_key.get_delete_request_bit();
        auto& hot_meta = hot_entry->hot_metadata();

        if (read_key.get_value_slot() != nullptr && value == nullptr) {
            value = txn.allocate_value_buffer(table->tableID(), table->partitionID());
            read_key.bind_value(value);
        }
        CHECK(value != nullptr);

        std::unique_lock hot_latch(hot_meta);
        while (hot_meta.is_row_locked()) {
            hot_latch.unlock();
            do {
                process_request();
                if (txn.has_abort_source()) {
                    return true;
                }
            } while (hot_meta.is_row_locked());
            hot_latch.lock();
        }

        if (!hot_meta.is_valid()) {
            txn.set_abort_source(GradusHotOccCold2PLAbortSource::READ_VALIDATION);
            return false;
        }

        auto* data = hot_entry->value;
        if (data == nullptr) {
            txn.set_abort_source(GradusHotOccCold2PLAbortSource::READ_VALIDATION);
            return false;
        }

        const bool had_ownership = hot_meta.has_ownership(this->coordinator_id);
        if (!had_ownership) {
            gradus_demote_hot_local_value<GradusHotOccCold2PLMetadataLocal>(context, *hot_entry, value_size);
            GradusHelper::clflush(data, value_size);
            hot_meta.set_ownership(this->coordinator_id);
        }
        if (lock_for_write) {
            gradus_demote_hot_local_value<GradusHotOccCold2PLMetadataLocal>(context, *hot_entry, value_size);
        } else {
            gradus_try_promote_hot_local_value<GradusHotOccCold2PLMetadataLocal>(context, *hot_entry, had_ownership,
                                                context.gradus_promotion_sample_probability, random, data, value_size);
        }
        const auto tid = hot_meta.load_tid();
        std::memcpy(value, hot_entry->local_value != nullptr && !lock_for_write ? hot_entry->local_value : data, value_size);

        read_key.set_hot_entry(hot_entry);
        read_key.set_tid(tid);
        read_key.set_read_request_bit();
        return true;
    }

    bool try_track_hotset_for_insert(TransactionType& txn, std::size_t key_offset, ITable* table, const void* key) {
        if (context.gradus_hot_runtime == nullptr) {
            return true;
        }
        auto* hotset = static_cast<GradusHotOccCold2PLHotRuntime*>(context.gradus_hot_runtime)->hotset();
        if (hotset == nullptr) {
            return true;
        }
        if (!hotset->contains_table(table->tableID())) {
            return true;
        }

        GradusHotOccCold2PLHotKey hot_key(key, table->key_size(), table->tableID());
        auto* hot_entry = hotset->find(hot_key);
        if (hot_entry == nullptr) {
            return true;
        }

        auto& hot_meta = hot_entry->hot_metadata();
        auto& insert_key = txn.insertSet[key_offset];
        insert_key.set_hot_entry(hot_entry);
        insert_key.set_tid(hot_meta.load_tid());
        return true;
    }

    bool read_local_row(TransactionType& txn, std::size_t key_offset, ITable* table, const void* key, void* meta,
                        const void* src, void* dest, std::size_t size) {
        auto& read_key = txn.readSet[key_offset];
        const bool local_index_read = read_key.get_local_index_read_bit();
        // local_index_read indicates whether this index is read only, this name is a bit misleading but we keep
        // it for now to avoid changing too much code.

        // If this node is the primary node
        if (meta == nullptr || src == nullptr) {
            // The record has been deleted by other transaction, so we return false to indicate the read
            // failure.
            txn.set_abort_source(GradusHotOccCold2PLAbortSource::READ_VALIDATION);
            return false;
        }
        auto& lmeta = *static_cast<GradusHotOccCold2PLMetadataLocal*>(meta);
        const bool lock_for_write = read_key.get_write_request_bit() || read_key.get_delete_request_bit();

        if (local_index_read) {
            CHECK(!lock_for_write) << "local_index_read should never request a write lock.";
            CHECK(read_key.get_value_slot() != nullptr)
                << "Cold 2PL local-index read must bind a value pointer instead of copying.";
            txn.bind_read_value(read_key, src, size);
            read_key.set_meta(meta);
            read_key.set_tid(lmeta.load_tid());
            return true;
        }

        std::unique_lock lg(lmeta);
        if (lock_for_write ? lmeta.is_row_locked() : lmeta.is_row_write_locked()) {
            txn.set_abort_source(GradusHotOccCold2PLAbortSource::LOCK_COMMIT_LOCAL);
            return false;
        }
        if (table->tableID() == 9) {
            LOG(INFO) << "Read local row for table_id: " << table->tableID() << ", partition_id: " << table->partitionID()
                      << ", key: " << table->get_plain_key(key) << ", tid: " << lmeta.load_tid()
                      << ", is_valid: " << lmeta.is_valid() << ", is_row_locked: " << lmeta.is_row_locked()
                      << ", is_row_write_locked: " << lmeta.is_row_write_locked()
                      << ", has_ownership: " << lmeta.has_ownership(this->coordinator_id)
                      << ", ownership_count: " << lmeta.ownership_count()
                      << ", is_exclusive: " << lmeta.is_exclusive() << ", pending: " << lmeta.get_pending() << ", address: " << src;
            CHECK(lmeta.is_valid()) << "Read local row for table_id: " << table->tableID() << ", partition_id: " << table->partitionID()
                                    << ", key: " << table->get_plain_key(key) << ", tid: " << lmeta.load_tid()
                                    << ", is_valid: " << lmeta.is_valid() << ", is_row_locked: " << lmeta.is_row_locked()
                                    << ", is_row_write_locked: " << lmeta.is_row_write_locked()
                                    << ", has_ownership: " << lmeta.has_ownership(this->coordinator_id)
                                    << ", ownership_count: " << lmeta.ownership_count()
                                    << ", is_exclusive: " << lmeta.is_exclusive() << ", pending: " << lmeta.get_pending() << ", address: " << src;
        }
        if (!lmeta.is_valid()) {
            txn.set_abort_source(GradusHotOccCold2PLAbortSource::READ_VALIDATION);
            return false;
        }

        if (lmeta.get_pending() != 0) {
            txn.set_abort_source(GradusHotOccCold2PLAbortSource::OWNERSHIP);
            return false;
        }
        gradus_try_promote_access(context, random, lmeta, const_cast<void*>(src), key, table->key_size(), table->tableID());
        const bool has_remote_ownership =
            lmeta.ownership_count() != 1 || !lmeta.has_ownership(this->coordinator_id);
        if (lock_for_write) {
            auto coordinator_id = this->coordinator_id;
            bool has_exclusive_ownership = [&]() -> bool {
                if (lmeta.has_ownership(coordinator_id) && lmeta.is_exclusive()) {
                    return true;
                }
                if (lmeta.has_ownership(coordinator_id) && lmeta.ownership_count() == 1) {
                    lmeta.set_exclusive();
                    return true;
                }
                if (lmeta.ownership_count() == 0) {
                    lmeta.set_ownership(coordinator_id);
                    lmeta.set_exclusive();
                    return true;
                }
                return false;
            }();

            if (!has_exclusive_ownership) {
                txn.pendingResponses++;
                DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                           << ", pendingResponses: " << txn.pendingResponses;
                read_key.set_hotset_sample_bit();

                if (lmeta.is_exclusive()) {
                    std::size_t owner = lmeta.get_owner();
                    CHECK(owner != coordinator_id);
                    lmeta.set_pending(1);
                    txn.network_size += GradusHotOccCold2PLMessageFactory::new_invalidate_request_message(
                        message_buffers, owner, message_buffers.group_id(), *table, key,
                        GradusHotOccCold2PLRequestType::READ_WRITE, &lmeta, message_buffers.host_id(),
                        message_buffers.worker_id(), key_offset);
                    txn.distributed_transaction = true;
                    return true;
                }

                std::size_t pending = 0;
                for (std::size_t node_id = 0; node_id < lmeta.ownership_size(); ++node_id) {
                    if (node_id == coordinator_id || !lmeta.has_ownership(node_id)) {
                        continue;
                    }
                    pending += 1;
                    txn.network_size += GradusHotOccCold2PLMessageFactory::new_invalidate_request_message(
                        message_buffers, node_id, message_buffers.group_id(), *table, key,
                        GradusHotOccCold2PLRequestType::READ_WRITE, &lmeta, message_buffers.host_id(),
                        message_buffers.worker_id(), key_offset);
                }
                CHECK(pending > 0);
                lmeta.set_pending(pending);
                txn.distributed_transaction = true;
                return true;
            }

            bool lock_success = lmeta.try_lock_row();
            if (!lock_success) {
                txn.set_abort_source(GradusHotOccCold2PLAbortSource::LOCK_COMMIT_LOCAL);
                return false;
            }
            CHECK(read_key.get_value_slot() != nullptr)
                << "Cold 2PL read-for-update/delete must bind a value pointer instead of copying.";
            uint64_t tid = lmeta.load_tid();
            txn.bind_read_value(read_key, gradus_select_value_locked(context, lmeta, const_cast<void*>(src)), size);
            read_key.set_meta(meta);
            read_key.set_tid(tid);
            read_key.set_write_lock_bit();
            return true;
        }
        if (lmeta.has_ownership(this->coordinator_id) || lmeta.is_shared()) {
            if (!lmeta.has_ownership(this->coordinator_id)) {
                lmeta.set_ownership(this->coordinator_id);
            }

            if (!lmeta.try_lock_row_read()) {
                txn.set_abort_source(GradusHotOccCold2PLAbortSource::LOCK_COMMIT_LOCAL);
                return false;
            }

            // If this node has the read(or higher) ownership, read it locally
            CHECK(read_key.get_value_slot() != nullptr)
                << "Cold 2PL read must bind a value pointer instead of copying.";
            uint64_t tid = lmeta.load_tid();
            txn.bind_read_value(read_key, gradus_select_value_locked(context, lmeta, const_cast<void*>(src)), size);
            txn.readSet[key_offset].set_meta(meta);
            txn.readSet[key_offset].set_tid(tid);
            txn.readSet[key_offset].set_read_lock_bit();

            if (has_remote_ownership) {
            }

            return true;
        } else {
            if (!lmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccCold2PLAbortSource::READ_VALIDATION);
                return false;
            }

            if (lmeta.get_pending() != 0) {
                txn.set_abort_source(GradusHotOccCold2PLAbortSource::OWNERSHIP);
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
            read_key.set_hotset_sample_bit();
            txn.network_size += MessageFactoryType::new_invalidate_request_message(
                message_buffers, coordinatorID, message_buffers.group_id(), *table, key,
                GradusHotOccCold2PLRequestType::READ, &lmeta, message_buffers.host_id(),
                message_buffers.worker_id(), key_offset);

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
            auto& rmeta = *static_cast<GradusHotOccCold2PLMetadataRemote*>(meta);
            auto& read_key = txn.readSet[key_offset];
            const bool lock_for_write = read_key.get_write_request_bit() || read_key.get_delete_request_bit();

            std::unique_lock lg(rmeta);
            if (lock_for_write ? rmeta.is_row_locked() : rmeta.is_row_write_locked()) {
                txn.set_abort_source(GradusHotOccCold2PLAbortSource::LOCK_COMMIT_REMOTE);
                return false;
            }

            if (!rmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccCold2PLAbortSource::READ_VALIDATION);
                return false;
            }

            gradus_try_promote_access(context, random, rmeta, const_cast<void*>(src), key, table->key_size(), table_id);

            if (!lock_for_write && rmeta.get_ownership() >= GradusHotOccCold2PLMetadataRemote::Ownership::SHARED) {
                // if we have the ownership, and the ownership is at
                // least SHARED, then read it locally
                if (!rmeta.try_lock_row_read()) {
                    txn.set_abort_source(GradusHotOccCold2PLAbortSource::LOCK_COMMIT_REMOTE);
                    return false;
                }
                CHECK(read_key.get_value_slot() != nullptr)
                    << "Cold 2PL remote read must bind a value pointer instead of copying.";
                uint64_t tid = rmeta.load_tid();
                txn.bind_read_value(read_key, gradus_select_value_locked(context, rmeta, const_cast<void*>(src)), size);
                txn.readSet[key_offset].set_meta(meta);
                txn.readSet[key_offset].set_tid(tid);
                txn.readSet[key_offset].set_read_lock_bit();
                return true;
            } else if (lock_for_write && rmeta.get_ownership() == GradusHotOccCold2PLMetadataRemote::Ownership::EXCLUSIVE) {
                bool lock_success = rmeta.try_lock_row();
                if (!lock_success) {
                    txn.set_abort_source(GradusHotOccCold2PLAbortSource::LOCK_COMMIT_REMOTE);
                    return false;
                }
                CHECK(read_key.get_value_slot() != nullptr)
                    << "Cold 2PL remote read-for-update/delete must bind a value pointer instead of copying.";
                uint64_t tid = rmeta.load_tid();
                txn.bind_read_value(read_key, gradus_select_value_locked(context, rmeta, const_cast<void*>(src)), size);
                read_key.set_meta(meta);
                read_key.set_tid(tid);
                read_key.set_write_lock_bit();
                return true;
            } else {
                // If do not have the ownership, then send a read request to the primary node
                auto coordinatorID = this->partitioner->master_coordinator(partition_id);
                txn.readSet[key_offset].set_hotset_sample_bit();
                txn.network_size += MessageFactoryType::new_read_request_message(
                    this->message_buffers, coordinatorID, this->message_buffers.group_id(), *table,
                    key, key_offset, lock_for_write);

                txn.pendingResponses++;
                DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                           << ", pendingResponses: " << txn.pendingResponses;

                txn.record_access_with_req();
                return true;
            }
        } else {
            // If do not have the ownership, then send a read request to the primary node
            auto coordinatorID = this->partitioner->master_coordinator(partition_id);
            txn.readSet[key_offset].set_hotset_sample_bit();
            auto& read_key = txn.readSet[key_offset];
            const bool lock_for_write = read_key.get_write_request_bit() || read_key.get_delete_request_bit();
            txn.network_size += MessageFactoryType::new_read_request_message(
                this->message_buffers, coordinatorID, this->message_buffers.group_id(), *table,
                key, key_offset, lock_for_write);

            txn.pendingResponses++;
            DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                       << ", pendingResponses: " << txn.pendingResponses;

            txn.record_access_with_req();
            return true;
        }
    }

    void on_worker_loop_start() override { ProfilerRegisterThread(); }

    void on_after_transaction_attempt() override {
        sample_transaction_attempt(*this->transaction);
        handle_hotset_rebuild_if_needed();
    }

    void on_cleanup_wait() override { handle_hotset_rebuild_if_needed(); }

    void record_abort(TransactionType& txn) override {
        if (txn.is_abort_lock()) {
            this->n_abort_lock.fetch_add(1);
            return;
        }
        if (txn.is_abort_read_validation()) {
            this->n_abort_read_validation.fetch_add(1);
            return;
        }
        if (txn.is_abort_insert()) {
            this->n_abort_insert.fetch_add(1);
            return;
        }
        if (txn.is_abort_delete()) {
            this->n_abort_delete.fetch_add(1);
            return;
        }
        if (txn.is_abort_ownership()) {
            this->n_abort_ownership.fetch_add(1);
            return;
        }
        CHECK(false) << "Unknown abort reason.";
    }

    std::size_t get_partition_id() override {
        std::size_t partition_id;

        if (this->context.partitioner == "pb") {
            partition_id = this->random.uniform_dist(0, this->context.partition_num - 1);
        } else {
            const auto choice_count =
                worker_partition_choice_count(this->context.partition_num, this->context.coordinator_num, this->id,
                                              this->context.worker_num);
            const auto choice_index = choice_count == 1 ? 0 : this->random.uniform_dist(0, choice_count - 1);
            partition_id = select_worker_partition(this->context.partition_num, this->context.coordinator_num,
                                                   this->coordinator_id, this->id, this->context.worker_num,
                                                   choice_index);
        }
        CHECK(this->partitioner->has_master_partition(partition_id));
        return partition_id;
    }

    void handle_hotset_rebuild_if_needed() {
        auto* runtime = static_cast<GradusHotOccCold2PLHotRuntime*>(context.gradus_hot_runtime);
        if (runtime == nullptr) {
            return;
        }
        runtime->wait_if_rebuilding(this->id, [this]() { this->process_request(); });
    }

    void sample_transaction_attempt(TransactionType& txn) {
        auto* runtime = static_cast<GradusHotOccCold2PLHotRuntime*>(context.gradus_hot_runtime);
        if (runtime == nullptr || context.gradus_hotset_sample_probability <= 0) {
            return;
        }
        if (random.next_double() >= context.gradus_hotset_sample_probability) {
            return;
        }

        auto sample_key = [this, runtime, &txn](const GradusHotOccCold2PLRWKey& rw_key) {
            auto* table = txn.get_table(rw_key.get_table_id(), rw_key.get_partition_id());
            CHECK(table != nullptr);
            if (rw_key.get_local_index_read_bit()
                || (!rw_key.get_hotset_sample_bit() && !rw_key.is_hotset_key())) {
                return;
            }
            GradusHotOccCold2PLHotKey hot_key(rw_key.get_key(), table->key_size(), rw_key.get_table_id());
            runtime->enqueue_sample(this->id, hot_key, rw_key.get_partition_id());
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

    std::size_t process_request() override {
        std::size_t size = 0;
        if (transaction == nullptr) return 0;
        message_buffers.drain_public_buffer(16);
        Message message;
        while (message_buffers.try_receive(message)) {
            const auto type = message.message_type();
            CHECK(type < messageHandlers.size());
            ITable* table = db.find_table(message.table_id(), message.partition_id());
            CHECK(table != nullptr);
            messageHandlers[type](message, message_buffers, *table, transaction.get());
            message_stats[type]++;
            message_sizes[type] += message.size();
            ++size;
        }
        return size;
    }

};

} // namespace star
