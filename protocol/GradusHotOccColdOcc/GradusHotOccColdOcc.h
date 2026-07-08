#pragma once

#include "benchmark/tpcc/Schema.h"
#include "common/CXLMemory.h"
#include "common/Message.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHelper.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHot.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMessage.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMetadata.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccRWKey.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <glog/logging.h>

#include <chrono>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <vector>

namespace star {

template <class Database> class GradusHotOccColdOcc {
  public:
    using DatabaseType = Database;
    using ContextType = typename DatabaseType::ContextType;
    using MessageType = GradusHotOccColdOccMessage;
    using TransactionType = GradusHotOccColdOccTransaction;

    using MessageFactoryType = GradusHotOccColdOccMessageFactory;
    using MessageHandlerType = GradusHotOccColdOccMessageHandler;

    GradusHotOccColdOcc(DatabaseType& db, const ContextType& context, const Partitioner& partitioner)
        : db(db), context(context), partitioner(partitioner) {}

    void abort(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {

        sync_messages(txn);

        DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to abort source "
                   << static_cast<uint32_t>(txn.get_abort_source()) << ".";

        auto& writeSet = txn.writeSet;
        auto& readSet = txn.readSet;
        auto& insertSet = txn.insertSet;
        auto& deleteSet = txn.deleteSet;

        auto release_hot_write_lock = [](GradusHotOccColdOccRWKey& rw_key) {
            auto* hot_entry = rw_key.get_hot_entry();
            if (hot_entry == nullptr) {
                return;
            }
            if (rw_key.get_write_lock_bit()) {
                hot_entry->hot_metadata().unlock_row();
            }
        };

        // rollback inserts
        for (auto i = 0u; i < insertSet.size(); i++) {
            auto& insertKey = insertSet[i];
            if (insertKey.get_hot_entry() != nullptr && insertKey.get_write_lock_bit()) {
                insertKey.get_hot_entry()->hot_metadata().unlock_row();
            }

            if (!insertKey.get_materialized())
                continue;

            auto tableId = insertKey.get_table_id();
            auto partitionId = insertKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = insertKey.get_key();
            auto meta = insertKey.get_meta();
            auto data = insertKey.get_value();
            CHECK(meta != nullptr);
            CHECK(data != nullptr);

            if (partitioner.has_master_partition(partitionId)) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                table->remove(key);
                if (insertKey.get_write_lock_bit()) {
                    lmeta.unlock_row();
                }
                context.global_ebr_meta->add_retired_object(meta, sizeof(GradusHotOccColdOccMetadataLocal), CXLCCType::SWcc);
                context.global_ebr_meta->add_retired_object(data, table->value_size(), CXLCCType::SWcc);
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                rmeta.set_valid(false);
                CHECK(insertKey.get_write_lock_bit());
                rmeta.unlock_row();
                table->remove(key);
                context.global_ebr_meta->add_retired_object(meta, sizeof(GradusHotOccColdOccMetadataRemote), CXLCCType::SWcc);

                auto primary_node_id = partitioner.master_coordinator(partitionId);
                Message& removeMessage = *messages[primary_node_id];
                txn.pendingResponses++;
                txn.distributed_transaction = true;
                txn.network_size += GradusHotOccColdOccMessageFactory::new_remove_request_message(removeMessage, *table, key);
            }
        }

        // release locks
        for (auto i = 0u; i < readSet.size(); i++) {
            auto& readKey = readSet[i];
            if (!readKey.get_write_lock_bit()) {
                continue;
            }
            if (readKey.get_hot_entry() != nullptr) {
                readKey.get_hot_entry()->hot_metadata().unlock_row();
                readKey.clear_write_lock_bit();
                continue;
            }

            auto meta = readKey.get_meta();
            CHECK(meta != nullptr);

            if (partitioner.has_master_partition(readKey.get_partition_id())) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                lmeta.unlock_row();
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                rmeta.unlock_row();
            }
            readKey.clear_write_lock_bit();
        }
        for (auto i = 0u; i < writeSet.size(); i++) {
            auto& writeKey = writeSet[i];
            if (writeKey.get_read_set_pos() != -1) {
                continue;
            }
            if (writeKey.get_hot_entry() != nullptr) {
                release_hot_write_lock(writeKey);
                writeKey.clear_write_lock_bit();
                continue;
            }
            // only unlock locked records
            if (!writeKey.get_write_lock_bit())
                continue;

            auto tableId = writeKey.get_table_id();
            auto partitionId = writeKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = writeKey.get_key();
            auto meta = writeKey.get_meta();
            auto data = writeKey.get_value();

            CHECK(meta != nullptr);

            if (partitioner.has_master_partition(partitionId)) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                lmeta.unlock_row();
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                rmeta.unlock_row();
            }
            writeKey.clear_write_lock_bit();
            DLOG(INFO) << "Transaction " << txn.transaction_id << " has aborted write for table_id: " << tableId
                       << ", partition_id: " << partitionId << ", key: " << table->get_plain_key(writeKey.get_key());
        }
        for (auto i = 0u; i < deleteSet.size(); i++) {
            auto& deleteKey = deleteSet[i];
            if (deleteKey.get_read_set_pos() != -1) {
                continue;
            }
            if (deleteKey.get_hot_entry() != nullptr) {
                release_hot_write_lock(deleteKey);
                deleteKey.clear_write_lock_bit();
                continue;
            }
            // only unlock locked records
            if (!deleteKey.get_write_lock_bit())
                continue;
            auto tableId = deleteKey.get_table_id();
            auto partitionId = deleteKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = deleteKey.get_key();
            auto meta = deleteKey.get_meta();
            auto data = deleteKey.get_value();

            CHECK(meta != nullptr);

            if (partitioner.has_master_partition(partitionId)) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                lmeta.unlock_row();
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                rmeta.unlock_row();
            }
            deleteKey.clear_write_lock_bit();
            DLOG(INFO) << "Transaction " << txn.transaction_id << " has aborted delete for table_id: " << tableId
                       << ", partition_id: " << partitionId << ", key: " << table->get_plain_key(deleteKey.get_key());
        }
        sync_messages(txn);
    }

    bool commit(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {
        ScopedTimer commit_prepare_timer([&](uint64_t us) { txn.record_commit_prepare_time(us); });

        preprocess(txn);

        DLOG(INFO) << "Trying to commit transaction " << txn.transaction_id;

        if (acquire_write_locks(txn, messages)) {
            abort(txn, messages);
            return false;
        }

        DLOG(INFO) << "Transaction " << txn.transaction_id << " has acquired all locks.";

        if (validate_read_set(txn, messages)) {
            abort(txn, messages);
            return false;
        }

        DLOG(INFO) << "Transaction " << txn.transaction_id << " has validated read set.";

        commit_prepare_timer.end();

        commit_and_release_lock(txn, messages);

        DLOG(INFO) << "Transaction " << txn.transaction_id << " committed successfully.";
        return true;
    }

  private:
    void preprocess(TransactionType& txn) {
        auto& readSet = txn.readSet;
        auto& writeSet = txn.writeSet;
        auto& deleteSet = txn.deleteSet;

        for (auto& writeKey : writeSet) {
            auto read_set_pos = writeKey.get_read_set_pos();
            if (read_set_pos != -1) {
                CHECK(read_set_pos < readSet.size());
                auto& readKey = readSet[read_set_pos];
                if (readKey.get_hot_entry() != nullptr) {
                    writeKey.set_hot_entry(readKey.get_hot_entry());
                    writeKey.set_tid(readKey.get_tid());
                    if (writeKey.get_value() == nullptr) {
                        writeKey.set_value(readKey.get_value());
                    }
                    CHECK(writeKey.get_value() == readKey.get_value());
                    if (readKey.get_write_lock_bit()) {
                        writeKey.set_write_lock_bit();
                    }
                    continue;
                }
                writeKey.set_meta(readKey.get_meta());
                if (writeKey.get_value() == nullptr) {
                    writeKey.set_value(readKey.get_value());
                }
                CHECK(writeKey.get_value() == readKey.get_value());
                if (readKey.get_write_lock_bit()) {
                    writeKey.set_write_lock_bit();
                    writeKey.set_tid(readKey.get_tid());
                }
                continue;
            }
            auto* hotset = static_cast<GradusHotOccColdOccHotRuntime*>(context.gradus_hot_runtime)->hotset();
            if (hotset == nullptr) {
                continue;
            }
            auto table_id = writeKey.get_table_id();
            auto partition_id = writeKey.get_partition_id();
            auto table = db.find_table(table_id, partition_id);
            if (!hotset->contains_table(table_id)) {
                continue;
            }
            GradusHotOccColdOccHotKey hot_key(writeKey.get_key(), table->key_size(), table->tableID());
            auto* hot_entry = hotset->find(hot_key);
            writeKey.set_hot_entry(hot_entry);

            DCHECK(std::ranges::find_if(txn.readSet,
                                        [&](const auto& rkey) {
                                            return (rkey.get_table_id() == table_id)
                                                   && (rkey.get_partition_id() == partition_id)
                                                   && (table->compare_key(rkey.get_key(), writeKey.get_key()) == 0);
                                        })
                   == txn.readSet.end());
        }

        for (auto& deleteKey : deleteSet) {
            auto read_set_pos = deleteKey.get_read_set_pos();
            if (read_set_pos != -1) {
                CHECK(read_set_pos < readSet.size());
                auto& readKey = readSet[read_set_pos];
                if (readKey.get_hot_entry() != nullptr) {
                    deleteKey.set_hot_entry(readKey.get_hot_entry());
                    deleteKey.set_tid(readKey.get_tid());
                    deleteKey.set_value(readKey.get_value());
                    if (readKey.get_write_lock_bit()) {
                        deleteKey.set_write_lock_bit();
                    }
                    continue;
                }
                deleteKey.set_meta(readKey.get_meta());
                deleteKey.set_value(readKey.get_value());
                if (readKey.get_write_lock_bit()) {
                    deleteKey.set_write_lock_bit();
                    deleteKey.set_tid(readKey.get_tid());
                }
                continue;
            }
            auto* hotset = static_cast<GradusHotOccColdOccHotRuntime*>(context.gradus_hot_runtime)->hotset();
            if (hotset == nullptr) {
                continue;
            }
            auto table_id = deleteKey.get_table_id();
            auto partition_id = deleteKey.get_partition_id();
            auto table = db.find_table(table_id, partition_id);
            if (!hotset->contains_table(table_id)) {
                continue;
            }
            GradusHotOccColdOccHotKey hot_key(deleteKey.get_key(), table->key_size(), table->tableID());
            auto* hot_entry = hotset->find(hot_key);
            deleteKey.set_hot_entry(hot_entry);

            DCHECK(std::ranges::find_if(txn.readSet,
                                        [&](const auto& rkey) {
                                            return (rkey.get_table_id() == table_id)
                                                   && (rkey.get_partition_id() == partition_id)
                                                   && (table->compare_key(rkey.get_key(), deleteKey.get_key()) == 0);
                                        })
                   == txn.readSet.end());
        }

        auto sort_function = [&](const auto& a, const auto& b) {
            if (a.get_table_id() != b.get_table_id()) {
                return a.get_table_id() < b.get_table_id();
            } else if (a.get_partition_id() != b.get_partition_id()) {
                return a.get_partition_id() < b.get_partition_id();
            } else {
                auto table = db.find_table(a.get_table_id(), a.get_partition_id());
                return table->compare_key(a.get_key(), b.get_key()) < 0;
            }
        };

        std::sort(writeSet.begin(), writeSet.end(), sort_function);
        std::sort(deleteSet.begin(), deleteSet.end(), sort_function);
    }

    // if any lock fails, return true, indicating abort
    bool acquire_write_locks(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {
        ScopedTimer acquire_lock_timer([&](uint64_t us) { txn.record_commit_acquire_lock_time(us); });

        auto lock_plan = build_lock_plan(txn);

        for (auto& target : lock_plan) {
            if (prepare_lock_ownership(txn, target, messages)) {
                if (!txn.has_abort_source()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::LOCK_ACQUIRE_WRITE_LOCKS_OWNERSHIP);
                }
                return true;
            }
        }

        sync_messages(txn);

        if (txn.has_abort_source()) {
            return true;
        }

        for (auto& target : lock_plan) {
            if (lock_prepared_target(txn, target)) {
                return true;
            }
        }

        sync_messages(txn);

        if (txn.has_abort_source()) {
            return true;
        }

        return false;
    }

    enum class LockTargetKind : uint8_t { Write = 0, Delete = 1 };

    struct LockTarget {
        LockTargetKind kind;
        std::size_t index;
    };

    std::vector<LockTarget> build_lock_plan(TransactionType& txn) {
        std::vector<LockTarget> plan;
        plan.reserve(txn.writeSet.size() + txn.deleteSet.size());
        for (std::size_t i = 0; i < txn.writeSet.size(); ++i) {
            plan.push_back({LockTargetKind::Write, i});
        }
        for (std::size_t i = 0; i < txn.deleteSet.size(); ++i) {
            plan.push_back({LockTargetKind::Delete, i});
        }

        std::sort(plan.begin(), plan.end(), [&](const LockTarget& a, const LockTarget& b) {
            auto& a_key = lock_target_key(txn, a);
            auto& b_key = lock_target_key(txn, b);
            if (a_key.get_table_id() != b_key.get_table_id()) {
                return a_key.get_table_id() < b_key.get_table_id();
            }
            if (a_key.get_partition_id() != b_key.get_partition_id()) {
                return a_key.get_partition_id() < b_key.get_partition_id();
            }
            auto table = db.find_table(a_key.get_table_id(), a_key.get_partition_id());
            const int key_cmp = table->compare_key(a_key.get_key(), b_key.get_key());
            if (key_cmp != 0) {
                return key_cmp < 0;
            }
            if (a.kind != b.kind) {
                return static_cast<uint8_t>(a.kind) < static_cast<uint8_t>(b.kind);
            }
            return a.index < b.index;
        });
        return plan;
    }

    GradusHotOccColdOccRWKey& lock_target_key(TransactionType& txn, const LockTarget& target) {
        return target.kind == LockTargetKind::Write ? txn.writeSet[target.index] : txn.deleteSet[target.index];
    }

    void process_remote_work_once(TransactionType& txn) {
        if (txn.remote_request_handler) {
            txn.remote_request_handler(0);
        } else {
            __builtin_ia32_pause();
        }
    }

    template <class Metadata>
    bool wait_until_unlocked(TransactionType& txn, Metadata& metadata, std::unique_lock<Metadata>& latch) {
        while (metadata.is_row_locked()) {
            latch.unlock();
            process_remote_work_once(txn);
            if (txn.has_abort_source()) {
                return true;
            }
            latch.lock();
        }
        return false;
    }

    bool prepare_lock_ownership(TransactionType& txn, const LockTarget& target,
                                std::vector<std::unique_ptr<Message>>& messages) {
        if (txn.has_abort_source()) {
            return true;
        }
        auto& rw_key = lock_target_key(txn, target);
        if (rw_key.get_hot_entry() != nullptr || rw_key.get_write_lock_bit()) {
            return false;
        }

        auto table_id = rw_key.get_table_id();
        auto partition_id = rw_key.get_partition_id();
        auto table = db.find_table(table_id, partition_id);
        auto key = rw_key.get_key();
        auto meta = rw_key.get_meta();
        CHECK(meta != nullptr);

        const bool has_master_partition = partitioner.has_master_partition(partition_id);
        if (!has_master_partition) {
            auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
            std::unique_lock lg(rmeta);
            if (!rmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                return true;
            }
            if (rmeta.get_ownership() == GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE) {
                return false;
            }
            txn.pendingResponses++;
            txn.distributed_transaction = true;
            DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                       << ", pendingResponses: " << txn.pendingResponses;
            std::size_t primary_node_id = partitioner.master_coordinator(partition_id);
            Message& requestMessage = *messages[primary_node_id];
            rw_key.set_hotset_sample_bit();
            if (target.kind == LockTargetKind::Delete) {
                txn.network_size += GradusHotOccColdOccMessageFactory::new_delete_request_message(
                    requestMessage, *table, key, target.index);
            } else {
                txn.network_size += GradusHotOccColdOccMessageFactory::new_write_request_message(requestMessage, *table,
                                                                                                 key, target.index);
            }
            return false;
        }

        sync_messages(txn);
        if (txn.has_abort_source()) {
            return true;
        }

        auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
        std::unique_lock lg(lmeta);

        auto coordinator_id = this->context.coordinator_id;

        bool has_exclusive_ownership = [&]() -> bool {
            if (lmeta.has_ownership(coordinator_id) && lmeta.is_exclusive()) {
                return true;
            }
            if (lmeta.has_ownership(coordinator_id) && lmeta.ownership_count() == 1) {
                if (!lmeta.is_valid() || lmeta.get_pending() != 0) {
                    return false;
                }
                if (wait_until_unlocked(txn, lmeta, lg)) {
                    return false;
                }
                if (!lmeta.is_valid() || lmeta.get_pending() != 0 || !lmeta.has_ownership(coordinator_id)
                    || lmeta.ownership_count() != 1) {
                    return false;
                }
                lmeta.set_exclusive();
                return true;
            }
            if (lmeta.ownership_count() == 0) {
                if (!lmeta.is_valid() || lmeta.get_pending() != 0) {
                    return false;
                }
                if (wait_until_unlocked(txn, lmeta, lg)) {
                    return false;
                }
                if (!lmeta.is_valid() || lmeta.get_pending() != 0 || lmeta.ownership_count() != 0) {
                    return false;
                }
                lmeta.set_ownership(coordinator_id);
                lmeta.set_exclusive();
                return true;
            }
            return false;
        }();
        if (txn.has_abort_source()) {
            return true;
        }
        if (has_exclusive_ownership) {
            return false;
        }

        if (lmeta.get_pending() != 0) {
            DLOG(INFO) << "Abort transaction " << txn.transaction_id
                       << " because there is already a pending conflicting request for table_id: " << table_id
                       << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
            txn.set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
            return true;
        }
        if (lmeta.is_exclusive()) {
            txn.pendingResponses++;
            txn.distributed_transaction = true;
            DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                       << ", pendingResponses: " << txn.pendingResponses;
            std::size_t owner = lmeta.get_owner();

            CHECK(owner != context.coordinator_id);

            DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for write request from "
                       << context.coordinator_id << ", transaction " << txn.transaction_id
                       << ", key: " << table->get_plain_key(key) << ", key_offset: " << target.index;

            lmeta.inc_pending();
            Message& responseMessage = *(messages[owner]);
            GradusHotOccColdOccRequestType req_type = target.kind == LockTargetKind::Delete
                                                          ? GradusHotOccColdOccRequestType::DELETE
                                                          : GradusHotOccColdOccRequestType::WRITE;
            rw_key.set_hotset_sample_bit();
            txn.network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                responseMessage, *table, key, req_type, &lmeta, context.coordinator_id, target.index);
            return false;
        }
        if (!lmeta.has_ownership(this->context.coordinator_id) || lmeta.ownership_count() > 1) {
            txn.pendingResponses++;
            txn.distributed_transaction = true;
            DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                       << ", pendingResponses: " << txn.pendingResponses;

            std::size_t pending = 0;
            for (std::size_t node_id = 0; node_id < lmeta.ownership_size(); ++node_id) {
                if (node_id == context.coordinator_id || !lmeta.has_ownership(node_id))
                    continue;
                pending += 1;
                Message& responseMessage = *(messages[node_id]);
                GradusHotOccColdOccRequestType req_type = target.kind == LockTargetKind::Delete
                                                              ? GradusHotOccColdOccRequestType::DELETE
                                                              : GradusHotOccColdOccRequestType::WRITE;
                rw_key.set_hotset_sample_bit();
                txn.network_size += GradusHotOccColdOccMessageFactory::new_invalidate_request_message(
                    responseMessage, *table, key, req_type, &lmeta, context.coordinator_id, target.index);
            }
            CHECK(pending > 0);
            lmeta.set_pending(pending);
            CHECK(lmeta.get_pending() != 0);
        }
        return false;
    }

    bool lock_prepared_target(TransactionType& txn, const LockTarget& target) {
        auto& rw_key = lock_target_key(txn, target);
        if (rw_key.get_write_lock_bit()) {
            return false;
        }

        if (rw_key.get_hot_entry() != nullptr) {
            auto* hot_entry = rw_key.get_hot_entry();
            std::unique_lock hot_latch(hot_entry->hot_metadata());
            if (wait_until_unlocked(txn, hot_entry->hot_metadata(), hot_latch)) {
                return true;
            }
            if (!hot_entry->hot_metadata().is_valid()) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                return true;
            }
            if (!hot_entry->hot_metadata().has_ownership(this->context.coordinator_id)) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return true;
            }
            CHECK(hot_entry->hot_metadata().try_lock_row());
            rw_key.set_write_lock_bit();
            mark_matching_read_key_write_locked(txn, rw_key);
            return false;
        }

        auto table_id = rw_key.get_table_id();
        auto partition_id = rw_key.get_partition_id();
        auto table = db.find_table(table_id, partition_id);
        auto key = rw_key.get_key();
        auto meta = rw_key.get_meta();
        CHECK(meta != nullptr);

        if (partitioner.has_master_partition(partition_id)) {
            auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
            std::unique_lock lg(lmeta);
            if (!lmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                return true;
            }
            if (!(lmeta.ownership_count() == 1 && lmeta.has_ownership(this->context.coordinator_id)
                  && lmeta.is_exclusive())) {
                DLOG(INFO) << "Abort transaction " << txn.transaction_id
                           << " because prepared local ownership was lost before locking table_id: " << table_id
                           << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
                txn.set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return true;
            }
            if (wait_until_unlocked(txn, lmeta, lg)) {
                return true;
            }
            if (!lmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                return true;
            }
            if (!(lmeta.ownership_count() == 1 && lmeta.has_ownership(this->context.coordinator_id)
                  && lmeta.is_exclusive())) {
                DLOG(INFO) << "Abort transaction " << txn.transaction_id
                           << " because prepared local ownership was lost after waiting for table_id: " << table_id
                           << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
                txn.set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return true;
            }
            CHECK(lmeta.try_lock_row());
            rw_key.set_tid(lmeta.load_tid());
        } else {
            auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
            std::unique_lock lg(rmeta);
            if (!rmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                return true;
            }
            if (rmeta.get_ownership() != GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE) {
                DLOG(INFO) << "Abort transaction " << txn.transaction_id
                           << " because prepared remote ownership was lost before locking table_id: " << table_id
                           << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
                txn.set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return true;
            }
            if (wait_until_unlocked(txn, rmeta, lg)) {
                return true;
            }
            if (!rmeta.is_valid()) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                return true;
            }
            if (rmeta.get_ownership() != GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE) {
                DLOG(INFO) << "Abort transaction " << txn.transaction_id
                           << " because prepared remote ownership was lost after waiting for table_id: " << table_id
                           << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
                txn.set_abort_source(GradusHotOccColdOccAbortSource::OWNERSHIP);
                return true;
            }
            CHECK(rmeta.try_lock_row());
            rw_key.set_tid(rmeta.load_tid());
        }

        DLOG(INFO) << "Transaction " << txn.transaction_id << " has acquired lock for table_id: " << table_id
                   << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
        rw_key.set_write_lock_bit();
        mark_matching_read_key_write_locked(txn, rw_key);
        return false;
    }

    bool validate_read_set(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {
        auto& readSet = txn.readSet;
        auto& insertSet = txn.insertSet;

        ScopedTimer read_validation_timer([&](uint64_t us) { txn.record_read_validation_time(us); });
        for (auto& readKey : readSet) {
            if (readKey.get_local_index_read_bit()) {
                continue;
            }
            if (readKey.get_hot_entry() != nullptr) {
                auto* hot_entry = readKey.get_hot_entry();
                std::shared_lock lg(hot_entry->hot_metadata());
                if (!hot_entry->hot_metadata().is_valid()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (!hot_entry->hot_metadata().has_ownership(this->context.coordinator_id)) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (hot_entry->hot_metadata().load_tid() != readKey.get_tid()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (hot_entry->hot_metadata().is_row_locked() && !readKey.get_write_lock_bit()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                continue;
            }

            auto partitionId = readKey.get_partition_id();
            auto meta = readKey.get_meta();
            CHECK(meta != nullptr);

            if (partitioner.has_master_partition(partitionId)) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                std::shared_lock lg(lmeta);
                if (!lmeta.is_valid()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (!lmeta.has_ownership(this->context.coordinator_id)) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (lmeta.load_tid() != readKey.get_tid()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (lmeta.is_row_locked() && !readKey.get_write_lock_bit()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                std::shared_lock lg(rmeta);
                if (!rmeta.is_valid()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (rmeta.get_ownership() < GradusHotOccColdOccMetadataRemote::Ownership::SHARED) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (rmeta.load_tid() != readKey.get_tid()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
                if (rmeta.is_row_locked() && !readKey.get_write_lock_bit()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::READ_VALIDATION);
                    return true;
                }
            }
        }
        read_validation_timer.end();

        ScopedTimer insert_prepare_timer([&](uint64_t us) { txn.record_insert_prepare_time(us); });
        for (auto i = 0u; i < insertSet.size(); ++i) {
            auto& insertKey = insertSet[i];
            if (insertKey.get_hot_entry() != nullptr) {
                auto* hot_entry = insertKey.get_hot_entry();
                std::unique_lock hot_latch(hot_entry->hot_metadata());
                if (!hot_entry->hot_metadata().try_lock_row()) {
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::LOCK_HOTSET_INSERT);
                    return true;
                }
                if (hot_entry->hot_metadata().is_valid()) {
                    hot_entry->hot_metadata().unlock_row();
                    txn.set_abort_source(GradusHotOccColdOccAbortSource::INSERT);
                    return true;
                }
                insertKey.set_tid(hot_entry->hot_metadata().load_tid());
                insertKey.set_write_lock_bit();
            }
            auto tableId = insertKey.get_table_id();
            auto partitionId = insertKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            CHECK(insertKey.get_processed());

            if (!partitioner.has_master_partition(partitionId)) {
                auto primary_node_id = partitioner.master_coordinator(partitionId);
                txn.pendingResponses++;
                txn.distributed_transaction = true;
                Message& requestMessage = *messages[primary_node_id];
                insertKey.set_hotset_sample_bit();
                txn.network_size +=
                    GradusHotOccColdOccMessageFactory::new_insert_request_message(requestMessage, *table, insertKey.get_key(), i);
                continue;
            }
            sync_messages(txn);
            if (txn.has_abort_source()) {
                return true;
            }

            auto key = insertKey.get_key();
            auto value = insertKey.get_value();
            bool success = table->insert(key, value, true);
            if (!success) {
                txn.set_abort_source(GradusHotOccColdOccAbortSource::INSERT);
                return true;
            }

            auto [meta, data] = table->search(key);
            CHECK(meta != nullptr);
            CHECK(data != nullptr);
            insertKey.set_meta(meta);
            insertKey.set_value(data);
            insertKey.set_materialized();
        }
        sync_messages(txn);
        if (txn.has_abort_source()) {
            return true;
        }
        insert_prepare_timer.end();

        return false;
    }

    void mark_matching_read_key_write_locked(TransactionType& txn, GradusHotOccColdOccRWKey& rw_key) {
        auto read_set_pos = rw_key.get_read_set_pos();
        if (read_set_pos == -1) {
            return;
        }
        CHECK(read_set_pos < txn.readSet.size());
        txn.readSet[read_set_pos].set_write_lock_bit();
    }

    uint64_t generate_tid(TransactionType& txn) {
        auto& readSet = txn.readSet;
        auto& writeSet = txn.writeSet;
        auto& deleteSet = txn.deleteSet;

        uint64_t next_tid = 0;
        for (auto& readKey : readSet) {
            if (readKey.get_local_index_read_bit()) {
                continue;
            }
            next_tid = std::max(next_tid, readKey.get_tid());
        }
        for (auto& writeKey : writeSet) {
            next_tid = std::max(next_tid, writeKey.get_tid());
        }
        for (auto& deleteKey : deleteSet) {
            next_tid = std::max(next_tid, deleteKey.get_tid());
        }
        for (auto& insertKey : txn.insertSet) {
            if (insertKey.get_hot_entry() == nullptr) {
                continue;
            }
            next_tid = std::max(next_tid, insertKey.get_tid());
        }

        next_tid = std::max(next_tid, max_tid) + 1;
        max_tid = next_tid;
        return next_tid;
    }

    void commit_and_release_lock(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {
        ScopedTimer commit_work_timer([&](uint64_t us) { txn.record_commit_work_time(us); });
        txn.commit_tid = generate_tid(txn);

        auto& readSet = txn.readSet;
        auto& writeSet = txn.writeSet;
        auto& deleteSet = txn.deleteSet;

        for (auto i = 0u; i < readSet.size(); ++i) {
            auto& readKey = readSet[i];
            if (!readKey.get_write_lock_bit()) {
                continue;
            }

            CHECK(!(readKey.get_write_request_bit() && readKey.get_delete_request_bit()));

            if (readKey.get_write_request_bit()) {
                if (readKey.get_hot_entry() != nullptr) {
                    auto table = db.find_table(readKey.get_table_id(), readKey.get_partition_id());
                    commit_hot_write(txn, readKey, table);
                    readKey.clear_write_lock_bit();
                    continue;
                }

                auto table = db.find_table(readKey.get_table_id(), readKey.get_partition_id());
                DLOG(INFO) << "Committing write for table_id: " << readKey.get_table_id()
                           << ", partition_id: " << readKey.get_partition_id()
                           << " for transaction " << txn.transaction_id
                           << ", key: " << table->get_plain_key(readKey.get_key());
                commit_cold_write(txn, readKey, table);
                DLOG(INFO) << "Transaction " << txn.transaction_id << " has committed write for table_id: "
                           << readKey.get_table_id() << ", partition_id: " << readKey.get_partition_id()
                           << ", key: " << table->get_plain_key(readKey.get_key());
                readKey.clear_write_lock_bit();
                continue;
            }

            if (readKey.get_delete_request_bit()) {
                if (readKey.get_hot_entry() != nullptr) {
                    auto table = db.find_table(readKey.get_table_id(), readKey.get_partition_id());
                    commit_hot_delete(txn, readKey, table, messages);
                    readKey.clear_write_lock_bit();
                    continue;
                }

                auto table = db.find_table(readKey.get_table_id(), readKey.get_partition_id());
                DLOG(INFO) << "Committing delete for table_id: " << readKey.get_table_id()
                           << ", partition_id: " << readKey.get_partition_id()
                           << " for transaction " << txn.transaction_id
                           << ", key: " << table->get_plain_key(readKey.get_key());
                commit_cold_delete(txn, readKey, table, messages);
                readKey.clear_write_lock_bit();
                continue;
            }

            if (readKey.get_hot_entry() != nullptr) {
                ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
                readKey.get_hot_entry()->hot_metadata().unlock_row();
                readKey.clear_write_lock_bit();
                continue;
            }

            auto meta = readKey.get_meta();
            CHECK(meta != nullptr);
            ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
            if (partitioner.has_master_partition(readKey.get_partition_id())) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                lmeta.unlock_row();
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                rmeta.unlock_row();
            }
            readKey.clear_write_lock_bit();
        }

        for (auto i = 0u; i < writeSet.size(); ++i) {
            auto& writeKey = writeSet[i];
            if (writeKey.get_read_set_pos() != -1) {
                continue;
            }
            auto tableId = writeKey.get_table_id();
            auto partitionId = writeKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            CHECK(writeKey.get_write_lock_bit());

            if (writeKey.get_hot_entry() != nullptr) {
                commit_hot_write(txn, writeKey, table);
                continue;
            }

            // write
            DLOG(INFO) << "Committing write for table_id: " << tableId << ", partition_id: " << partitionId
                       << " for transaction " << txn.transaction_id
                       << ", key: " << table->get_plain_key(writeKey.get_key());
            commit_cold_write(txn, writeKey, table);
            DLOG(INFO) << "Transaction " << txn.transaction_id << " has committed write for table_id: " << tableId
                       << ", partition_id: " << partitionId << ", key: " << table->get_plain_key(writeKey.get_key());
        }

        for (auto i = 0u; i < deleteSet.size(); ++i) {
            auto& deleteKey = deleteSet[i];
            if (deleteKey.get_read_set_pos() != -1) {
                continue;
            }
            auto tableId = deleteKey.get_table_id();
            auto partitionId = deleteKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            CHECK(deleteKey.get_write_lock_bit());

            if (deleteKey.get_hot_entry() != nullptr) {
                commit_hot_delete(txn, deleteKey, table, messages);
                continue;
            }

            DLOG(INFO) << "Committing delete for table_id: " << tableId << ", partition_id: " << partitionId
                       << " for transaction " << txn.transaction_id
                       << ", key: " << table->get_plain_key(deleteKey.get_key());
            commit_cold_delete(txn, deleteKey, table, messages);
        }

        auto& insertSet = txn.insertSet;
        for (auto i = 0u; i < insertSet.size(); ++i) {
            auto& insertKey = insertSet[i];
            if (!insertKey.get_materialized()) {
                CHECK(false);
                continue;
            }

            auto tableId = insertKey.get_table_id();
            auto partitionId = insertKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            auto key = insertKey.get_key();
            auto meta = insertKey.get_meta();
            CHECK(meta == insertKey.get_meta());
            CHECK(meta != nullptr) << "Metadata should have been created for the inserted record.";

            if (partitioner.has_master_partition(partitionId)) {
                auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
                lmeta.store_tid(txn.commit_tid);
                lmeta.set_valid(true);
                auto row_data = table->search_value(key);
                CHECK(row_data != nullptr);
                GradusHotOccColdOccHelper::clwb(row_data, table->value_size());
                write_back_timer.end();
            } else {
                auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);

                ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
                const void* row_data = nullptr;
                table->update(key, insertKey.get_value(),
                              [&](const void*, const void* current_value) { row_data = current_value; });
                CHECK(row_data != nullptr);
                GradusHotOccColdOccHelper::clwb(row_data, table->value_size());
                rmeta.store_tid(txn.commit_tid);
                rmeta.set_valid(true);
                write_back_timer.end();
            }

            if (insertKey.get_hot_entry() != nullptr) {
                commit_hot_insert(txn, insertKey, table);
            }
        }

        sync_messages(txn);

        DLOG(INFO) << "Transaction " << txn.transaction_id << " has committed and released all locks.";
    }

    void commit_hot_write(TransactionType& txn, GradusHotOccColdOccRWKey& writeKey, ITable* table) {
        auto* hot_entry = writeKey.get_hot_entry();
        CHECK(hot_entry != nullptr);
        CHECK(writeKey.get_write_lock_bit());
        CHECK(hot_entry->hot_metadata().is_row_locked());
        auto* data = hot_entry->value;
        CHECK(data != nullptr);

        {
            ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
            std::memcpy(data, writeKey.get_value(), table->value_size());
            GradusHotOccColdOccHelper::clwb(data, table->value_size());
        }
        {
            ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
            auto& hot_metadata = hot_entry->hot_metadata();
            std::unique_lock hot_latch(hot_metadata);
            hot_metadata.set_valid(true);
            hot_metadata.clear_ownership();
            hot_metadata.set_ownership(context.coordinator_id);
            hot_metadata.store_tid(txn.commit_tid);
            hot_metadata.unlock_row();
        }
    }

    void commit_cold_write(TransactionType& txn, GradusHotOccColdOccRWKey& writeKey, ITable* table) {
        auto partitionId = writeKey.get_partition_id();
        auto meta = writeKey.get_meta();
        CHECK(meta != nullptr);

        if (partitioner.has_master_partition(partitionId)) {
            auto key = writeKey.get_key();
            auto value = writeKey.get_value();
            auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);

            CHECK(lmeta.is_row_locked());

            ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
            const void* row_data = nullptr;
            table->update(key, value, [&](const void*, const void* current_value) { row_data = current_value; });
            CHECK(row_data != nullptr);
            GradusHotOccColdOccHelper::clwb(row_data, table->value_size());
            write_back_timer.end();

            ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
            lmeta.store_tid(txn.commit_tid);
            lmeta.unlock_row();
            unlock_timer.end();
        } else {
            auto key = writeKey.get_key();
            auto value = writeKey.get_value();
            auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);

            CHECK(rmeta.is_row_locked());

            ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
            const void* row_data = nullptr;
            table->update(key, value, [&](const void*, const void* current_value) { row_data = current_value; });
            CHECK(row_data != nullptr);
            GradusHotOccColdOccHelper::clwb(row_data, table->value_size());
            write_back_timer.end();

            ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
            rmeta.store_tid(txn.commit_tid);
            rmeta.unlock_row();
            unlock_timer.end();
        }
    }

    void commit_hot_delete(TransactionType& txn, GradusHotOccColdOccRWKey& deleteKey, ITable* table,
                           std::vector<std::unique_ptr<Message>>& messages) {
        auto* hot_entry = deleteKey.get_hot_entry();
        CHECK(hot_entry != nullptr);
        CHECK(deleteKey.get_write_lock_bit());
        CHECK(hot_entry->hot_metadata().is_row_locked());

        {
            ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
            hot_entry->value = nullptr;

            auto key = deleteKey.get_key();
            auto [meta, data] = table->search(key);
            if (meta != nullptr && data != nullptr) {
                if (partitioner.has_master_partition(table->partitionID())) {
                    auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);
                    lmeta.set_valid(false);
                    lmeta.store_tid(txn.commit_tid);
                    table->remove(key);
                    context.global_ebr_meta->add_retired_object(meta, sizeof(GradusHotOccColdOccMetadataLocal), CXLCCType::SWcc);
                    context.global_ebr_meta->add_retired_object(data, table->value_size(), CXLCCType::SWcc);
                } else {
                    auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
                    rmeta.set_valid(false);
                    table->remove(key);
                    context.global_ebr_meta->add_retired_object(meta, sizeof(GradusHotOccColdOccMetadataRemote), CXLCCType::SWcc);
                    std::size_t primary_node_id = partitioner.master_coordinator(table->partitionID());
                    Message& removeMessage = *messages[primary_node_id];
                    txn.pendingResponses++;
                    txn.distributed_transaction = true;
                    deleteKey.set_hotset_sample_bit();
                    txn.network_size += GradusHotOccColdOccMessageFactory::new_remove_request_message(removeMessage, *table, key);
                }
            }
        }
        {
            ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
            auto& hot_metadata = hot_entry->hot_metadata();
            std::unique_lock hot_latch(hot_metadata);
            hot_metadata.set_valid(false);
            hot_metadata.clear_ownership();
            hot_metadata.store_tid(txn.commit_tid);
            hot_metadata.unlock_row();
        }
    }

    void commit_cold_delete(TransactionType& txn, GradusHotOccColdOccRWKey& deleteKey, ITable* table,
                            std::vector<std::unique_ptr<Message>>& messages) {
        auto partitionId = deleteKey.get_partition_id();
        if (partitioner.has_master_partition(partitionId)) {
            auto key = deleteKey.get_key();
            auto meta = deleteKey.get_meta();
            auto data = deleteKey.get_value();
            CHECK(meta != nullptr);
            CHECK(data != nullptr);
            auto& lmeta = *static_cast<GradusHotOccColdOccMetadataLocal*>(meta);

            ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
            table->remove(key);
            context.global_ebr_meta->add_retired_object(meta, sizeof(GradusHotOccColdOccMetadataLocal), CXLCCType::SWcc);
            context.global_ebr_meta->add_retired_object(data, table->value_size(), CXLCCType::SWcc);
            write_back_timer.end();

            ScopedTimer unlock_timer([&](uint64_t us) { txn.record_commit_unlock_time(us); });
            lmeta.set_valid(false);
            lmeta.store_tid(txn.commit_tid);
            lmeta.unlock_row();
            unlock_timer.end();
        } else {
            auto key = deleteKey.get_key();
            auto meta = deleteKey.get_meta();
            CHECK(meta != nullptr);
            auto& rmeta = *static_cast<GradusHotOccColdOccMetadataRemote*>(meta);
            CHECK(rmeta.is_row_locked());

            ScopedTimer write_back_timer([&](uint64_t us) { txn.record_commit_write_back_time(us); });
            rmeta.set_valid(false);
            rmeta.unlock_row();
            table->remove(key);
            context.global_ebr_meta->add_retired_object(meta, sizeof(GradusHotOccColdOccMetadataRemote), CXLCCType::SWcc);
            std::size_t primary_node_id = partitioner.master_coordinator(partitionId);
            Message& removeMessage = *messages[primary_node_id];
            txn.pendingResponses++;
            txn.distributed_transaction = true;
            deleteKey.set_hotset_sample_bit();
            txn.network_size += GradusHotOccColdOccMessageFactory::new_remove_request_message(removeMessage, *table, key);
            write_back_timer.end();
        }
    }

    void commit_hot_insert(TransactionType& txn, GradusHotOccColdOccRWKey& insertKey, ITable* table) {
        auto* hot_entry = insertKey.get_hot_entry();
        CHECK(hot_entry != nullptr);
        CHECK(insertKey.get_write_lock_bit());

        auto [meta, data] = table->search(insertKey.get_key());
        CHECK(meta != nullptr && data != nullptr);
        hot_entry->value = data;
        GradusHotOccColdOccHelper::clwb(data, table->value_size());
        {
            auto& hot_metadata = hot_entry->hot_metadata();
            std::unique_lock hot_latch(hot_metadata);
            hot_metadata.set_valid(true);
            hot_metadata.clear_ownership();
            hot_metadata.set_ownership(context.coordinator_id);
            hot_metadata.store_tid(txn.commit_tid);
            hot_metadata.unlock_row();
        }
    }

    void sync_messages(TransactionType& txn, bool wait_response = true) {
        ScopedTimer remote_timer([&](uint64_t us) { txn.record_remote_work_time(us); });

        DLOG(INFO) << "Flushing messages for transaction " << txn.transaction_id;
        txn.message_flusher();
        if (wait_response && txn.pendingResponses > 0) {
            DLOG(INFO) << "Transaction " << txn.transaction_id
                       << " start waiting for responses. Pending responses: " << txn.pendingResponses;
            while (txn.pendingResponses > 0) {
                txn.remote_request_handler(0);
            }
            DLOG(INFO) << "Transaction " << txn.transaction_id << " finished waiting for responses.";
        }
    }

    const DatabaseType& db;
    const ContextType& context;
    const Partitioner& partitioner;
    uint64_t max_tid = 0;
};
} // namespace star
