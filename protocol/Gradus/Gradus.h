#pragma once

#include "benchmark/tpcc/Schema.h"
#include "common/Message.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/Gradus/GradusMessage.h"
#include "protocol/Gradus/GradusMetadata.h"
#include "protocol/Gradus/GradusRWKey.h"
#include "protocol/Gradus/GradusTransaction.h"

#include <algorithm>
#include <bits/ranges_util.h>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <glog/logging.h>

#include <chrono>
#include <mutex>
#include <thread>
#include <tuple>
#include <unistd.h>
#include <vector>

namespace star {

template <class Database> class Gradus {
  public:
    using DatabaseType = Database;
    using ContextType = typename DatabaseType::ContextType;
    using MessageType = GradusMessage;
    using TransactionType = GradusTransaction;

    using MessageFactoryType = GradusMessageFactory;
    using MessageHandlerType = GradusMessageHandler;

    Gradus(DatabaseType& db, const ContextType& context, const Partitioner& partitioner)
        : db(db), context(context), partitioner(partitioner) {}

    void abort(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {

        sync_messages(txn);

        if (txn.abort_insert) {
            DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to insert failure.";
        } else if (txn.abort_lock) {
            DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to lock acquisition failure.";
        } else if (txn.abort_read_validation) {
            DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to read validation failure.";
        } else if (txn.abort_ownership) {
            DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to ownership failure.";
        } else if (txn.abort_delete) {
            DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to delete failure.";
        } else {
            DLOG(INFO) << "Aborting transaction " << txn.transaction_id << " due to unknown reason.";
        }

        auto& writeSet = txn.writeSet;
        auto& readSet = txn.readSet;
        auto& insertSet = txn.insertSet;
        auto& deleteSet = txn.deleteSet;

        // Correctness check: every key in the read set that has its write lock bit set must also be in the write set
        for (auto readKey : readSet) {
            if (readKey.get_write_lock_bit()) {
                DCHECK(std::ranges::find_if(writeSet,
                                            [&](const auto& wkey) { return wkey.get_key() == readKey.get_key(); })
                       != writeSet.end());
            }
        }

        // rollback inserts
        for (auto i = 0u; i < insertSet.size(); i++) {
            auto& insertKey = insertSet[i];

            if (!insertKey.get_processed())
                continue;

            auto tableId = insertKey.get_table_id();
            auto partitionId = insertKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = insertKey.get_key();
            auto [meta, data] = table->search(key);

            if (partitioner.has_master_partition(partitionId)) {
                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                auto ccmeta = lmeta->cc_meta;
                table->remove(key);
                if (insertKey.get_write_lock_bit()) {
                    GradusHelper::write_unlock(lmeta);
                }

                context.global_ebr_meta->add_retired_object(lmeta, sizeof(GradusMetadataLocal));
                context.global_ebr_meta->add_retired_object(ccmeta, sizeof(CCMetadata));
                context.global_ebr_meta->add_retired_object(data, table->value_size());
            } else {
                // does not support remote insert & delete
                CHECK(false) << "Remote insert is not supported yet.";
            }
        }

        // release locks
        for (auto i = 0u; i < writeSet.size(); i++) {
            auto& writeKey = writeSet[i];
            // only unlock locked records
            if (!writeKey.get_write_lock_bit())
                continue;

            auto tableId = writeKey.get_table_id();
            auto partitionId = writeKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = writeKey.get_key();
            auto [meta, data] = table->search(key);

            CHECK(meta != nullptr && data != nullptr)
                << "Meta should not be null when releasing lock for key: " << table->get_plain_key(key);

            if (partitioner.has_master_partition(partitionId)) {
                GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta);
                GradusHelper::write_unlock(lmeta);
            } else {
                GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);
                GradusHelper::remote_write_unlock(rmeta);
            }
        }
        for (auto i = 0u; i < deleteSet.size(); i++) {
            auto& deleteKey = deleteSet[i];
            // only unlock locked records
            if (!deleteKey.get_write_lock_bit())
                continue;
            auto tableId = deleteKey.get_table_id();
            auto partitionId = deleteKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = deleteKey.get_key();
            auto [meta, data] = table->search(key);

            CHECK(meta != nullptr && data != nullptr)
                << "Meta should not be null when releasing lock for key: " << table->get_plain_key(key);

            if (partitioner.has_master_partition(partitionId)) {
                GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta);
                GradusHelper::write_unlock(lmeta);
            } else {
                GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);
                GradusHelper::remote_write_unlock(rmeta);
            }
        }
    }

    bool commit(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {
        DLOG(INFO) << "Trying to commit transaction " << txn.transaction_id;

        if (acquire_write_locks(txn, messages)) {
            abort(txn, messages);
            return false;
        }

        DLOG(INFO) << "Transaction " << txn.transaction_id << " has acquired all locks.";

        if (validate_read_set(txn)) {
            abort(txn, messages);
            return false;
        }

        DLOG(INFO) << "Transaction " << txn.transaction_id << " has validated read set.";

        commit_and_release_lock(txn);

        DLOG(INFO) << "Transaction " << txn.transaction_id << " committed successfully.";
        return true;
    }

  private:
    // if any lock fails, return true, indicating abort
    bool acquire_write_locks(TransactionType& txn, std::vector<std::unique_ptr<Message>>& messages) {
        auto& readSet = txn.readSet;
        auto& writeSet = txn.writeSet;
        auto& insertSet = txn.insertSet;
        auto& deleteSet = txn.deleteSet;
        auto& scanSet = txn.scanSet;

        if (lock_set(txn, writeSet, false, messages) || lock_set(txn, insertSet, false, messages)
            || lock_set(txn, deleteSet, true, messages)) {
            txn.abort_lock = true;
            return true;
        }

        sync_messages(txn);

        if (txn.abort_lock || txn.abort_ownership) {
            return true;
        }

        return false;
    }

    bool validate_read_set(TransactionType& txn) {
        auto& readSet = txn.readSet;
        auto& writeSet = txn.writeSet;
        auto& deleteSet = txn.deleteSet;

        txn.commit_ts = calculate_commit_ts(txn);

        for (auto& readKey : readSet) {

            if (readKey.get_local_index_read_bit()) {
                continue;
            }

            if (readKey.get_rts() >= txn.commit_ts) {
                continue;
            }

            auto key = readKey.get_key();
            auto tableId = readKey.get_table_id();
            auto partitionId = readKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            // TODO optimization: we can cache the metadata during execution, so we do not need to search again during
            // validation
            auto meta = table->search_metadata(key);

            if (meta == nullptr) {
                // the record is deleted by other transaction after we read it, so we abort
                txn.abort_read_validation = true;
                return true;
            }

            bool is_key_in_write_set =
                std::ranges::find_if(writeSet,
                                     [&](const auto& wkey) { return table->compare_key(wkey.get_key(), key) == 0; })
                != writeSet.end();
            bool is_key_in_delete_set =
                std::ranges::find_if(deleteSet,
                                     [&](const auto& dkey) { return table->compare_key(dkey.get_key(), key) == 0; })
                != deleteSet.end();

            if (partitioner.has_master_partition(partitionId)) {
                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                std::lock_guard lg(lmeta->latch);
                if (!lmeta->has_ownership(this->context.coordinator_id)) {
                    // the record is writeten by other transaction after we read it, so we abort
                    txn.abort_read_validation = true;
                    return true;
                }
                if (lmeta->cc_meta->wts != readKey.get_wts()) {
                    // the record is writeten by other transaction after we read it, so we abort
                    txn.abort_read_validation = true;
                    return true;
                }
                if (lmeta->cc_meta->rts < txn.commit_ts && lmeta->lock.is_locked() && (!is_key_in_write_set
                    && !is_key_in_delete_set)) {
                    // the record is being locked by other transaction, so we abort
                    txn.abort_read_validation = true;
                    return true;
                }
                lmeta->cc_meta->rts = std::max(lmeta->cc_meta->rts, txn.commit_ts);
            } else {
                auto rmeta = static_cast<GradusMetadataRemote*>(meta);
                std::lock_guard lg(rmeta->latch);
                if (rmeta->ownership < GradusMetadataRemote::Ownership::SHARED) {
                    txn.abort_read_validation = true;
                    return true;
                }
                if (rmeta->cc_meta->wts != readKey.get_wts()) {
                    txn.abort_read_validation = true;
                    return true;
                }
                if (rmeta->cc_meta->rts < txn.commit_ts && rmeta->lock.is_locked() && !is_key_in_write_set
                    && !is_key_in_delete_set) {
                    txn.abort_read_validation = true;
                    return true;
                }
                rmeta->cc_meta->rts = std::max(rmeta->cc_meta->rts, txn.commit_ts);
            }
        }
        return false;
    }

    bool has_exclusive_ownership(uint64_t partition_id, void* meta) {
        if (partitioner.has_master_partition(partition_id)) {
            auto lmeta = static_cast<GradusMetadataLocal*>(meta);
            auto coordinator_id = this->context.coordinator_id;
            if (lmeta->has_ownership(coordinator_id) && !lmeta->is_shared) {
                return true;
            }
            if (lmeta->has_ownership(coordinator_id) && lmeta->ownership.count() == 1 && lmeta->pending == 0) {
                // if there is no other sharer, we can directly upgrade to exclusive ownership without sending
                // invalidation messages
                lmeta->is_shared = false;
                return true;
            }
            if (lmeta->ownership.count() == 0 && lmeta->pending == 0) {
                // if there is no current owner, we can directly acquire the ownership without sending
                // invalidation messages
                lmeta->is_shared = false;
                lmeta->ownership.set(coordinator_id);
                return true;
            }
            return false;
        } else {
            auto rmeta = static_cast<GradusMetadataRemote*>(meta);
            return rmeta->ownership == GradusMetadataRemote::Ownership::EXCLUSIVE
                   && rmeta->state == GradusMetadataRemote::State::GROWING;
        }
    }

    bool lock_set(TransactionType& txn, std::vector<GradusRWKey>& set, bool for_delete,
                  std::vector<std::unique_ptr<Message>>& messages) {
        if (txn.abort_lock || txn.abort_ownership) {
            return true;
        }
        for (auto i = 0; i < set.size(); ++i) {
            auto& rw_key = set[i];
            auto table_id = rw_key.get_table_id();
            auto partition_id = rw_key.get_partition_id();
            auto key = rw_key.get_key();

            if (rw_key.get_write_lock_bit()) {
                continue;
            }

            // get write ownership and lock the record
            auto table = db.find_table(table_id, partition_id);
            auto row = table->search(key);
            auto meta = std::get<0>(row);
            auto data = std::get<1>(row);

            bool has_master_partition = partitioner.has_master_partition(partition_id);

            if (meta == nullptr || data == nullptr) {
                if(has_master_partition) {
                    // the record has been deleted by other transaction, so we abort
                    txn.abort_lock = true;
                    return true;
                }
                txn.pendingResponses++;
                DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                           << ", pendingResponses: " << txn.pendingResponses;
                std::size_t primary_node_id = partitioner.master_coordinator(partition_id);
                Message& requestMessage = *messages[primary_node_id];
                if (for_delete) {
                    GradusMessageFactory::new_delete_request_message(requestMessage, *table, key, i);
                } else {
                    GradusMessageFactory::new_write_request_message(requestMessage, *table, key, i);
                }
                continue;
            }

            CHECK(meta != nullptr && data != nullptr);

            auto& latch = has_master_partition ? static_cast<GradusMetadataLocal*>(meta)->latch
                                               : static_cast<GradusMetadataRemote*>(meta)->latch;

            std::lock_guard lg(latch);

            if (!has_exclusive_ownership(partition_id, meta)) {
                if (!has_master_partition) {
                    auto rmeta = static_cast<GradusMetadataRemote*>(meta);
                    if (rmeta->state == GradusMetadataRemote::State::SHRINK_FOR_EXCLUSIVE
                        || rmeta->state == GradusMetadataRemote::State::SHRINK_FOR_SHARED) {
                        txn.abort_ownership = true;
                        return true;
                    }
                    txn.pendingResponses++;
                    DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                               << ", pendingResponses: " << txn.pendingResponses;
                    std::size_t primary_node_id = partitioner.master_coordinator(partition_id);
                    Message& requestMessage = *messages[primary_node_id];
                    if (for_delete) {
                        GradusMessageFactory::new_delete_request_message(requestMessage, *table, key, i);
                    } else {
                        GradusMessageFactory::new_write_request_message(requestMessage, *table, key, i);
                    }
                    continue;
                }

                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                if (lmeta->pending != 0) {
                    // TODO: we can optimize this by preemptible ownership
                    DLOG(INFO) << "Abort transaction " << txn.transaction_id
                               << " because there is already a pending conflicting request for table_id: " << table_id
                               << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
                    txn.abort_ownership = true;
                    return true;
                }

                if (!lmeta->is_shared) {
                    txn.pendingResponses++;
                    DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                               << ", pendingResponses: " << txn.pendingResponses;
                    std::size_t owner = lmeta->get_owner();

                    CHECK(owner != context.coordinator_id)
                        << "The requester is the owner, but the line is not shared. This should never happen."
                        << lmeta->ownership;

                    DLOG(INFO) << "Executor sending invalidate request to owner " << owner << " for write request from "
                               << context.coordinator_id << ", transaction " << txn.transaction_id
                               << ", key: " << table->get_plain_key(key) << ", key_offset: " << i;

                    lmeta->pending += 1;
                    Message& responseMessage = *(messages[owner]);
                    RequestType req_type = for_delete ? RequestType::DELETE : RequestType::WRITE;
                    GradusMessageFactory::new_invalidate_request_message(responseMessage, *table, key, req_type, lmeta,
                                                                         context.coordinator_id, i);
                    continue;
                }

                if (!lmeta->has_ownership(this->context.coordinator_id) || lmeta->ownership.count() > 1) {
                    txn.pendingResponses++;
                    DLOG(INFO) << "pending responses incremented for transaction " << txn.transaction_id
                               << ", pendingResponses: " << txn.pendingResponses;

                    for (std::size_t node_id = 0; node_id < lmeta->ownership.size(); ++node_id) {
                        if (node_id == context.coordinator_id || !lmeta->has_ownership(node_id))
                            continue;
                        lmeta->pending += 1;
                        Message& responseMessage = *(messages[node_id]);
                        RequestType req_type = for_delete ? RequestType::DELETE : RequestType::WRITE;
                        GradusMessageFactory::new_invalidate_request_message(responseMessage, *table, key, req_type,
                                                                             lmeta, context.coordinator_id, i);
                    }
                    CHECK(lmeta->pending != 0);

                    continue;
                }

                CHECK(false) << "Never reach here";
            }

            bool lock_success = [&]() {
                if (has_master_partition) {
                    GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta);
                    return GradusHelper::write_lock_latched(lmeta);
                } else {
                    GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);
                    return GradusHelper::remote_write_lock_latched(rmeta);
                }
            }();
            if (!lock_success) {
                DLOG(INFO) << "Abort transaction " << txn.transaction_id
                           << " because failed to acquire write lock for table_id: " << table_id
                           << ", partition_id: " << partition_id << ", key: " << table->get_plain_key(key);
                txn.abort_lock = true;
                return true;
            }
            rw_key.set_write_lock_bit();
        }
        return false;
    }

    uint64_t calculate_commit_ts(TransactionType& txn) {
        auto& readSet = txn.readSet;
        auto& writeSet = txn.writeSet;
        auto& insertSet = txn.insertSet;
        auto& deleteSet = txn.deleteSet;
        uint64_t commit_ts = 0;
        for (auto& readKey : readSet) {
            if (readKey.get_local_index_read_bit()) {
                continue;
            }
            if (std::ranges::find_if(writeSet, [&](const auto& wkey) { return wkey.get_key() == readKey.get_key(); })
                != writeSet.end()) {
                // if the key is in the write set the read key's rts/wts won't affect the commit timestamp
                continue;
            }
            auto wts = readKey.get_wts();
            commit_ts = std::max(commit_ts, wts);
        }
        for (auto& writeKey : writeSet) {
            auto tableId = writeKey.get_table_id();
            auto partitionId = writeKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = writeKey.get_key();

            auto meta = table->search_metadata(key);
            CCMetadata* cc_meta = nullptr;
            if (partitioner.has_master_partition(partitionId)) {
                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                cc_meta = lmeta->cc_meta;
            } else {
                auto rmeta = static_cast<GradusMetadataRemote*>(meta);
                cc_meta = rmeta->cc_meta;
            }

            auto rts = cc_meta->rts;
            commit_ts = std::max(commit_ts, rts + 1);
        }
        for (auto& insertKey : insertSet) {
            auto tableId = insertKey.get_table_id();
            auto partitionId = insertKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = insertKey.get_key();

            auto meta = table->search_metadata(key);
            CCMetadata* cc_meta = nullptr;
            if (partitioner.has_master_partition(partitionId)) {
                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                cc_meta = lmeta->cc_meta;
            } else {
                auto rmeta = static_cast<GradusMetadataRemote*>(meta);
                cc_meta = rmeta->cc_meta;
            }

            auto rts = cc_meta->rts;
            commit_ts = std::max(commit_ts, rts + 1);
        }
        for (auto& deleteKey : deleteSet) {
            auto tableId = deleteKey.get_table_id();
            auto partitionId = deleteKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);
            auto key = deleteKey.get_key();

            auto meta = table->search_metadata(key);
            CCMetadata* cc_meta = nullptr;
            if (partitionId == txn.partition_id) {
                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                cc_meta = lmeta->cc_meta;
            } else {
                auto rmeta = static_cast<GradusMetadataRemote*>(meta);
                cc_meta = rmeta->cc_meta;
            }

            auto rts = cc_meta->rts;
            commit_ts = std::max(commit_ts, rts + 1);
        }
        return commit_ts;
    }

    void commit_and_release_lock(TransactionType& txn) {
        auto& writeSet = txn.writeSet;

        for (auto i = 0u; i < writeSet.size(); ++i) {
            auto& writeKey = writeSet[i];
            auto tableId = writeKey.get_table_id();
            auto partitionId = writeKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            CHECK(writeKey.get_write_lock_bit()) << " Key: " << table->get_plain_key(writeKey.get_key());

            auto meta = table->search_metadata(writeKey.get_key());
            CHECK(meta != nullptr);

            // write
            DLOG(INFO) << "Committing write for table_id: " << tableId << ", partition_id: " << partitionId
                       << " for transaction " << txn.transaction_id
                       << ", key: " << table->get_plain_key(writeKey.get_key());
            if (partitioner.has_master_partition(partitionId)) {
                auto key = writeKey.get_key();
                auto value = writeKey.get_value();
                GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta);

                DCHECK(lmeta->has_ownership(this->context.coordinator_id) && lmeta->is_shared == false)
                    << "The transaction should have ownership before committing.";
                DCHECK(!std::unique_lock(lmeta->lock, std::try_to_lock).owns_lock())
                    << "The record should be locked by the transaction before committing.";

                table->update(key, value);

                {
                    std::lock_guard lg(lmeta->latch);
                    lmeta->cc_meta->wts = txn.commit_ts;
                    lmeta->cc_meta->wts = txn.commit_ts;
                    GradusHelper::write_unlock_latched(lmeta);
                }
            } else {
                auto key = writeKey.get_key();
                auto value = writeKey.get_value();
                GradusMetadataRemote* rmeta = static_cast<GradusMetadataRemote*>(meta);

                DCHECK(rmeta->ownership == GradusMetadataRemote::Ownership::EXCLUSIVE)
                    << "The transaction should have ownership before committing.";
                DCHECK(!std::unique_lock(rmeta->lock, std::try_to_lock).owns_lock())
                    << "The record should be locked by the transaction before committing.";

                table->update(key, value);

                {
                    std::lock_guard lg(rmeta->latch);
                    rmeta->cc_meta->wts = txn.commit_ts;
                    rmeta->cc_meta->wts = txn.commit_ts;
                    GradusHelper::remote_write_unlock_latched(rmeta);
                }
            }
        }

        auto& insertSet = txn.insertSet;
        for (auto i = 0u; i < insertSet.size(); ++i) {
            auto& insertKey = insertSet[i];
            auto tableId = insertKey.get_table_id();
            auto partitionId = insertKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            CHECK(insertKey.get_write_lock_bit()) << " Key: " << table->get_plain_key(insertKey.get_key());

            auto meta = table->search_metadata(insertKey.get_key());

            DLOG(INFO) << "Committing insert for table_id: " << tableId << ", partition_id: " << partitionId
                       << " for transaction " << txn.transaction_id
                       << ", key: " << table->get_plain_key(insertKey.get_key());
            if (partitioner.has_master_partition(partitionId)) {
                auto key = insertKey.get_key();
                auto meta = table->search_metadata(key);
                CHECK(meta != nullptr) << "Metadata should have been created for the inserted record.";
                GradusMetadataLocal* lmeta = static_cast<GradusMetadataLocal*>(meta);
                {
                    std::lock_guard lg(lmeta->latch);
                    lmeta->is_valid = true;
                    lmeta->cc_meta->rts = txn.commit_ts;
                    lmeta->cc_meta->wts = txn.commit_ts;
                    GradusHelper::write_unlock_latched(lmeta);
                }
            } else {
                CHECK(false) << "Remote insert is not implemented yet.";
            }
        }

        auto& deleteSet = txn.deleteSet;
        for (auto i = 0u; i < deleteSet.size(); ++i) {
            auto& deleteKey = deleteSet[i];
            auto tableId = deleteKey.get_table_id();
            auto partitionId = deleteKey.get_partition_id();
            auto table = db.find_table(tableId, partitionId);

            CHECK(deleteKey.get_write_lock_bit()) << " Key: " << table->get_plain_key(deleteKey.get_key());

            DLOG(INFO) << "Committing delete for table_id: " << tableId << ", partition_id: " << partitionId
                       << " for transaction " << txn.transaction_id
                       << ", key: " << table->get_plain_key(deleteKey.get_key());
            if (partitioner.has_master_partition(partitionId)) {
                auto key = deleteKey.get_key();
                auto [meta, data] = table->search(key);
                CHECK(meta != nullptr) << "Metadata should exist for the deleted record.";
                auto lmeta = static_cast<GradusMetadataLocal*>(meta);
                auto ccmeta = lmeta->cc_meta;

                table->remove(key);
                {
                    std::lock_guard lg(lmeta->latch);
                    lmeta->is_valid = false;
                    lmeta->cc_meta->rts = txn.commit_ts;
                    lmeta->cc_meta->wts = txn.commit_ts;
                    GradusHelper::write_unlock_latched(lmeta);
                }

                context.global_ebr_meta->add_retired_object(lmeta, sizeof(GradusMetadataLocal));
                context.global_ebr_meta->add_retired_object(ccmeta, sizeof(CCMetadata));
                context.global_ebr_meta->add_retired_object(data, table->value_size());

            } else {
                CHECK(false) << "Remote delete is not implemented yet.";
            }
        }
        DLOG(INFO) << "Transaction " << txn.transaction_id << " has committed and released all locks.";
    }

    void sync_messages(TransactionType& txn, bool wait_response = true) {
        DLOG(INFO) << "Flushing messages for transaction " << txn.transaction_id;
        txn.message_flusher();
        if (wait_response) {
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
};

} // namespace star