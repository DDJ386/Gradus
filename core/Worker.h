//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include "common/LockfreeQueue.h"
#include "common/Message.h"
#include <atomic>
#include <glog/logging.h>
#include <queue>

namespace star {

class Worker {
  public:
    Worker(std::size_t coordinator_id, std::size_t id) : coordinator_id(coordinator_id), id(id) {
        n_commit.store(0);
        n_abort_no_retry.store(0);
        n_abort_lock.store(0);
        n_abort_read_validation.store(0);
        n_local.store(0);
        n_si_in_serializable.store(0);
        n_network_size.store(0);
    }

    virtual ~Worker() = default;

    virtual void start() = 0;

    virtual void onExit() {}

    virtual void start_hstore_master() {}

    virtual void push_master_special_message(Message* message) {}

    virtual Message* pop_master_message() { return nullptr; }

    virtual void push_master_message(Message* message) {}

    virtual void push_message(Message* message) = 0;

    virtual void push_replica_message(Message* message) = 0;

    virtual Message* pop_message() = 0;

    void record_transaction_runtime_stats(uint64_t local_work_time, uint64_t remote_work_time) {
        last_window_local_work_time.fetch_add(local_work_time);
        last_window_remote_work_time.fetch_add(remote_work_time);
    }

    template <class Transaction> void record_gradus_transaction_stats(Transaction& txn) {
        record_transaction_runtime_stats(txn.get_local_work_time(), txn.get_remote_work_time());
        last_window_local_process_time.fetch_add(txn.get_local_process_time());

        last_window_gradus_commit_acquire_lock_time.fetch_add(txn.get_commit_acquire_lock_time());
        last_window_gradus_read_validation_time.fetch_add(txn.get_read_validation_time());
        last_window_gradus_insert_prepare_time.fetch_add(txn.get_insert_prepare_time());
        last_window_gradus_commit_work_time.fetch_add(txn.get_commit_work_time());
        last_window_gradus_commit_write_back_time_ns.fetch_add(txn.get_commit_write_back_time_ns());
        last_window_gradus_commit_unlock_time_ns.fetch_add(txn.get_commit_unlock_time_ns());
        last_window_gradus_commit_prepare_time.fetch_add(txn.get_commit_prepare_time());
        last_window_gradus_commit_persistence_time.fetch_add(txn.get_commit_persistence_time());
        last_window_gradus_commit_replication_time.fetch_add(txn.get_commit_replication_time());
        last_window_gradus_stall_time.fetch_add(txn.get_stall_time());
        last_window_gradus_handle_request_time.fetch_add(txn.get_handle_request_time());
        last_window_gradus_allocate_value_buffer_time_ns.fetch_add(txn.get_allocate_value_buffer_time_ns());
    }

  public:
    std::size_t coordinator_id;
    std::size_t id;
    std::atomic<uint64_t> n_commit, n_abort_no_retry, n_abort_lock, n_abort_read_validation, n_abort_insert,
        n_abort_delete, n_abort_ownership, n_local, n_si_in_serializable, n_network_size,
        n_distributed_transaction{0};

    std::atomic<uint64_t> n_failed_write_lock{0}, n_failed_read_lock{0}, n_failed_no_cmd{0}, n_failed_cmd_not_ready{0};

    std::atomic<uint64_t> n_gradus_abort_lock_hotset_read{0}, n_gradus_abort_lock_hotset_write{0},
        n_gradus_abort_lock_hotset_insert{0}, n_gradus_abort_lock_commit_local{0}, n_gradus_abort_lock_commit_remote{0},
        n_gradus_abort_lock_write_response{0}, n_gradus_abort_lock_delete_response{0},
        n_gradus_abort_lock_invalidate_response{0}, n_gradus_abort_lock_acquire_ownership{0},
        n_gradus_abort_lock_acquire_unknown{0}, n_gradus_abort_lock_unknown{0};

    std::atomic<uint64_t> last_window_persistence_latency{0};
    std::atomic<uint64_t> last_window_txn_latency{0};
    std::atomic<uint64_t> last_window_queued_lock_req_latency{0};
    std::atomic<uint64_t> last_window_lock_req_latency{0};
    std::atomic<uint64_t> last_window_active_txns{0};
    std::atomic<uint64_t> last_window_local_work_time{0};
    std::atomic<uint64_t> last_window_local_process_time{0};
    std::atomic<uint64_t> last_window_remote_work_time{0};
    std::atomic<uint64_t> last_window_gradus_commit_acquire_lock_time{0};
    std::atomic<uint64_t> last_window_gradus_read_validation_time{0};
    std::atomic<uint64_t> last_window_gradus_insert_prepare_time{0};
    std::atomic<uint64_t> last_window_gradus_commit_work_time{0};
    std::atomic<uint64_t> last_window_gradus_commit_write_back_time_ns{0};
    std::atomic<uint64_t> last_window_gradus_commit_unlock_time_ns{0};
    std::atomic<uint64_t> last_window_gradus_commit_prepare_time{0};
    std::atomic<uint64_t> last_window_gradus_commit_persistence_time{0};
    std::atomic<uint64_t> last_window_gradus_commit_replication_time{0};
    std::atomic<uint64_t> last_window_gradus_stall_time{0};
    std::atomic<uint64_t> last_window_gradus_handle_request_time{0};
    std::atomic<uint64_t> last_window_gradus_allocate_value_buffer_time_ns{0};

    // Pasha statistics
    std::atomic<uint64_t> n_local_access{0}, n_local_cxl_access{0}, n_remote_access{0}, n_remote_access_with_req{0};
};

} // namespace star
