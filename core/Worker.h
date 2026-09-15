//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include <atomic>
#include <glog/logging.h>

namespace star {

class Worker {
  public:
    Worker(std::size_t coordinator_id, std::size_t id) : coordinator_id(coordinator_id), id(id) {
        n_commit.store(0);
        n_abort_no_retry.store(0);
        n_abort_lock.store(0);
        n_abort_read_validation.store(0);
        n_network_size.store(0);
    }

    virtual ~Worker() = default;

    virtual void start() = 0;

    virtual void onExit() {}

    virtual void start_hstore_master() {}

    template <class Transaction> void record_transaction_access_stats(const Transaction& txn) {
        if constexpr (requires {
                          txn.get_access_count();
                          txn.get_access_with_req_count();
                      }) {
            n_access.fetch_add(txn.get_access_count());
            n_access_with_req.fetch_add(txn.get_access_with_req_count());
        }
        if constexpr (requires {
                          txn.get_cxl_table_lookup_count();
                          txn.get_cxl_table_hit_count();
                      }) {
            n_cxl_table_lookups.fetch_add(txn.get_cxl_table_lookup_count());
            n_cxl_table_hits.fetch_add(txn.get_cxl_table_hit_count());
        }
    }

    template <class Transaction> void record_transaction_breakdown_stats(Transaction& txn) {
        last_window_commit_acquire_lock_time.fetch_add(txn.get_commit_acquire_lock_time());
        last_window_read_validation_time.fetch_add(txn.get_read_validation_time());
        last_window_insert_prepare_time.fetch_add(txn.get_insert_prepare_time());
        last_window_local_process_time.fetch_add(txn.get_local_process_time());
        last_window_local_work_time.fetch_add(txn.get_local_work_time());
        last_window_remote_work_time.fetch_add(txn.get_remote_work_time());
    }

  public:
    std::size_t coordinator_id;
    std::size_t id;
    std::atomic<uint64_t> n_commit, n_abort_no_retry, n_abort_lock, n_abort_read_validation, n_abort_insert,
        n_abort_delete, n_abort_ownership, n_network_size, n_distributed_transaction{0};

    std::atomic<uint64_t> n_failed_write_lock{0}, n_failed_read_lock{0}, n_failed_no_cmd{0}, n_failed_cmd_not_ready{0};

    std::atomic<uint64_t> last_window_persistence_latency{0};
    std::atomic<uint64_t> last_window_txn_latency{0};
    std::atomic<uint64_t> last_window_queued_lock_req_latency{0};
    std::atomic<uint64_t> last_window_lock_req_latency{0};
    std::atomic<uint64_t> last_window_active_txns{0};
    std::atomic<uint64_t> last_window_local_work_time{0};
    std::atomic<uint64_t> last_window_local_process_time{0};
    std::atomic<uint64_t> last_window_remote_work_time{0};
    std::atomic<uint64_t> last_window_commit_acquire_lock_time{0};
    std::atomic<uint64_t> last_window_read_validation_time{0};
    std::atomic<uint64_t> last_window_insert_prepare_time{0};
    std::atomic<uint64_t> last_window_commit_prepare_time{0};
    std::atomic<uint64_t> last_window_commit_work_time{0};
    std::atomic<uint64_t> last_window_commit_write_back_time{0};
    std::atomic<uint64_t> last_window_commit_unlock_time{0};
    std::atomic<uint64_t> last_window_commit_persistence_time{0};
    std::atomic<uint64_t> last_window_commit_replication_time{0};
    std::atomic<uint64_t> last_window_handle_request_time{0};
    std::atomic<uint64_t> n_access{0}, n_access_with_req{0};
    std::atomic<uint64_t> n_received_messages{0}, n_cxl_table_lookups{0}, n_cxl_table_hits{0};
};

} // namespace star
