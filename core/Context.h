//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace star {
class WALLogger;
class MessageBuffers;
class CXL_EBR;
class Context {
  public:
    void set_star_partitioner() {}

  public:
    std::size_t coordinator_id = 0;
    std::size_t partition_num = 0;
    std::size_t worker_num = 0;
    std::size_t coordinator_num = 0;
    std::size_t io_thread_num = 1;
    std::string protocol;
    std::size_t batch_flush = 10;
    std::size_t group_time = 40; // ms
    std::size_t sleep_time = 50; // us
    std::string partitioner;
    std::size_t delay_time = 0;
    std::size_t wal_group_commit_time = 10; // us
    std::string log_path;
    std::string cdf_path;
    std::size_t cpu_core_id = 0;
    std::size_t cross_txn_workers = 0;
    star::WALLogger* master_logger = nullptr;
    std::vector<star::WALLogger*> slave_loggers;

    std::size_t group_commit_batch_size = 7;
    // https://www.storagereview.com/review/intel-ssd-dc-p4510-review
    // We emulate 110us write latency of Intel DC P4510 SSD.
    std::size_t emulated_persist_latency = 110;

    bool tcp_no_delay = true;
    bool tcp_quick_ack = false;

    bool cpu_affinity = false;

    bool sleep_on_retry = true;

    bool read_on_replica = false;
    bool local_validation = false;
    bool rts_sync = false;
    bool parallel_locking_and_validation = true;

    bool kiva_read_only_optmization = true;
    bool kiva_reordering_optmization = true;
    bool kiva_snapshot_isolation = false;
    bool operation_replication = false;

    std::vector<std::string> peers;
    int stragglers_per_batch = 0;
    int stragglers_total_wait_time = 20000;
    int stragglers_partition = -1;
    int sender_group_nop_count = 40000;
    double straggler_zipf_factor = 0;
    std::size_t straggler_num_txn_len = 10;
    bool lotus_async_repl = false;
    int lotus_checkpoint = 0;
    std::string lotus_checkpoint_location;
    bool lotus_sp_parallel_exec_commit = false;

    // CXL transport
    uint64_t cxl_worker_group_size = 1;
    uint64_t cxl_trans_entry_size = 8192;
    uint64_t cxl_trans_entry_num = 4096;
    MessageBuffers* message_buffers = nullptr;

    // CXL EBR
    CXL_EBR* global_ebr_meta;

    // Pasha migration policy
    bool enable_migration_optimization = true;
    std::string migration_policy;
    std::string when_to_move_out;
    uint64_t hw_cc_budget = 1024 * 1024 * 200; // 200 MB
    std::string pasha_move_out_budget_mode = "bytes";
    uint64_t pasha_record_budget = 1024;
    uint64_t pasha_per_host_record_budget = 0;

    // Pasha software cache-coherence
    bool enable_scc = true;
    std::string scc_mechanism;

    // Pasha ablation study
    bool enable_phantom_detection = true;
    bool model_cxl_search_overhead = false;

    // general
    int time_to_run = 30;
    int time_to_warmup = 10;
    int time_to_cooldown = 5;

    // pre-migrate
    std::string pre_migrate;

    // Gradus hot set
    double gradus_hotset_sample_probability = 0.0;
    uint64_t gradus_hotset_window_ms = 1000;
    uint64_t gradus_hotset_heap_capacity = 1024;
    uint64_t gradus_hotset_size = 1024;
    uint64_t gradus_hotset_sample_ring_capacity = 1024;
    uint64_t gradus_hotset_sketch_width = 2048;
    uint64_t gradus_hotset_sketch_depth = 4;
    uint64_t gradus_hotset_sample_decay_shift = 1;
    double gradus_hotset_reuse_difference_rate = 0.05;
    void* gradus_hot_runtime = nullptr;

    // Gradus local data promotion
    double gradus_promotion_sample_probability = 0.0;
    uint64_t gradus_promotion_local_memory_bytes = 0;
    uint64_t gradus_promotion_max_slots = 65536;
    uint64_t gradus_promotion_local_sketch_width = 2048;
    uint64_t gradus_promotion_local_sketch_depth = 4;
    uint64_t gradus_promotion_remote_sketch_width = 2048;
    uint64_t gradus_promotion_remote_sketch_depth = 4;
    uint64_t gradus_promotion_sketch_decay_interval_ms = 1000;
    uint64_t gradus_promotion_sketch_decay_shift = 1;
    uint64_t gradus_promotion_clock_scan_limit = 1024;
    void* gradus_promotion_runtime = nullptr;
};

extern void setup_context(Context& context);
} // namespace star
