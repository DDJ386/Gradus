#include "core/Context.h"
#include "common/SwccRegion.h"

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <gflags/gflags.h>
#include <glog/logging.h>

DEFINE_string(gradus_swcc, "baseline", "baseline, copy (WB), flush (WB proxy), uc or wc (driver-provided)");
DEFINE_bool(gradus_local_rebuild, false, "Stage hotset buffers in DRAM and precompute immutable slot assignments");
DEFINE_string(gradus_replica_allocator, "malloc", "malloc or unbounded thread-local bump arena");
DEFINE_bool(gradus_cold_writeback, false, "Publish cold replicas on ownership handoff");
DEFINE_string(gradus_uc_device, "", "dedicated UC device shared by all hosts");
DEFINE_uint64(gradus_uc_bytes, 0, "device mapping length covering cxlalloc offsets");

// Define the flags
DEFINE_string(servers, "127.0.0.1:10010", "semicolon-separated list of servers");
DEFINE_int32(host_num, 3, "number of hosts");
DEFINE_int32(id, 0, "coordinator id");
DEFINE_int32(threads, 1, "the number of threads");
DEFINE_int32(io, 0, "the number of i/o threads");
DEFINE_int32(partition_num, 1, "the number of partitions");
DEFINE_string(partitioner, "hash", "database partitioner (hash, hash2, pb)");
DEFINE_bool(sleep_on_retry, true, "sleep when retry aborted transactions");
DEFINE_int32(group_time, 10, "group commit frequency");
DEFINE_int32(batch_flush, 1, "batch flush");
DEFINE_int32(sleep_time, 50, "retry sleep time");
DEFINE_string(protocol, "hot_occ-cold_occ", "transaction protocol");
DEFINE_bool(read_on_replica, false, "read from replicas");
DEFINE_bool(local_validation, false, "local validation");
DEFINE_bool(rts_sync, false, "rts sync");
DEFINE_bool(plv, true, "parallel locking and validation");
DEFINE_bool(kiva_read_only, true, "kiva read only optimization");
DEFINE_bool(kiva_reordering, true, "kiva reordering optimization");
DEFINE_bool(kiva_si, false, "kiva snapshot isolation");
DEFINE_int32(delay, 0, "delay time in us.");
DEFINE_string(cdf_path, "", "path to cdf");
DEFINE_string(log_path, "", "path to disk logging.");
DEFINE_bool(tcp_no_delay, true, "TCP Nagle algorithm, true: disable nagle");
DEFINE_bool(tcp_quick_ack, false, "TCP quick ack mode, true: enable quick ack");
DEFINE_bool(cpu_affinity, false, "pinning each thread to a separate core");
DEFINE_int32(cross_txn_workers, 0, "number of workers generating cross-partition transactions");
DEFINE_int32(cpu_core_id, 0, "cpu core id");
DEFINE_int32(persist_latency, 0, "emulated persist latency");
DEFINE_int32(wal_group_commit_time, 10, "wal group commit time in us");
DEFINE_int32(wal_group_commit_size, 7, "wal group commit batch size");
DEFINE_int32(stragglers_per_batch, 0, "# stragglers in a batch");
DEFINE_int32(stragglers_num_txn_len, 10, "# straggler transaction length types");
DEFINE_int32(stragglers_partition, -1, "straggler partition");
DEFINE_bool(lotus_async_repl, false, "Lotus async replication");

// see core/LotusCheckpoint.h for details
DEFINE_int32(lotus_checkpoint, 0, "Lotus COW checkpoint scheme");
DEFINE_string(lotus_checkpoint_location, "", "Path to store checkpoint files");
DEFINE_double(stragglers_zipf_factor, 0, "straggler zipfian factor");
DEFINE_int32(sender_group_nop_count, 40000, "# nop insts to executes during TCP sender message grouping");
DEFINE_uint64(cxl_worker_group_size, 1, "number of transaction workers in one CXL message group");
DEFINE_uint64(cxl_trans_entry_size, 2048, "physical size of one CXL message buffer slot");
DEFINE_uint64(cxl_trans_entry_num, 8192, "number of slots in each CXL message buffer");

DEFINE_bool(enable_migration_optimization, true, "enable data migration optimization");
DEFINE_string(migration_policy, "Clock", "Pasha data migration policy");
DEFINE_string(when_to_move_out, "OnDemand", "When to move data out");
DEFINE_uint64(hw_cc_budget, 1024 * 1024 * 400, "budget for the hardware cache-coherent region");
DEFINE_string(pasha_move_out_budget_mode, "bytes", "Pasha move-out budget mode (bytes or records)");
DEFINE_uint64(pasha_record_budget, 1024, "global Pasha resident-record budget across all hosts");

DEFINE_bool(enable_phantom_detection, true, "TwoPLPasha enables phantom detection (next-key locking)");
DEFINE_bool(model_cxl_search_overhead, false,
            "Model the overhead of local operations always searching through the CXL indexes");

DEFINE_bool(enable_scc, true, "enable software cache-coherence");
DEFINE_string(scc_mechanism, "NoOP", "Pasha software cache-coherence mechanism");

DEFINE_int32(time_to_run, 30, "time to run");
DEFINE_int32(time_to_warmup, 10, "time to warm up");
DEFINE_int32(time_to_cooldown, 5, "time to cool down");

DEFINE_string(pre_migrate, "None", "what tuples to pre-migrate?");

DEFINE_double(gradus_hotset_sample_probability, 0.0, "probability of sampling an invalidate for the Gradus hot set");
DEFINE_uint64(gradus_hotset_window_ms, 1000, "sampling window for the Gradus hot set in milliseconds");
DEFINE_uint64(gradus_hotset_heap_capacity, 1024, "maximum sampled hot keys per primary node");
DEFINE_uint64(gradus_hotset_size, 1024, "maximum entries in the rebuilt global Gradus hot set");
DEFINE_uint64(gradus_hotset_sample_ring_capacity, 1024,
              "per-worker Gradus hot-key sample ring capacity before overwriting unread samples");
DEFINE_uint64(gradus_hotset_sketch_width, 2048, "count-min sketch width for Gradus hot-key sampling");
DEFINE_uint64(gradus_hotset_sketch_depth, 4, "count-min sketch depth for Gradus hot-key sampling");
DEFINE_uint64(gradus_hotset_sample_decay_shift, 1,
              "right shift applied to Gradus hot-key samples after each hot-set rebuild");
DEFINE_double(gradus_hotset_reuse_difference_rate, 0.05,
              "maximum Gradus hot-set sample difference rate that lets a host reuse the previous hotset");
DEFINE_bool(gradus_hotset_precompute_before_pause, true,
            "prepare Gradus hotset entries and slots before pausing workers");

DEFINE_double(gradus_promotion_sample_probability, 0.0, "probability of sampling a CXL Gradus record access");
DEFINE_uint64(gradus_promotion_local_memory_bytes, 0, "per-host byte budget for promoted Gradus values");
DEFINE_uint64(gradus_promotion_max_slots, 65536, "maximum Gradus promotion CLOCK slots per host");
DEFINE_uint64(gradus_promotion_local_sketch_width, 2048, "deprecated; retained for command-line compatibility");
DEFINE_uint64(gradus_promotion_local_sketch_depth, 4, "deprecated; retained for command-line compatibility");
DEFINE_uint64(gradus_promotion_remote_sketch_width, 2048, "deprecated; retained for command-line compatibility");
DEFINE_uint64(gradus_promotion_remote_sketch_depth, 4, "deprecated; retained for command-line compatibility");
DEFINE_uint64(gradus_promotion_sketch_decay_interval_ms, 1000,
              "deprecated; retained for command-line compatibility");
DEFINE_uint64(gradus_promotion_sketch_decay_shift, 1, "deprecated; retained for command-line compatibility");
DEFINE_uint64(gradus_promotion_clock_scan_limit, 16,
              "maximum Gradus promotion CLOCK slots scanned per admission");

namespace star {
void setup_context(Context& context) {
    boost::algorithm::split(context.peers, FLAGS_servers, boost::is_any_of(";"));
    context.coordinator_num = FLAGS_host_num;
    context.coordinator_id = FLAGS_id;
    context.worker_num = FLAGS_threads;
    context.io_thread_num = FLAGS_io;
    context.partition_num = FLAGS_partition_num;
    context.partitioner = FLAGS_partitioner;
    context.sleep_on_retry = FLAGS_sleep_on_retry;
    context.group_time = FLAGS_group_time;
    context.batch_flush = FLAGS_batch_flush;
    context.sleep_time = FLAGS_sleep_time;
    context.protocol = FLAGS_protocol;
    if (FLAGS_gradus_swcc != "baseline") {
        CHECK_EQ(context.protocol, "hot_2pl-cold_2pl");
        CHECK_EQ(FLAGS_gradus_promotion_sample_probability, 0);
        SwccRegion::wc = FLAGS_gradus_swcc == "wc";
        CHECK(FLAGS_gradus_replica_allocator == "malloc" || FLAGS_gradus_replica_allocator == "arena");
        SwccRegion::replica_arena = FLAGS_gradus_replica_allocator == "arena";
        CHECK(FLAGS_gradus_swcc == "copy" || FLAGS_gradus_swcc == "flush" || FLAGS_gradus_swcc == "uc" || SwccRegion::wc);
        SwccRegion::local_rebuild = FLAGS_gradus_local_rebuild;
        SwccRegion::delayed_writeback = FLAGS_gradus_cold_writeback;
        SwccRegion::copies = true;
        SwccRegion::flush_proxy = FLAGS_gradus_swcc == "flush";
        if (FLAGS_gradus_swcc == "uc" || SwccRegion::wc) {
            SwccRegion::map_device(FLAGS_gradus_uc_device, FLAGS_gradus_uc_bytes);
        }
    }
    LOG(INFO) << "Gradus SWCC mode=" << FLAGS_gradus_swcc << " replica_allocator="
              << (SwccRegion::replica_arena ? "arena" : "malloc") << " local_rebuild=" << SwccRegion::local_rebuild
              << " cold_writeback=" << SwccRegion::delayed_writeback;
    context.read_on_replica = FLAGS_read_on_replica;
    context.local_validation = FLAGS_local_validation;
    context.rts_sync = FLAGS_rts_sync;
    context.parallel_locking_and_validation = FLAGS_plv;
    context.kiva_read_only_optmization = FLAGS_kiva_read_only;
    context.kiva_reordering_optmization = FLAGS_kiva_reordering;
    context.kiva_snapshot_isolation = FLAGS_kiva_si;
    context.delay_time = FLAGS_delay;
    context.log_path = FLAGS_log_path;
    context.cdf_path = FLAGS_cdf_path;
    context.tcp_no_delay = FLAGS_tcp_no_delay;
    context.tcp_quick_ack = FLAGS_tcp_quick_ack;
    context.cpu_affinity = FLAGS_cpu_affinity;
    context.cpu_core_id = FLAGS_cpu_core_id;
    context.cross_txn_workers = FLAGS_cross_txn_workers;
    context.emulated_persist_latency = FLAGS_persist_latency;
    context.wal_group_commit_time = FLAGS_wal_group_commit_time;
    context.group_commit_batch_size = FLAGS_wal_group_commit_size;
    context.stragglers_per_batch = FLAGS_stragglers_per_batch;
    context.stragglers_partition = FLAGS_stragglers_partition;
    context.sender_group_nop_count = FLAGS_sender_group_nop_count;
    context.straggler_zipf_factor = FLAGS_stragglers_zipf_factor;
    context.straggler_num_txn_len = FLAGS_stragglers_num_txn_len;
    context.lotus_async_repl = FLAGS_lotus_async_repl;
    context.lotus_checkpoint = FLAGS_lotus_checkpoint;
    context.lotus_checkpoint_location = FLAGS_lotus_checkpoint_location;
    context.cxl_worker_group_size = FLAGS_cxl_worker_group_size;
    context.cxl_trans_entry_size = FLAGS_cxl_trans_entry_size;
    context.cxl_trans_entry_num = FLAGS_cxl_trans_entry_num;
    context.enable_migration_optimization = FLAGS_enable_migration_optimization;
    context.migration_policy = FLAGS_migration_policy;
    context.when_to_move_out = FLAGS_when_to_move_out;
    context.hw_cc_budget = FLAGS_hw_cc_budget;
    context.pasha_move_out_budget_mode = FLAGS_pasha_move_out_budget_mode;
    context.pasha_record_budget = FLAGS_pasha_record_budget;
    context.pasha_per_host_record_budget = 0;
    CHECK(context.pasha_move_out_budget_mode == "bytes" || context.pasha_move_out_budget_mode == "records")
        << "Pasha move-out budget mode must be bytes or records";
    if ((context.protocol == "TwoPLPasha" || context.protocol == "PashaLog") &&
        context.pasha_move_out_budget_mode == "records") {
        CHECK_GT(context.coordinator_num, 0) << "Pasha record mode requires at least one host";
        CHECK_GT(context.pasha_record_budget, 0) << "Pasha record budget must be positive";
        CHECK_EQ(context.pasha_record_budget % context.coordinator_num, 0)
            << "Pasha record budget must be divisible by host count";
        context.pasha_per_host_record_budget = context.pasha_record_budget / context.coordinator_num;
    }
    context.model_cxl_search_overhead = FLAGS_model_cxl_search_overhead;
    context.enable_phantom_detection = FLAGS_enable_phantom_detection;
    context.enable_scc = FLAGS_enable_scc;
    context.scc_mechanism = FLAGS_scc_mechanism;
    context.time_to_run = FLAGS_time_to_run;
    context.time_to_warmup = FLAGS_time_to_warmup;
    context.time_to_cooldown = FLAGS_time_to_cooldown;
    context.pre_migrate = FLAGS_pre_migrate;
    context.gradus_hotset_sample_probability = FLAGS_gradus_hotset_sample_probability;
    context.gradus_hotset_window_ms = FLAGS_gradus_hotset_window_ms;
    context.gradus_hotset_heap_capacity = FLAGS_gradus_hotset_heap_capacity;
    context.gradus_hotset_size = FLAGS_gradus_hotset_size;
    if (context.gradus_hotset_sample_probability > 0 && context.gradus_hotset_heap_capacity > 0
        && context.gradus_hotset_size > 0) {
        CHECK_EQ(context.gradus_hotset_size % context.coordinator_num, 0)
            << "Gradus hotset size must be divisible by host count";
    }
    context.gradus_hotset_sample_ring_capacity = FLAGS_gradus_hotset_sample_ring_capacity;
    context.gradus_hotset_sketch_width = FLAGS_gradus_hotset_sketch_width;
    context.gradus_hotset_sketch_depth = FLAGS_gradus_hotset_sketch_depth;
    context.gradus_hotset_sample_decay_shift = FLAGS_gradus_hotset_sample_decay_shift;
    context.gradus_hotset_reuse_difference_rate = FLAGS_gradus_hotset_reuse_difference_rate;
    // Rebuilding moves or frees local values. Active transactions still pin
    // these pointers until workers have reached the pause barrier.
    context.gradus_hotset_precompute_before_pause = FLAGS_gradus_hotset_precompute_before_pause
                                                  && (!SwccRegion::copies || SwccRegion::local_rebuild);
    context.gradus_promotion_sample_probability = FLAGS_gradus_promotion_sample_probability;
    context.gradus_promotion_local_memory_bytes = FLAGS_gradus_promotion_local_memory_bytes;
    context.gradus_promotion_max_slots = FLAGS_gradus_promotion_max_slots;
    context.gradus_promotion_clock_scan_limit = FLAGS_gradus_promotion_clock_scan_limit;

    CHECK(context.gradus_promotion_sample_probability >= 0 && context.gradus_promotion_sample_probability <= 1);
    CHECK_LT(context.gradus_hotset_sample_decay_shift, 64);
    if (context.gradus_promotion_local_memory_bytes > 0) {
        CHECK_GT(context.gradus_promotion_max_slots, 0);
        CHECK_GT(context.gradus_promotion_clock_scan_limit, 0);
    }
}
}; // namespace star
