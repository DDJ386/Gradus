#include "core/Context.h"

#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <gflags/gflags.h>

// Define the flags
DEFINE_string(servers, "127.0.0.1:10010", "semicolon-separated list of servers");
DEFINE_int32(host_num, 3, "number of hosts");
DEFINE_int32(id, 0, "coordinator id");
DEFINE_int32(threads, 1, "the number of threads");
DEFINE_int32(io, 1, "the number of i/o threads");
DEFINE_int32(partition_num, 1, "the number of partitions");
DEFINE_string(partitioner, "hash", "database partitioner (hash, hash2, pb)");
DEFINE_bool(sleep_on_retry, true, "sleep when retry aborted transactions");
DEFINE_int32(batch_size, 0, "star or calvin batch size");
DEFINE_int32(group_time, 10, "group commit frequency");
DEFINE_int32(batch_flush, 1, "batch flush");
DEFINE_int32(sleep_time, 100, "retry sleep time");
DEFINE_string(protocol, "Gradus", "transaction protocol");
DEFINE_string(replica_group, "1", "calvin replica group");
DEFINE_string(lock_manager, "0", "calvin lock manager");
DEFINE_bool(read_on_replica, false, "read from replicas");
DEFINE_bool(local_validation, false, "local validation");
DEFINE_bool(rts_sync, false, "rts sync");
DEFINE_bool(star_sync, false, "synchronous write in the single-master phase");
DEFINE_bool(star_dynamic_batch_size, true, "dynamic batch size");
DEFINE_bool(plv, true, "parallel locking and validation");
DEFINE_bool(calvin_same_batch, false, "always run the same batch of txns.");
DEFINE_bool(kiva_read_only, true, "kiva read only optimization");
DEFINE_bool(kiva_reordering, true, "kiva reordering optimization");
DEFINE_bool(kiva_si, false, "kiva snapshot isolation");
DEFINE_int32(delay, 0, "delay time in us.");
DEFINE_string(cdf_path, "", "path to cdf");
DEFINE_string(log_path, "", "path to disk logging.");
DEFINE_bool(tcp_no_delay, true, "TCP Nagle algorithm, true: disable nagle");
DEFINE_bool(tcp_quick_ack, false, "TCP quick ack mode, true: enable quick ack");
DEFINE_bool(enable_hstore_master, false, "enable hstore master for lock scheduling");
DEFINE_bool(cpu_affinity, false, "pinning each thread to a separate core");
DEFINE_bool(hstore_command_logging, false, "configure command logging mode for hstore");
DEFINE_int32(cross_txn_workers, 0, "number of workers generating cross-partition transactions");
DEFINE_int32(cpu_core_id, 0, "cpu core id");
DEFINE_int32(persist_latency, 0, "emulated persist latency");
DEFINE_int32(wal_group_commit_time, 10, "wal group commit time in us");
DEFINE_int32(wal_group_commit_size, 7, "wal group commit batch size");
DEFINE_bool(aria_read_only, true, "aria read only optimization");
DEFINE_bool(aria_reordering, true, "aria reordering optimization");
DEFINE_bool(aria_si, false, "aria snapshot isolation");
DEFINE_int32(stragglers_per_batch, 0, "# stragglers in a batch");
DEFINE_int32(stragglers_num_txn_len, 10, "# straggler transaction length types");
DEFINE_int32(stragglers_partition, -1, "straggler partition");
DEFINE_bool(lotus_async_repl, false, "Lotus async replication");

// see core/LotusCheckpoint.h for details
DEFINE_int32(lotus_checkpoint, 0, "Lotus COW checkpoint scheme");
DEFINE_string(lotus_checkpoint_location, "", "Path to store checkpoint files");
DEFINE_double(stragglers_zipf_factor, 0, "straggler zipfian factor");
DEFINE_int32(sender_group_nop_count, 40000, "# nop insts to executes during TCP sender message grouping");
DEFINE_int32(granule_count, 1, "# granules in a partition");
DEFINE_bool(hstore_active_active, false, "H-Store style active-active replication");

DEFINE_bool(use_cxl_transport, false, "use CXL transport instead of network transport");
DEFINE_bool(use_output_thread, false, "do you want an output thread?");
DEFINE_uint64(cxl_trans_entry_struct_size, 2048, "size of enrty in a MPSC ringbuffer");
DEFINE_uint64(cxl_trans_entry_num, 8192, "number of entries per MPSC ringbuffer");

DEFINE_bool(enable_migration_optimization, true, "enable data migration optimization");
DEFINE_string(migration_policy, "Clock", "Pasha data migration policy");
DEFINE_string(when_to_move_out, "OnDemand", "When to move data out");
DEFINE_uint64(hw_cc_budget, 1024 * 1024 * 400, "budget for the hardware cache-coherent region");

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
DEFINE_uint64(gradus_hotset_sample_ring_capacity, 128,
              "per-worker Gradus hot-key sample ring capacity before overwriting unread samples");
DEFINE_uint64(gradus_hotset_sketch_width, 2048, "count-min sketch width for Gradus hot-key sampling");
DEFINE_uint64(gradus_hotset_sketch_depth, 4, "count-min sketch depth for Gradus hot-key sampling");
DEFINE_uint64(gradus_hotset_heap_shard_count, 64,
              "legacy Gradus hot-key sample heap shard count; ignored by the single-writer sampler");
DEFINE_double(gradus_hotset_sample_decay_factor, 0.8,
              "factor for decaying Gradus hot-key samples after each hot-set rebuild");
DEFINE_double(gradus_hotset_reuse_difference_rate, 0.05,
              "maximum Gradus hot-set sample difference rate that lets a host reuse the previous hotset");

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
    context.batch_size = FLAGS_batch_size;
    context.group_time = FLAGS_group_time;
    context.batch_flush = FLAGS_batch_flush;
    context.sleep_time = FLAGS_sleep_time;
    context.protocol = FLAGS_protocol;
    context.replica_group = FLAGS_replica_group;
    context.lock_manager = FLAGS_lock_manager;
    context.read_on_replica = FLAGS_read_on_replica;
    context.local_validation = FLAGS_local_validation;
    context.rts_sync = FLAGS_rts_sync;
    context.star_sync_in_single_master_phase = FLAGS_star_sync;
    context.star_dynamic_batch_size = FLAGS_star_dynamic_batch_size;
    context.parallel_locking_and_validation = FLAGS_plv;
    context.calvin_same_batch = FLAGS_calvin_same_batch;
    context.kiva_read_only_optmization = FLAGS_kiva_read_only;
    context.kiva_reordering_optmization = FLAGS_kiva_reordering;
    context.kiva_snapshot_isolation = FLAGS_kiva_si;
    context.delay_time = FLAGS_delay;
    context.log_path = FLAGS_log_path;
    context.cdf_path = FLAGS_cdf_path;
    context.tcp_no_delay = FLAGS_tcp_no_delay;
    context.tcp_quick_ack = FLAGS_tcp_quick_ack;
    context.cpu_affinity = FLAGS_cpu_affinity;
    context.enable_hstore_master = FLAGS_enable_hstore_master;
    context.cpu_core_id = FLAGS_cpu_core_id;
    context.cross_txn_workers = FLAGS_cross_txn_workers;
    context.emulated_persist_latency = FLAGS_persist_latency;
    context.wal_group_commit_time = FLAGS_wal_group_commit_time;
    context.hstore_command_logging = FLAGS_hstore_command_logging;
    context.group_commit_batch_size = FLAGS_wal_group_commit_size;
    context.aria_read_only_optmization = FLAGS_aria_read_only;
    context.aria_reordering_optmization = FLAGS_aria_reordering;
    context.aria_snapshot_isolation = FLAGS_aria_si;
    context.stragglers_per_batch = FLAGS_stragglers_per_batch;
    context.stragglers_partition = FLAGS_stragglers_partition;
    context.sender_group_nop_count = FLAGS_sender_group_nop_count;
    context.straggler_zipf_factor = FLAGS_stragglers_zipf_factor;
    context.straggler_num_txn_len = FLAGS_stragglers_num_txn_len;
    context.granules_per_partition = FLAGS_granule_count;
    context.lotus_async_repl = FLAGS_lotus_async_repl;
    context.lotus_checkpoint = FLAGS_lotus_checkpoint;
    context.lotus_checkpoint_location = FLAGS_lotus_checkpoint_location;
    context.hstore_active_active = FLAGS_hstore_active_active;
    context.use_cxl_transport = FLAGS_use_cxl_transport;
    context.use_output_thread = FLAGS_use_output_thread;
    context.cxl_trans_entry_struct_size = FLAGS_cxl_trans_entry_struct_size;
    context.cxl_trans_entry_num = FLAGS_cxl_trans_entry_num;
    context.enable_migration_optimization = FLAGS_enable_migration_optimization;
    context.migration_policy = FLAGS_migration_policy;
    context.when_to_move_out = FLAGS_when_to_move_out;
    context.hw_cc_budget = FLAGS_hw_cc_budget;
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
    context.gradus_hotset_size = context.gradus_hotset_heap_capacity * context.coordinator_num;
    context.gradus_hotset_sample_ring_capacity = FLAGS_gradus_hotset_sample_ring_capacity;
    context.gradus_hotset_sketch_width = FLAGS_gradus_hotset_sketch_width;
    context.gradus_hotset_sketch_depth = FLAGS_gradus_hotset_sketch_depth;
    context.gradus_hotset_heap_shard_count = FLAGS_gradus_hotset_heap_shard_count;
    context.gradus_hotset_sample_decay_factor = FLAGS_gradus_hotset_sample_decay_factor;
    context.gradus_hotset_reuse_difference_rate = FLAGS_gradus_hotset_reuse_difference_rate;
}
}; // namespace star
