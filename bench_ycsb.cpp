#include "benchmark/ycsb/Context.h"
#include "benchmark/ycsb/Database.h"
#include "common/Zipf.h"
#include "core/Coordinator.h"
#include "core/Macros.h"

#include <gflags/gflags.h>
#include <glog/logging.h>

// Define the flags
DEFINE_string(servers, "127.0.0.1:10010", "semicolon-separated list of servers");
DEFINE_int32(id, 0, "coordinator id");
DEFINE_int32(threads, 1, "the number of threads");
DEFINE_int32(io, 1, "the number of i/o threads");
DEFINE_int32(partition_num, 1, "the number of partitions");
DEFINE_string(partitioner, "hash", "database partitioner (hash, hash2, pb)");
DEFINE_bool(sleep_on_retry, true, "sleep when retry aborted transactions");
DEFINE_int32(batch_size, 100, "star or calvin batch size");
DEFINE_int32(group_time, 10, "group commit frequency");
DEFINE_int32(batch_flush, 50, "batch flush");
DEFINE_int32(sleep_time, 100, "retry sleep time");
DEFINE_string(protocol, "Scar", "transaction protocol");
DEFINE_string(replica_group, "1,3", "calvin replica group");
DEFINE_string(lock_manager, "1,1", "calvin lock manager");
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
DEFINE_bool(enable_hstore_master, true, "enable hstore master for lock scheduling");
DEFINE_bool(cpu_affinity, false, "pinning each thread to a separate core");
DEFINE_bool(hstore_command_logging, true, "configure command logging mode for hstore");
DEFINE_int32(cross_txn_workers, 0, "number of workers generating cross-partition transactions");
DEFINE_int32(cpu_core_id, 0, "cpu core id");
DEFINE_int32(persist_latency, 110, "emulated persist latency");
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
DEFINE_int32(sender_group_nop_count,
             40000,
             "# nop insts to executes during TCP sender message grouping");
DEFINE_int32(granule_count, 1, "# granules in a partition");
DEFINE_bool(hstore_active_active, false, "H-Store style active-active replication");

DEFINE_bool(use_cxl_transport, false, "use CXL transport instead of network transport");
DEFINE_bool(use_output_thread, false, "do you want an output thread?");
DEFINE_uint64(cxl_trans_entry_struct_size, 8192, "size of enrty in a MPSC ringbuffer");
DEFINE_uint64(cxl_trans_entry_num, 4096, "number of entries per MPSC ringbuffer");

DEFINE_bool(enable_migration_optimization, true, "enable data migration optimization");
DEFINE_string(migration_policy, "Eagerly", "Pasha data migration policy");
DEFINE_string(when_to_move_out, "Reactive", "When to move data out");
DEFINE_uint64(hw_cc_budget, 1024 * 1024 * 200, "budget for the hardware cache-coherent region");

DEFINE_bool(enable_phantom_detection,
            true,
            "TwoPLPasha enables phantom detection (next-key locking)");
DEFINE_bool(model_cxl_search_overhead,
            false,
            "Model the overhead of local operations always searching through the CXL indexes");

DEFINE_bool(enable_scc, true, "enable software cache-coherence");
DEFINE_string(scc_mechanism, "NoOP", "Pasha software cache-coherence mechanism");

DEFINE_int32(time_to_run, 30, "time to run");
DEFINE_int32(time_to_warmup, 10, "time to warm up");

DEFINE_string(pre_migrate, "None", "what tuples to pre-migrate?");

DEFINE_string(query, "rmw", "ycsb query, mixed, rmw, scan");
DEFINE_bool(lotus_sp_parallel_exec_commit, false, "parallel execution and commit for Lotus");
DEFINE_int32(read_write_ratio, 80, "read write ratio");
DEFINE_int32(read_only_ratio, 0, "read only transaction ratio");
DEFINE_int32(cross_ratio, 0, "cross partition transaction ratio");
DEFINE_int32(keys, 200000, "keys in a partition.");
DEFINE_double(zipf, 0, "skew factor");
DEFINE_int32(cross_part_num, 2, "Cross-partition partion #");

DEFINE_int32(nop_prob, 0, "prob of transactions having nop, out of 10000");
DEFINE_int64(n_nop, 0, "total number of nop");

// ./main --logtostderr=1 --id=1 --servers="127.0.0.1:10010;127.0.0.1:10011"
// cmake -DCMAKE_BUILD_TYPE=Release

void check_context(star::ycsb::Context& context) {
    // CXL transport supports single consumer only
    if (context.use_cxl_transport == true)
        DCHECK(context.io_thread_num == 1);
}

int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);
    google::InstallFailureSignalHandler();
    google::ParseCommandLineFlags(&argc, &argv, true);

    star::ycsb::Context context;
    SETUP_CONTEXT(context);

    if (FLAGS_query == "mixed") {
        context.workloadType = star::ycsb::YCSBWorkloadType::MIXED;
    } else if (FLAGS_query == "rmw") {
        context.workloadType = star::ycsb::YCSBWorkloadType::RMW;
    } else if (FLAGS_query == "scan") {
        context.workloadType = star::ycsb::YCSBWorkloadType::SCAN;
    } else if (FLAGS_query == "insert") {
        context.workloadType = star::ycsb::YCSBWorkloadType::INSERT;
    } else if (FLAGS_query == "delete") {
        context.workloadType = star::ycsb::YCSBWorkloadType::DELETE;
    } else {
        CHECK(false);
    }

    context.readWriteRatio = FLAGS_read_write_ratio;
    context.readOnlyTransaction = FLAGS_read_only_ratio;
    context.crossPartitionProbability = FLAGS_cross_ratio;
    context.keysPerPartition = FLAGS_keys;
    context.lotus_sp_parallel_exec_commit = FLAGS_lotus_sp_parallel_exec_commit;
    context.crossPartitionPartNum = FLAGS_cross_part_num;
    context.nop_prob = FLAGS_nop_prob;
    context.n_nop = FLAGS_n_nop;

    context.granules_per_partition = FLAGS_granule_count;
    context.keysPerGranule = context.keysPerPartition / context.granules_per_partition;

    LOG(INFO) << "RW_RATIO = " << context.readWriteRatio << ", ZIPF_THETA = " << FLAGS_zipf
              << ", CROSS_RATIO = " << context.crossPartitionProbability;
    LOG(INFO) << "checkpoint " << context.lotus_checkpoint << " to "
              << context.lotus_checkpoint_location;
    LOG(INFO) << "cross_part_num " << FLAGS_cross_part_num;
    LOG(INFO) << "lotus_sp_parallel_exec_commit " << FLAGS_lotus_sp_parallel_exec_commit;
    LOG(INFO) << "granules_per_partition " << context.granules_per_partition;
    LOG(INFO) << "keysPerGranule " << context.keysPerGranule;

    star::ycsb::Context::unit_testing(&context);
    if (FLAGS_zipf > 0) {
        context.isUniform = false;
        star::Zipf::globalZipf().init(context.keysPerPartition, FLAGS_zipf);
    }

    if (FLAGS_stragglers_zipf_factor > 0) {
        star::Zipf::globalZipfForStraggler().init(context.straggler_num_txn_len,
                                                  FLAGS_stragglers_zipf_factor);
    }

    check_context(context);

    star::ycsb::Database db;
    db.initialize(context);

    star::Coordinator c(FLAGS_id, db, context);
    c.connectToPeers();
    c.start();
    return 0;
}
