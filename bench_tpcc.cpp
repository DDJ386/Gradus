#include "benchmark/tpcc/Context.h"
#include "benchmark/tpcc/Database.h"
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
DEFINE_string(protocol, "Gradus", "transaction protocol");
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

DEFINE_bool(operation_replication, false, "use operation replication");
DEFINE_string(query, "neworder", "tpcc query, mixed, neworder, payment, test");
DEFINE_int32(neworder_dist, 10, "new order distributed.");
DEFINE_int32(payment_dist, 15, "payment distributed.");

// ./main --logtostderr=1 --id=1 --servers="127.0.0.1:10010;127.0.0.1:10011"
// cmake -DCMAKE_BUILD_TYPE=Release

void check_context(star::tpcc::Context& context) {
    // CXL transport supports single consumer only
    if (context.use_cxl_transport == true)
        DCHECK(context.io_thread_num == 1);
}

int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);
    google::InstallFailureSignalHandler();
    google::ParseCommandLineFlags(&argc, &argv, true);

    star::tpcc::Context context;
    SETUP_CONTEXT(context);

    context.operation_replication = FLAGS_operation_replication;

    context.granules_per_partition = FLAGS_granule_count;

    if (FLAGS_query == "mixed") {
        context.workloadType = star::tpcc::TPCCWorkloadType::MIXED;
    } else if (FLAGS_query == "first_two") {
        context.workloadType = star::tpcc::TPCCWorkloadType::FIRST_TWO;
    } else if (FLAGS_query == "neworder") {
        context.workloadType = star::tpcc::TPCCWorkloadType::NEW_ORDER_ONLY;
    } else if (FLAGS_query == "payment") {
        context.workloadType = star::tpcc::TPCCWorkloadType::PAYMENT_ONLY;
    } else if (FLAGS_query == "test") {
        context.workloadType = star::tpcc::TPCCWorkloadType::TEST;
    } else {
        CHECK(false);
    }

    context.newOrderCrossPartitionProbability = FLAGS_neworder_dist;
    context.paymentCrossPartitionProbability = FLAGS_payment_dist;

    check_context(context);

    star::tpcc::Database db;
    db.initialize(context);

    db.check_consistency(context);
    star::Coordinator c(FLAGS_id, db, context);
    c.connectToPeers();
    c.start();

    db.check_consistency(context);

    return 0;
}
