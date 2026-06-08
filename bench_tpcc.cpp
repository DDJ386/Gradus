#include "benchmark/tpcc/Context.h"
#include "benchmark/tpcc/Database.h"
#include "common/CXLMemory.h"
#include "core/Coordinator.h"

// profiler
#include <gperftools/profiler.h>

#include <gflags/gflags.h>
#include <glog/logging.h>

#include <filesystem>
#include <string>

DEFINE_bool(operation_replication, false, "use operation replication");
DEFINE_bool(check_consistency, false, "check consistency after the benchmark");
DEFINE_string(query, "neworder", "tpcc query, mixed, neworder, payment, test");
DEFINE_int32(neworder_dist, 10, "new order distributed.");
DEFINE_int32(payment_dist, 15, "payment distributed.");

void setup_context(star::tpcc::Context& context) {
    star::setup_context(static_cast<star::Context&>(context));

    context.operation_replication = FLAGS_operation_replication;
    context.check_consistency = FLAGS_check_consistency;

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
}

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
    setup_context(context);

    check_context(context);

    // init cxlalloc
    star::init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 2, context.worker_num + context.io_thread_num, context.coordinator_num,
                                         context.coordinator_id);

    star::tpcc::Database db(context);

    db.check_consistency(context);

    std::filesystem::path profiler_path_base = "results/profiler/tpcc/";

    std::filesystem::create_directories(profiler_path_base);

    std::filesystem::path profiler_path =
        profiler_path_base
        / (context.protocol + "_c" + std::to_string(context.coordinator_id) + "_w" + std::to_string(context.worker_num)
           + "_p" + std::to_string(context.partition_num) + ".prof");

    ProfilerStart(profiler_path.c_str());
    star::Coordinator c(context.coordinator_id, db, context);
    // c.connectToPeers();
    c.start();
    ProfilerStop();
    LOG(INFO) << "Profiler output path: " << profiler_path;

    db.check_consistency(context);

    return 0;
}
