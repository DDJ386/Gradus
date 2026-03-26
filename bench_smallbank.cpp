#include "benchmark/smallbank/Database.h"
#include "common/CXLMemory.h"
#include "common/WALLogger.h"
#include "core/Coordinator.h"
#include "common/Zipf.h"

#include <gflags/gflags.h>


DEFINE_int32(cross_ratio, 0, "cross partition transaction ratio");
DEFINE_int32(keys, 10000000, "number of accounts in a partition");
DEFINE_double(zipf, 0, "skew factor");

void setup_context(star::smallbank::Context& context) {
    star::setup_context(static_cast<star::Context&>(context));

    context.crossPartitionProbability = FLAGS_cross_ratio;
    context.accountsPerPartition = FLAGS_keys;

    if (FLAGS_zipf > 0) {
        context.isUniform = false;
        star::Zipf::globalZipf().init(context.accountsPerPartition, FLAGS_zipf);
    }

    LOG(INFO) << "crossPartitionProbability = " << context.crossPartitionProbability;
    LOG(INFO) << "accountsPerPartition = " << context.accountsPerPartition;
    LOG(INFO) << "granules_per_partition = " << context.granules_per_partition;
    LOG(INFO) << "Zipf Theta = " << FLAGS_zipf;

}

void check_context(star::smallbank::Context& context) {
    // CXL transport supports single consumer only
    if (context.use_cxl_transport == true)
        DCHECK(context.io_thread_num == 1);
}

int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);
    google::InstallFailureSignalHandler();
    google::ParseCommandLineFlags(&argc, &argv, true);

    star::smallbank::Context context;
    setup_context(context);

    check_context(context);

    star::smallbank::Database db;
    db.initialize(context);

    star::Coordinator c(context.coordinator_id, db, context);
    c.connectToPeers();
    c.start();
    return 0;
}