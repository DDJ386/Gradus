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
    LOG(INFO) << "Zipf Theta = " << FLAGS_zipf;

}

int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);
    google::InstallFailureSignalHandler();
    google::ParseCommandLineFlags(&argc, &argv, true);

    star::smallbank::Context context;
    setup_context(context);

    star::init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 2,
                                         context.worker_num + context.io_thread_num, context.coordinator_num,
                                         context.coordinator_id);

    star::smallbank::Database db;
    db.initialize(context);

    star::Coordinator c(context.coordinator_id, db, context);
    c.start();
    return 0;
}
