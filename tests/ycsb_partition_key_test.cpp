#include "benchmark/ycsb/Context.h"
#include "benchmark/ycsb/Query.h"
#include "core/Partitioner.h"

int main() {
    using namespace star::ycsb;

    Context context;
    context.partition_num = 4;
    context.keysPerPartition = 100;

    for (auto strategy : {PartitionStrategy::RANGE, PartitionStrategy::ROUND_ROBIN}) {
        context.strategy = strategy;
        for (std::size_t partition = 0; partition < context.partition_num; ++partition) {
            for (std::size_t local_key = 0; local_key < context.keysPerPartition; ++local_key) {
                auto global_key = context.getGlobalKeyID(local_key, partition);
                CHECK(context.getPartitionID(global_key) == partition);
            }
        }
    }

    context.strategy = PartitionStrategy::RANGE;
    context.crossPartitionProbability = 0;
    context.crossPartitionPartNum = 2;
    context.keysPerTransaction = 10;
    context.isUniform = true;

    star::HashPartitioner partitioner(0, context.partition_num);
    Random random(7);
    bool saw_upper_half = false;
    for (int i = 0; i < 128; ++i) {
        auto query = makeRMWQuery<10>()(context, 0, random, partitioner);
        CHECK(query.number_of_parts() == 1);
        for (auto key : query.Y_KEY) {
            CHECK(context.getPartitionID(key) == 0);
            saw_upper_half |= key >= context.keysPerPartition / 2;
        }
    }
    CHECK(saw_upper_half);
}
