#include "core/Partitioner.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccRWKey.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"

#include <glog/logging.h>
#include <string>

namespace {

class TestTransaction : public star::GradusHotOccColdOccTransaction {
  public:
    explicit TestTransaction(star::Partitioner& partitioner)
        : star::GradusHotOccColdOccTransaction(0, 0, partitioner, 0) {}

    size_t get_txn_type() override { return 0; }
    int32_t get_partition_count() override { return 1; }
    int32_t get_partition(int) override { return 0; }
    int32_t get_partition_granule_count(int) override { return 1; }
    int32_t get_granule(int, int) override { return 0; }
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    void reset_query() override {}
    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

} // namespace

int main() {
    star::GradusHotOccColdOccRWKey key;
    key.set_read_request_bit();
    CHECK(key.get_read_request_bit());

    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    CHECK(txn.readSet.empty());
    return 0;
}
