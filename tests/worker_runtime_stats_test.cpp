#include "core/Worker.h"
#include "protocol/Silo/SiloTransaction.h"
#include "protocol/Sundial/SundialTransaction.h"
#include "protocol/TwoPLPasha/TwoPLPashaTransaction.h"

#include <cstdint>
#include <glog/logging.h>

namespace {

template <class T>
concept HasUnifiedAccessStats = requires(T& worker) {
    worker.n_access;
    worker.n_access_with_req;
};

template <class T>
concept HasUnifiedBreakdownStats = requires(T& txn) {
    txn.record_commit_acquire_lock_time(1);
    txn.get_commit_acquire_lock_time();
    txn.record_read_validation_time(1);
    txn.get_read_validation_time();
    txn.record_insert_prepare_time(1);
    txn.get_insert_prepare_time();
    txn.record_local_process_time(1);
    txn.get_local_process_time();
};

class TestWorker : public star::Worker {
  public:
    TestWorker() : Worker(0, 0) {}

    void start() override {}
};

struct TestTransaction {
    std::uint64_t get_access_count() const { return 7; }
    std::uint64_t get_access_with_req_count() const { return 2; }
};

struct TestBreakdownTransaction {
    std::uint64_t get_commit_acquire_lock_time() const { return 11; }
    std::uint64_t get_read_validation_time() const { return 13; }
    std::uint64_t get_insert_prepare_time() const { return 17; }
    std::uint64_t get_local_process_time() const { return 19; }
    std::uint64_t get_local_work_time() const { return 23; }
    std::uint64_t get_remote_work_time() const { return 29; }
};

template <class Base> class ResetTestTransaction : public Base {
  public:
    explicit ResetTestTransaction(star::Partitioner& partitioner) : Base(0, 0, partitioner, 0) {}

    std::size_t get_txn_type() override { return 0; }
    int32_t get_partition_count() override { return 1; }
    int32_t get_partition(int) override { return 0; }
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
    void reset_query() override {}
};

static_assert(HasUnifiedAccessStats<TestWorker>);
static_assert(HasUnifiedBreakdownStats<star::SiloTransaction>);
static_assert(HasUnifiedBreakdownStats<star::SundialTransaction>);
static_assert(HasUnifiedBreakdownStats<star::TwoPLPashaTransaction>);

void test_aggregates_attempt_access_stats() {
    TestWorker worker;
    TestTransaction txn;

    worker.record_transaction_access_stats(txn);

    CHECK_EQ(worker.n_access.load(), 7);
    CHECK_EQ(worker.n_access_with_req.load(), 2);
}

void test_aggregates_optional_transaction_breakdown_stats() {
    TestWorker worker;
    TestBreakdownTransaction txn;

    worker.record_transaction_breakdown_stats(txn);

    CHECK_EQ(worker.last_window_commit_acquire_lock_time.load(), 11);
    CHECK_EQ(worker.last_window_read_validation_time.load(), 13);
    CHECK_EQ(worker.last_window_insert_prepare_time.load(), 17);
    CHECK_EQ(worker.last_window_local_process_time.load(), 19);
    CHECK_EQ(worker.last_window_local_work_time.load(), 23);
    CHECK_EQ(worker.last_window_remote_work_time.load(), 29);
}

template <class Transaction> void test_retry_reset_clears_runtime_breakdown() {
    star::HashPartitioner partitioner(0, 1);
    Transaction txn(partitioner);

    txn.record_local_work_time(1);
    txn.record_remote_work_time(2);
    txn.record_commit_work_time(3);
    txn.record_commit_write_back_time(4);
    txn.record_commit_unlock_time(5);
    txn.record_commit_prepare_time(6);
    txn.record_commit_persistence_time(7);
    txn.record_commit_replication_time(8);
    txn.record_handle_request_time(10);

    txn.reset();

    CHECK_EQ(txn.get_local_work_time(), 0);
    CHECK_EQ(txn.get_remote_work_time(), 0);
    CHECK_EQ(txn.get_commit_work_time(), 0);
    CHECK_EQ(txn.get_commit_write_back_time(), 0);
    CHECK_EQ(txn.get_commit_unlock_time(), 0);
    CHECK_EQ(txn.get_commit_prepare_time(), 0);
    CHECK_EQ(txn.get_commit_persistence_time(), 0);
    CHECK_EQ(txn.get_commit_replication_time(), 0);
    CHECK_EQ(txn.get_handle_request_time(), 0);
}

} // namespace

int main() {
    test_aggregates_attempt_access_stats();
    test_aggregates_optional_transaction_breakdown_stats();
    test_retry_reset_clears_runtime_breakdown<ResetTestTransaction<star::SiloTransaction>>();
    test_retry_reset_clears_runtime_breakdown<ResetTestTransaction<star::SundialTransaction>>();
    return 0;
}
