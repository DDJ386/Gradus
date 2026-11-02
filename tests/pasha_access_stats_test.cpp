#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/TwoPLPasha/TwoPLPashaTransaction.h"

#include <glog/logging.h>

namespace {

class TestTransaction : public star::TwoPLPashaTransaction {
  public:
    explicit TestTransaction(star::Partitioner& partitioner) : TwoPLPashaTransaction(0, 0, partitioner, 0) {}

    std::size_t get_txn_type() override { return 0; }
    int32_t get_partition_count() override { return 1; }
    int32_t get_partition(int) override { return 0; }
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
    void reset_query() override {}
};

class TestTable : public star::ITable {
  public:
    uint64_t get_plain_key(const void* key) override { return *static_cast<const uint64_t*>(key); }

    int compare_key(const void* a, const void* b) override {
        const auto lhs = *static_cast<const uint64_t*>(a);
        const auto rhs = *static_cast<const uint64_t*>(b);
        return lhs < rhs ? -1 : lhs > rhs ? 1 : 0;
    }

    std::tuple<void*, void*> search(const void*) override { return {nullptr, nullptr}; }
    void* search_value(const void*) override { return nullptr; }
    void* search_metadata(const void*) override { return nullptr; }
    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override { CHECK(false); }
    bool insert(const void*, const void*, bool = false) override { return false; }
    bool remove(const void*) override { return false; }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override { CHECK(false); }
    void deserialize_value(const void*, star::StringPiece) override { CHECK(false); }
    void serialize_value(star::Encoder&, const void*) override { CHECK(false); }
    std::size_t key_size() const override { return sizeof(uint64_t); }
    std::size_t value_size() const override { return sizeof(uint64_t); }
    std::size_t field_size() const override { return sizeof(uint64_t); }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 0; }
    int tableType() const override { return HASHMAP; }
};

void test_request_semantics() {
    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);

    txn.record_access(2);
    CHECK_EQ(txn.get_access_count(), 2);
    CHECK_EQ(txn.get_access_with_req_count(), 0);
    CHECK(!txn.distributed_transaction);

    txn.record_request();
    CHECK(txn.distributed_transaction);
    CHECK_EQ(txn.get_access_with_req_count(), 0);

    txn.reset();
    txn.record_access_with_req();
    CHECK(txn.distributed_transaction);
    CHECK_EQ(txn.get_access_with_req_count(), 1);
}

void test_point_update_records_matching_read_position() {
    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    TestTable table;
    txn.get_table = [&](std::size_t, std::size_t) { return &table; };

    uint64_t read_key = 7;
    uint64_t write_key = 7;
    uint64_t* value = nullptr;
    txn.search_for_update(0, 0, read_key, value);
    txn.update(0, 0, write_key, value);

    CHECK_EQ(txn.writeSet.size(), 1);
    CHECK_EQ(txn.writeSet[0].get_read_set_pos(), 0);
}

void test_scan_originated_update_and_delete_allow_missing_read_position() {
    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    TestTable table;
    txn.get_table = [&](std::size_t, std::size_t) { return &table; };

    uint64_t key = 7;
    uint64_t* value = nullptr;
    txn.update(0, 0, key, value);
    CHECK_EQ(txn.writeSet.size(), 1);
    CHECK_EQ(txn.writeSet[0].get_read_set_pos(), -1);

    txn.reset();
    txn.delete_row(0, 0, key);
    CHECK_EQ(txn.deleteSet.size(), 1);
    CHECK_EQ(txn.deleteSet[0].get_read_set_pos(), -1);
}

void test_retry_reset_clears_all_timing() {
    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);

    txn.record_commit_unlock_time(1);
    txn.record_commit_work_time(2);
    txn.record_commit_write_back_time(3);
    txn.record_remote_work_time(4);
    txn.record_local_work_time(5);
    txn.record_handle_request_time(7);
    txn.record_commit_prepare_time(8);
    txn.record_commit_persistence_time(9);
    txn.record_commit_replication_time(10);
    txn.record_commit_acquire_lock_time(11);
    txn.record_read_validation_time(12);
    txn.record_insert_prepare_time(13);
    txn.record_local_process_time(14);

    txn.reset();

    CHECK_EQ(txn.get_commit_unlock_time(), 0);
    CHECK_EQ(txn.get_commit_work_time(), 0);
    CHECK_EQ(txn.get_commit_write_back_time(), 0);
    CHECK_EQ(txn.get_remote_work_time(), 0);
    CHECK_EQ(txn.get_local_work_time(), 0);
    CHECK_EQ(txn.get_handle_request_time(), 0);
    CHECK_EQ(txn.get_commit_prepare_time(), 0);
    CHECK_EQ(txn.get_commit_persistence_time(), 0);
    CHECK_EQ(txn.get_commit_replication_time(), 0);
    CHECK_EQ(txn.get_commit_acquire_lock_time(), 0);
    CHECK_EQ(txn.get_read_validation_time(), 0);
    CHECK_EQ(txn.get_insert_prepare_time(), 0);
    CHECK_EQ(txn.get_local_process_time(), 0);
}

} // namespace

int main() {
    test_request_semantics();
    test_point_update_records_matching_read_position();
    test_scan_originated_update_and_delete_allow_missing_read_position();
    test_retry_reset_clears_all_timing();
    return 0;
}
