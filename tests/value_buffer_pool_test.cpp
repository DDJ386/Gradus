#include "common/ValueBufferPool.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/Gradus/GradusTransaction.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <thread>
#include <vector>

#include <glog/logging.h>

using namespace star;

namespace {

class TestTransaction : public GradusTransaction {
  public:
    TestTransaction(Partitioner& partitioner) : GradusTransaction(0, 0, partitioner, 0) {}

    size_t get_txn_type() override { return 0; }
    int32_t get_partition_count() override { return 1; }
    int32_t get_partition(int) override { return 0; }
    int32_t get_partition_granule_count(int) override { return 1; }
    int32_t get_granule(int, int) override { return 0; }
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    void reset_query() override {}
    TransactionResult execute(std::size_t) override { return TransactionResult::READY_TO_COMMIT; }
};

class TestTable : public ITable {
  public:
    uint64_t get_plain_key(const void*) override { return 0; }
    int compare_key(const void*, const void*) override { return 0; }
    std::tuple<void*, void*> search(const void*) override { return {nullptr, nullptr}; }
    bool contains(const void*) override { return false; }
    void* search_value(const void*) override { return nullptr; }
    void* search_metadata(const void*) override { return nullptr; }
    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override {}
    bool insert(const void*, const void*, bool = false) override { return false; }
    bool remove(const void*) override { return false; }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override {}
    void deserialize_value(const void*, StringPiece) override {}
    void serialize_value(Encoder&, const void*) override {}
    std::size_t key_size() const override { return sizeof(std::uint64_t); }
    std::size_t value_size() const override { return 32; }
    std::size_t field_size() const override { return 32; }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 0; }
    int tableType() const override { return HASHMAP; }
};

void test_value_buffer_pool_reuses_buffers_after_reset() {
    ValueBufferPool pool;

    auto* first = static_cast<char*>(pool.allocate(32));
    auto* second = static_cast<char*>(pool.allocate(32));
    CHECK_NE(first, second);

    pool.release(32, first);
    pool.release(32, second);

    auto* reused_first = static_cast<char*>(pool.allocate(32));
    auto* reused_second = static_cast<char*>(pool.allocate(32));

    std::array<char*, 2> original{first, second};
    CHECK(std::find(original.begin(), original.end(), reused_first) != original.end());
    CHECK(std::find(original.begin(), original.end(), reused_second) != original.end());
    CHECK_NE(reused_first, reused_second);
}

void test_value_buffer_pool_keeps_size_classes_separate() {
    ValueBufferPool pool;

    auto* small = pool.allocate(16);
    auto* large = pool.allocate(64);

    pool.release(16, small);
    pool.release(64, large);

    CHECK_EQ(pool.allocate(16), small);
    CHECK_EQ(pool.allocate(64), large);
}

void test_value_buffer_pool_batches_new_buffers() {
    ValueBufferPool pool;

    pool.allocate(24);

    CHECK_GE(pool.free_buffer_count_for_test(24), ValueBufferPool::kBatchSize - 1);
}

void test_transactions_return_buffers_to_shared_pool_on_reset() {
    ValueBufferPool pool;
    HashPartitioner partitioner(0, 1);
    TestTable table;

    TestTransaction first_txn(partitioner);
    TestTransaction second_txn(partitioner);
    first_txn.set_value_buffer_pool(&pool);
    second_txn.set_value_buffer_pool(&pool);
    first_txn.get_table = [&](std::size_t, std::size_t) { return &table; };
    second_txn.get_table = [&](std::size_t, std::size_t) { return &table; };

    auto* first_value = first_txn.allocate_value_buffer(0, 0);
    first_txn.reset();

    auto* second_value = second_txn.allocate_value_buffer(0, 0);

    CHECK_EQ(second_value, first_value);
}

void test_default_value_buffer_pool_is_thread_local() {
    HashPartitioner partitioner(0, 1);
    TestTable table;

    TestTransaction main_txn(partitioner);
    main_txn.get_table = [&](std::size_t, std::size_t) { return &table; };
    auto* main_value = main_txn.allocate_value_buffer(0, 0);
    main_txn.reset();

    void* other_thread_value = nullptr;
    std::thread other_thread([&]() {
        TestTransaction other_txn(partitioner);
        other_txn.get_table = [&](std::size_t, std::size_t) { return &table; };
        other_thread_value = other_txn.allocate_value_buffer(0, 0);
        other_txn.reset();
    });
    other_thread.join();

    CHECK_NE(other_thread_value, main_value);

    TestTransaction next_main_txn(partitioner);
    next_main_txn.get_table = [&](std::size_t, std::size_t) { return &table; };
    CHECK_EQ(next_main_txn.allocate_value_buffer(0, 0), main_value);
}

} // namespace

int main() {
    test_value_buffer_pool_reuses_buffers_after_reset();
    test_value_buffer_pool_keeps_size_classes_separate();
    test_value_buffer_pool_batches_new_buffers();
    test_transactions_return_buffers_to_shared_pool_on_reset();
    test_default_value_buffer_pool_is_thread_local();
}
