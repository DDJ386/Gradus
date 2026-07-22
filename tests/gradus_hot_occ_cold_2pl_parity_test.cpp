#include "core/Context.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLHot.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMessage.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLMetadata.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLRWKey.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLTransaction.h"
#include "tests/MessageBuffersFixture.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#define private public
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PL.h"
#undef private
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <glog/logging.h>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

namespace {

struct TestKey {
    uint64_t id{};

    uint64_t get_plain_key() const { return id; }
};

class TestTransaction : public star::GradusHotOccCold2PLTransaction {
  public:
    explicit TestTransaction(star::Partitioner& partitioner)
        : star::GradusHotOccCold2PLTransaction(0, 0, partitioner, 0) {}

    size_t get_txn_type() override { return 0; }
    int32_t get_partition_count() override { return 1; }
    int32_t get_partition(int) override { return 0; }
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    void reset_query() override {}
    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

class TestTable : public star::ITable {
  public:
    uint64_t get_plain_key(const void* key) override { return static_cast<const TestKey*>(key)->get_plain_key(); }

    int compare_key(const void* a, const void* b) override {
        const auto lhs = static_cast<const TestKey*>(a)->id;
        const auto rhs = static_cast<const TestKey*>(b)->id;
        if (lhs < rhs) {
            return -1;
        }
        if (lhs > rhs) {
            return 1;
        }
        return 0;
    }

    std::tuple<void*, void*> search(const void* key) override {
        if (compare_key(key, &seed_key) != 0) {
            return {nullptr, nullptr};
        }
        return {&remote_metadata, &value};
    }

    void* search_value(const void* key) override { return std::get<1>(search(key)); }
    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }
    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override { CHECK(false); }
    bool insert(const void*, const void*, bool = false) override { CHECK(false); }
    bool insert_alias(const void*, void*, bool = false) override { return false; }
    bool remove(const void*) override { CHECK(false); }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override { CHECK(false); }
    void update_alias(const void*, void*, std::function<void(const void*, void*)>) override {}
    void deserialize_value(const void*, star::StringPiece) override { CHECK(false); }
    void serialize_value(star::Encoder&, const void*) override { CHECK(false); }

    std::size_t key_size() const override { return sizeof(TestKey); }
    std::size_t value_size() const override { return sizeof(int); }
    std::size_t field_size() const override { return sizeof(int); }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 1; }
    int tableType() const override { return HASHMAP; }

    TestKey seed_key{7};
    star::GradusHotOccCold2PLMetadataRemote remote_metadata{true};
    int value{42};
};

class TestDatabase {
  public:
    using ContextType = star::Context;

    star::ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        CHECK(table_id == 0);
        CHECK(partition_id == 0 || partition_id == 1);
        return const_cast<TestTable*>(&table);
    }

    TestTable table;
};

void ensure_cxlalloc_initialized() {
    static std::once_flag once;
    std::call_once(once, [] { star::init_cxlalloc_for_given_thread(1, 0, 1, 0); });
}

void test_cold_read_response_for_update_locks_row() {
    ensure_cxlalloc_initialized();

    star::HashPartitioner partitioner(0, 2);
    TestTransaction txn(partitioner);
    TestTable table;
    TestKey key{7};
    int* read_value = nullptr;
    txn.search_for_update(0, 1, key, read_value);
    txn.pendingResponses = 1;

    auto* cxl_value = static_cast<int*>(cxlalloc_malloc(sizeof(int)));
    *cxl_value = 42;

    star::test::MessageBuffersTopology topology(2);
    auto sender = topology.make_endpoint(0);
    auto receiver = topology.make_endpoint(1);
    (void)star::GradusHotOccCold2PLMessageFactory::new_read_response_message(
        *sender, 1, 0, table, true, 11, star::cxl_pointer_to_offset(cxl_value), 0);
    CHECK_EQ(receiver->drain_public_buffer(1), 1);
    star::Message response;
    CHECK(receiver->try_receive(response));
    auto handler = star::GradusHotOccCold2PLMessageHandler::get_message_handlers()[static_cast<int>(
        star::GradusHotOccCold2PLMessage::READ_RESPONSE)];
    handler(response, *receiver, table, &txn);

    CHECK(txn.pendingResponses == 0);
    CHECK(!txn.has_abort_source());
    {
        std::shared_lock latch(table.remote_metadata);
        CHECK(table.remote_metadata.get_ownership() == star::GradusHotOccCold2PLMetadataRemote::Ownership::EXCLUSIVE);
        CHECK(table.remote_metadata.is_row_write_locked());
    }
    CHECK(txn.readSet[0].get_write_lock_bit());
    CHECK(txn.readSet[0].get_meta() == &table.remote_metadata);
    CHECK(txn.readSet[0].get_tid() == 11);
    CHECK(read_value == cxl_value);
    CHECK(txn.readSet[0].get_undo_value() != nullptr);
    CHECK_EQ(*read_value, *cxl_value);
    *read_value = 99;
    CHECK_EQ(*cxl_value, 99);
    std::memcpy(read_value, txn.readSet[0].get_undo_value(), sizeof(*read_value));
    CHECK_EQ(*cxl_value, 42);

    table.remote_metadata.unlock_row();
}

void test_lock_plan_skips_cold_locks_and_orders_hot_targets() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccCold2PL<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);

    TestKey cold_key{5};
    TestKey hot_delete_key{10};
    TestKey hot_write_key{20};
    int value = 1;
    star::GradusHotOccCold2PLHotMetadata delete_metadata{true, 1};
    star::GradusHotOccCold2PLHotMetadata write_metadata{true, 1};
    star::GradusHotOccCold2PLHotEntry delete_entry(&delete_metadata, &value);
    star::GradusHotOccCold2PLHotEntry write_entry(&write_metadata, &value);

    star::GradusHotOccCold2PLRWKey cold_write;
    cold_write.set_table_id(0);
    cold_write.set_partition_id(0);
    cold_write.set_key(&cold_key);
    cold_write.set_value(&value);
    cold_write.set_meta(&db.table.remote_metadata);
    cold_write.set_write_lock_bit();

    star::GradusHotOccCold2PLRWKey hot_write;
    hot_write.set_table_id(0);
    hot_write.set_partition_id(0);
    hot_write.set_key(&hot_write_key);
    hot_write.set_value(&value);
    hot_write.set_hot_entry(&write_entry);

    star::GradusHotOccCold2PLRWKey hot_delete;
    hot_delete.set_table_id(0);
    hot_delete.set_partition_id(0);
    hot_delete.set_key(&hot_delete_key);
    hot_delete.set_value(&value);
    hot_delete.set_hot_entry(&delete_entry);
    hot_delete.set_delete_request_bit();

    txn.writeSet.push_back(cold_write);
    txn.writeSet.push_back(hot_write);
    txn.deleteSet.push_back(hot_delete);

    auto plan = protocol.build_lock_plan(txn);

    CHECK(plan.size() == 2);
    CHECK(plan[0].kind == star::GradusHotOccCold2PL<TestDatabase>::LockTargetKind::Delete);
    CHECK(plan[0].index == 0);
    CHECK(plan[1].kind == star::GradusHotOccCold2PL<TestDatabase>::LockTargetKind::Write);
    CHECK(plan[1].index == 1);
}

void test_lock_prepared_target_waits_for_existing_hot_row_lock() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccCold2PL<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.remote_request_handler = [](std::size_t) { return std::size_t{0}; };

    TestKey key{7};
    int value = 1;
    star::GradusHotOccCold2PLHotMetadata metadata{true, 1};
    star::GradusHotOccCold2PLHotEntry entry(&metadata, &value);
    {
        std::unique_lock latch(metadata);
        CHECK(metadata.try_lock_row());
    }

    star::GradusHotOccCold2PLRWKey write;
    write.set_table_id(0);
    write.set_partition_id(0);
    write.set_key(&key);
    write.set_value(&value);
    write.set_hot_entry(&entry);
    txn.writeSet.push_back(write);

    std::thread unlocker([&metadata] {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        metadata.unlock_row();
    });

    auto plan = protocol.build_lock_plan(txn);
    CHECK(plan.size() == 1);
    CHECK(!protocol.lock_prepared_target(txn, plan[0]));
    unlocker.join();

    CHECK(!txn.has_abort_source());
    CHECK(txn.writeSet[0].get_write_lock_bit());
    CHECK(metadata.is_row_locked());
    metadata.unlock_row();
}

} // namespace

int main() {
    test_cold_read_response_for_update_locks_row();
    test_lock_plan_skips_cold_locks_and_orders_hot_targets();
    test_lock_prepared_target_waits_for_existing_hot_row_lock();
    return 0;
}
