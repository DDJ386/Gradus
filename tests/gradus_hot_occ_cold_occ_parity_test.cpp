#include "core/Context.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMessage.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMetadata.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccRWKey.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#define private public
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOcc.h"
#undef private
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

#include <chrono>
#include <cstdint>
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
    star::GradusHotOccColdOccMetadataRemote remote_metadata{true};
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

void test_read_response_for_update_does_not_lock_row() {
    ensure_cxlalloc_initialized();

    star::HashPartitioner partitioner(0, 2);
    TestTransaction txn(partitioner);
    TestTable table;
    TestKey key{7};
    int read_value = 0;
    txn.search_for_update(0, 1, key, read_value);
    txn.pendingResponses = 1;

    auto* cxl_value = static_cast<int*>(cxlalloc_malloc(sizeof(int)));
    *cxl_value = 42;

    star::Message response;
    (void)star::GradusHotOccColdOccMessageFactory::new_read_response_message(response, table, true, 11,
                                                                             star::cxl_pointer_to_offset(cxl_value), 0);

    std::vector<std::unique_ptr<star::Message>> messages;
    messages.emplace_back(std::make_unique<star::Message>());
    auto handler = star::GradusHotOccColdOccMessageHandler::get_message_handlers()[static_cast<int>(
        star::GradusHotOccColdOccMessage::READ_RESPONSE)];
    handler(*response.begin(), messages, 0, table, &txn);

    CHECK(txn.pendingResponses == 0);
    CHECK(!txn.has_abort_source());
    {
        std::shared_lock latch(table.remote_metadata);
        CHECK(table.remote_metadata.get_ownership() == star::GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE);
        CHECK(!table.remote_metadata.is_row_locked());
    }
    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(txn.readSet[0].get_meta() == &table.remote_metadata);
    CHECK(txn.readSet[0].get_tid() == 11);
    CHECK(read_value == 42);
}

void test_lock_plan_merges_writes_and_deletes_in_key_order() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);

    TestKey write_key{20};
    TestKey delete_key{10};
    int value = 1;

    star::GradusHotOccColdOccRWKey write;
    write.set_table_id(0);
    write.set_partition_id(0);
    write.set_key(&write_key);
    write.set_value(&value);
    write.set_meta(&db.table.remote_metadata);

    star::GradusHotOccColdOccRWKey del;
    del.set_table_id(0);
    del.set_partition_id(0);
    del.set_key(&delete_key);
    del.set_value(&value);
    del.set_meta(&db.table.remote_metadata);
    del.set_delete_request_bit();

    txn.writeSet.push_back(write);
    txn.deleteSet.push_back(del);

    auto plan = protocol.build_lock_plan(txn);

    CHECK(plan.size() == 2);
    CHECK(plan[0].kind == star::GradusHotOccColdOcc<TestDatabase>::LockTargetKind::Delete);
    CHECK(plan[0].index == 0);
    CHECK(plan[1].kind == star::GradusHotOccColdOcc<TestDatabase>::LockTargetKind::Write);
    CHECK(plan[1].index == 0);
}

void test_lock_prepared_target_waits_for_existing_row_lock() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.remote_request_handler = [](std::size_t) { return std::size_t{0}; };

    TestKey key{7};
    int value = 1;
    star::GradusHotOccColdOccMetadataLocal metadata{true};
    {
        std::unique_lock latch(metadata);
        metadata.set_ownership(0);
        metadata.set_exclusive();
        CHECK(metadata.try_lock_row());
    }

    star::GradusHotOccColdOccRWKey write;
    write.set_table_id(0);
    write.set_partition_id(0);
    write.set_key(&key);
    write.set_value(&value);
    write.set_meta(&metadata);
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

void test_lock_prepared_target_aborts_when_local_ownership_was_lost() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 2;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);

    TestKey key{7};
    int value = 1;
    star::GradusHotOccColdOccMetadataLocal metadata{true};
    {
        std::unique_lock latch(metadata);
        metadata.set_ownership(1);
        metadata.set_exclusive();
    }

    star::GradusHotOccColdOccRWKey write;
    write.set_table_id(0);
    write.set_partition_id(0);
    write.set_key(&key);
    write.set_value(&value);
    write.set_meta(&metadata);
    txn.writeSet.push_back(write);

    auto plan = protocol.build_lock_plan(txn);
    CHECK(plan.size() == 1);
    CHECK(protocol.lock_prepared_target(txn, plan[0]));
    CHECK(txn.is_abort_ownership());
    CHECK(!txn.writeSet[0].get_write_lock_bit());
    CHECK(!metadata.is_row_locked());
}

} // namespace

int main() {
    star::GradusHotOccColdOccRWKey key;
    key.set_read_request_bit();
    CHECK(key.get_read_request_bit());

    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    CHECK(txn.readSet.empty());
    test_read_response_for_update_does_not_lock_row();
    test_lock_plan_merges_writes_and_deletes_in_key_order();
    test_lock_prepared_target_waits_for_existing_row_lock();
    test_lock_prepared_target_aborts_when_local_ownership_was_lost();
    return 0;
}
