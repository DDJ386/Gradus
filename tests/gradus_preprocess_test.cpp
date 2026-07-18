#include "core/Context.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccMetadata.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"

#include <sstream>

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

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

namespace {

struct TestKey {
    uint64_t id{};

    uint64_t get_plain_key() const { return id; }

    bool operator==(const TestKey& other) const { return id == other.id; }
};

struct TestKeyComparator {
    int operator()(const TestKey& a, const TestKey& b) const {
        if (a.id < b.id) {
            return -1;
        }
        if (a.id > b.id) {
            return 1;
        }
        return 0;
    }
};

struct TestValueComparator {
    int operator()(const int& a, const int& b) const { return a == b ? 0 : 1; }
};

class TestTransaction : public star::GradusHotOccColdOccTransaction {
  public:
    TestTransaction(star::Partitioner& partitioner)
        : star::GradusHotOccColdOccTransaction(0, 0, partitioner, 0) {}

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
    uint64_t get_plain_key(const void* key) override {
        return static_cast<const TestKey*>(key)->get_plain_key();
    }

    int compare_key(const void* a, const void* b) override {
        return TestKeyComparator{}(*static_cast<const TestKey*>(a), *static_cast<const TestKey*>(b));
    }

    std::tuple<void*, void*> search(const void* key) override {
        CHECK(compare_key(key, &seed_key) == 0);
        return {&metadata, &value};
    }

    bool contains(const void* key) override { return compare_key(key, &seed_key) == 0; }
    void* search_value(const void* key) override { return std::get<1>(search(key)); }
    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }

    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override { CHECK(false); }
    bool insert(const void*, const void*, bool = false) override { CHECK(false); }
    bool remove(const void*) override { CHECK(false); }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override { CHECK(false); }
    void deserialize_value(const void*, star::StringPiece) override { CHECK(false); }
    void serialize_value(star::Encoder&, const void*) override { CHECK(false); }

    std::size_t key_size() const override { return sizeof(TestKey); }
    std::size_t value_size() const override { return sizeof(int); }
    std::size_t field_size() const override { return sizeof(int); }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 0; }
    int tableType() const override { return HASHMAP; }

    TestKey seed_key{7};
    star::GradusHotOccColdOccMetadataLocal metadata{true};
    int value{42};
};

class TestDatabase {
  public:
    using ContextType = star::Context;

    star::ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        CHECK(table_id == 0);
        CHECK(partition_id == 0);
        return const_cast<TestTable*>(&table);
    }

    TestTable table;
};

void test_preprocess_binds_write_value_from_matching_read() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.get_table = [&](std::size_t table_id, std::size_t partition_id) {
        return db.find_table(table_id, partition_id);
    };

    TestKey key{7};
    int value = 42;
    txn.search_for_update(0, 0, key, value);
    txn.update(0, 0, key, static_cast<int*>(nullptr));

    auto [meta, data] = db.find_table(0, 0)->search(&key);
    CHECK(meta != nullptr);
    CHECK(data != nullptr);
    txn.readSet[0].set_meta(meta);
    txn.readSet[0].bind_value(data);

    CHECK(txn.writeSet[0].get_value() == nullptr);

    protocol.preprocess(txn);

    CHECK(txn.writeSet[0].get_value() == data);
}

void test_preprocess_binds_hot_write_value_from_matching_read() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.get_table = [&](std::size_t table_id, std::size_t partition_id) {
        return db.find_table(table_id, partition_id);
    };

    TestKey key{7};
    int value = 42;
    txn.search_for_update(0, 0, key, value);
    txn.update(0, 0, key, static_cast<int*>(nullptr));

    auto [meta, data] = db.find_table(0, 0)->search(&key);
    CHECK(meta != nullptr);
    CHECK(data != nullptr);
    txn.readSet[0].set_meta(meta);
    txn.readSet[0].bind_value(data);

    star::GradusHotOccColdOccHotMetadata hot_metadata;
    star::GradusHotOccColdOccHotEntry hot_entry(&hot_metadata, data);
    txn.readSet[0].set_hot_entry(&hot_entry);
    txn.readSet[0].set_tid(11);

    CHECK(txn.writeSet[0].get_value() == nullptr);

    protocol.preprocess(txn);

    CHECK(txn.writeSet[0].get_hot_entry() == &hot_entry);
    CHECK(txn.writeSet[0].get_tid() == 11);
    CHECK(txn.writeSet[0].get_value() == data);
    CHECK(!txn.readSet[0].get_write_lock_bit());
}

void test_preprocess_preserves_explicit_hot_write_value() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.get_table = [&](std::size_t table_id, std::size_t partition_id) {
        return db.find_table(table_id, partition_id);
    };

    TestKey key{7};
    int read_value = 42;
    txn.search_for_update(0, 0, key, read_value);

    auto [meta, data] = db.find_table(0, 0)->search(&key);
    CHECK(meta != nullptr);
    CHECK(data != nullptr);
    txn.readSet[0].set_meta(meta);
    txn.readSet[0].bind_value(data);

    star::GradusHotOccColdOccHotMetadata hot_metadata;
    star::GradusHotOccColdOccHotEntry hot_entry(&hot_metadata, data);
    txn.readSet[0].set_hot_entry(&hot_entry);

    auto* write_value = static_cast<int*>(data);
    txn.update(0, 0, key, *write_value);

    CHECK(txn.writeSet[0].get_value() == data);

    protocol.preprocess(txn);

    CHECK(txn.writeSet[0].get_value() == data);
}

void test_preprocess_does_not_mark_read_key_write_locked() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.get_table = [&](std::size_t table_id, std::size_t partition_id) {
        return db.find_table(table_id, partition_id);
    };

    TestKey key{7};
    int value = 42;
    txn.search_for_update(0, 0, key, value);

    auto [meta, data] = db.find_table(0, 0)->search(&key);
    txn.readSet[0].set_meta(meta);
    txn.readSet[0].bind_value(data);
    auto* write_value = static_cast<int*>(data);
    txn.update(0, 0, key, *write_value);

    protocol.preprocess(txn);

    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(!txn.writeSet[0].get_write_lock_bit());
}

void test_lock_set_marks_matching_read_key_write_locked() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHotOccColdOcc<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.get_table = [&](std::size_t table_id, std::size_t partition_id) {
        return db.find_table(table_id, partition_id);
    };
    txn.message_flusher = []() {};
    txn.remote_request_handler = [](std::size_t) { return std::size_t{0}; };

    TestKey key{7};
    int value = 42;
    txn.search_for_update(0, 0, key, value);

    auto [meta, data] = db.find_table(0, 0)->search(&key);
    txn.readSet[0].set_meta(meta);
    txn.readSet[0].bind_value(data);
    {
        std::unique_lock latch(db.table.metadata);
        db.table.metadata.set_ownership(0);
        db.table.metadata.set_exclusive();
    }
    auto* write_value = static_cast<int*>(data);
    txn.update(0, 0, key, *write_value);

    protocol.preprocess(txn);

    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(!txn.writeSet[0].get_write_lock_bit());

    std::vector<std::unique_ptr<star::Message>> messages;
    messages.emplace_back(std::make_unique<star::Message>());

    CHECK(!protocol.acquire_write_locks(txn, messages));
    CHECK(txn.readSet[0].get_write_lock_bit());
    CHECK(txn.writeSet[0].get_write_lock_bit());

    db.table.metadata.unlock_row();
}

} // namespace

int main() {
    test_preprocess_binds_write_value_from_matching_read();
    test_preprocess_binds_hot_write_value_from_matching_read();
    test_preprocess_preserves_explicit_hot_write_value();
    test_preprocess_does_not_mark_read_key_write_locked();
    test_lock_set_marks_matching_read_key_write_locked();
    return 0;
}
