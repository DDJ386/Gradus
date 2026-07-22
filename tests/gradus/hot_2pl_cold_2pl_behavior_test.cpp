#include "core/Context.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "common/CXL_EBR.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLHot.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLMetadata.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLRWKey.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLTransaction.h"
#include "tests/MessageBuffersFixture.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#define private public
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PL.h"
#undef private
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

#include <glog/logging.h>

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <vector>

namespace {

class TestTransaction : public star::GradusHot2PLCold2PLTransaction {
  public:
    explicit TestTransaction(star::Partitioner& partitioner)
        : star::GradusHot2PLCold2PLTransaction(0, 0, partitioner, 0) {}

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
    uint64_t get_plain_key(const void* key) override { return *static_cast<const std::uint64_t*>(key); }

    int compare_key(const void* a, const void* b) override {
        const auto lhs = *static_cast<const std::uint64_t*>(a);
        const auto rhs = *static_cast<const std::uint64_t*>(b);
        if (lhs < rhs) {
            return -1;
        }
        if (lhs > rhs) {
            return 1;
        }
        return 0;
    }

    std::tuple<void*, void*> search(const void*) override { return {&metadata, &value}; }
    void* search_value(const void* key) override { return std::get<1>(search(key)); }
    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }

    void scan(const void*, std::function<bool(const void*, void*, void*, bool)>) override { CHECK(false); }
    bool insert(const void*, const void*, bool = false) override { CHECK(false); }
    bool remove(const void*) override { CHECK(false); }
    void update(const void*, const void*, std::function<void(const void*, const void*)>) override { CHECK(false); }
    void deserialize_value(const void*, star::StringPiece) override { CHECK(false); }
    void serialize_value(star::Encoder&, const void*) override { CHECK(false); }

    std::size_t key_size() const override { return sizeof(std::uint64_t); }
    std::size_t value_size() const override { return sizeof(std::uint64_t); }
    std::size_t field_size() const override { return sizeof(std::uint64_t); }
    std::size_t tableID() const override { return 0; }
    std::size_t partitionID() const override { return 0; }
    int tableType() const override { return HASHMAP; }

    star::GradusHot2PLCold2PLMetadataLocal metadata{true};
    std::uint64_t value{42};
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

void prepare_exclusive_ownership(star::GradusHot2PLCold2PLMetadataLocal& metadata) {
    metadata.set_ownership(0);
    metadata.set_exclusive();
}

void prepare_exclusive_ownership(star::GradusHot2PLCold2PLMetadataRemote& metadata) {
    metadata.set_ownership(star::GradusHot2PLCold2PLMetadataRemote::Ownership::EXCLUSIVE);
}

template <class Metadata> void check_2pl_metadata_row_lock() {
    Metadata metadata{true};
    std::unique_lock latch(metadata);

    CHECK(metadata.try_lock_row_read());
    CHECK(metadata.is_row_locked());
    CHECK(metadata.is_row_read_locked());
    CHECK(!metadata.is_row_write_locked());

    CHECK(metadata.try_lock_row_read());
    CHECK(!metadata.try_lock_row());

    metadata.unlock_row_read();
    CHECK(metadata.is_row_locked());
    CHECK(!metadata.try_lock_row());

    metadata.unlock_row_read();
    CHECK(!metadata.is_row_locked());
    prepare_exclusive_ownership(metadata);
    CHECK(metadata.try_lock_row());
    CHECK(metadata.is_row_locked());
    CHECK(!metadata.is_row_read_locked());
    CHECK(metadata.is_row_write_locked());
    CHECK(!metadata.try_lock_row_read());
    metadata.unlock_row();
    CHECK(!metadata.is_row_locked());
}

void check_hot_metadata_row_lock() {
    star::GradusHot2PLCold2PLHotMetadata metadata{true, 1};
    std::unique_lock latch(metadata);

    CHECK(metadata.try_lock_row_read());
    CHECK(metadata.is_row_locked());
    CHECK(metadata.is_row_read_locked());
    CHECK(!metadata.is_row_write_locked());

    CHECK(metadata.try_lock_row_read());
    CHECK(!metadata.try_lock_row());

    metadata.unlock_row_read();
    CHECK(metadata.is_row_locked());
    CHECK(!metadata.try_lock_row());

    metadata.unlock_row_read();
    CHECK(!metadata.is_row_locked());
    CHECK(metadata.try_lock_row());
    CHECK(metadata.is_row_locked());
    CHECK(!metadata.is_row_read_locked());
    CHECK(metadata.is_row_write_locked());
    CHECK(!metadata.try_lock_row_read());
    metadata.unlock_row();
    CHECK(!metadata.is_row_locked());
}

void check_rwkey_preserves_sample_and_read_lock_state() {
    star::GradusHot2PLCold2PLRWKey key;
    key.set_hotset_sample_bit();
    key.set_read_lock_bit();
    CHECK(key.get_hotset_sample_bit());
    CHECK(key.get_read_lock_bit());

    key.set_write_lock_bit();
    CHECK(key.get_hotset_sample_bit());
    CHECK(key.get_read_lock_bit());
    CHECK(key.get_write_lock_bit());

    key.clear_read_lock_bit();
    CHECK(key.get_hotset_sample_bit());
    CHECK(!key.get_read_lock_bit());
    CHECK(key.get_write_lock_bit());
}

void check_lock_set_skips_prelocked_hot_write_key() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.gradus_hot_runtime = nullptr;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    star::GradusHot2PLCold2PL<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.remote_request_handler = [](std::size_t) { return std::size_t{0}; };

    std::uint64_t key = 7;
    star::GradusHot2PLCold2PLHotMetadata hot_metadata{true, 1};
    {
        std::unique_lock latch(hot_metadata);
        CHECK(hot_metadata.try_lock_row());
    }
    star::GradusHot2PLCold2PLHotEntry hot_entry(&hot_metadata, &db.table.value);

    star::GradusHot2PLCold2PLRWKey write_key;
    write_key.set_table_id(0);
    write_key.set_partition_id(0);
    write_key.set_key(&key);
    write_key.set_value(&db.table.value);
    write_key.set_hot_entry(&hot_entry);
    write_key.set_write_lock_bit();
    txn.writeSet.push_back(write_key);

    star::test::MessageBuffersTopology topology(1);
    auto buffers = topology.make_endpoint(0);
    CHECK(!protocol.lock_set(txn, txn.writeSet, *buffers));
    CHECK(txn.writeSet[0].get_write_lock_bit());
    CHECK(hot_metadata.is_row_write_locked());
    hot_metadata.unlock_row();
}

void check_write_intent_read_uses_shared_value_with_undo() {
    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    std::uint64_t key = 7;
    std::uint64_t* value = nullptr;
    std::uint64_t shared_value = 42;

    txn.search_for_update(0, 0, key, value);
    txn.bind_read_value(txn.readSet[0], &shared_value, sizeof(shared_value));

    CHECK(value == &shared_value);
    CHECK(txn.readSet[0].get_undo_value() != nullptr);
    CHECK_EQ(*value, shared_value);
    *value = 99;
    CHECK_EQ(shared_value, 99);
    std::memcpy(value, txn.readSet[0].get_undo_value(), sizeof(shared_value));
    CHECK_EQ(shared_value, 42);
}

void check_commit_keeps_in_place_value() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;

    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    {
        std::unique_lock latch(db.table.metadata);
        prepare_exclusive_ownership(db.table.metadata);
        CHECK(db.table.metadata.try_lock_row());
    }

    star::GradusHot2PLCold2PL<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.commit_tid = 10;
    std::uint64_t key = 7;
    db.table.value = 99;
    star::GradusHot2PLCold2PLRWKey write_key;
    write_key.set_table_id(0);
    write_key.set_partition_id(0);
    write_key.set_key(&key);
    write_key.set_value(&db.table.value);
    write_key.set_meta(&db.table.metadata);
    write_key.set_write_lock_bit();

    protocol.commit_cold_write(txn, write_key, &db.table);

    CHECK_EQ(db.table.value, 99);
    CHECK(!db.table.metadata.is_row_locked());
}

void check_abort_restores_in_place_write() {
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    star::HashPartitioner partitioner(0, 1);
    TestDatabase db;
    {
        std::unique_lock latch(db.table.metadata);
        prepare_exclusive_ownership(db.table.metadata);
    }
    star::GradusHot2PLCold2PL<TestDatabase> protocol(db, context, partitioner);
    TestTransaction txn(partitioner);
    txn.remote_request_handler = [](std::size_t) { return std::size_t{0}; };

    std::uint64_t key = 7;
    std::uint64_t* value = nullptr;
    txn.search_for_update(0, 0, key, value);
    auto& read_key = txn.readSet[0];
    read_key.set_meta(&db.table.metadata);
    {
        std::unique_lock latch(db.table.metadata);
        CHECK(db.table.metadata.try_lock_row());
    }
    read_key.set_write_lock_bit();
    txn.bind_read_value(read_key, &db.table.value, sizeof(db.table.value));
    *value = 99;
    txn.set_abort_source(star::GradusHot2PLCold2PLAbortSource::LOCK_UNKNOWN);

    star::test::MessageBuffersTopology topology(1);
    auto buffers = topology.make_endpoint(0);
    protocol.abort(txn, *buffers);

    CHECK_EQ(db.table.value, 42);
    CHECK(!db.table.metadata.is_row_locked());
}

} // namespace

int main() {
    check_2pl_metadata_row_lock<star::GradusHot2PLCold2PLMetadataLocal>();
    check_2pl_metadata_row_lock<star::GradusHot2PLCold2PLMetadataRemote>();
    check_hot_metadata_row_lock();
    check_rwkey_preserves_sample_and_read_lock_state();
    check_lock_set_skips_prelocked_hot_write_key();
    check_write_intent_read_uses_shared_value_with_undo();
    check_commit_keeps_in_place_value();
    check_abort_restores_in_place_write();
    return 0;
}
