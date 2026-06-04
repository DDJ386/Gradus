#include "common/CXLTransport.h"
#include "common/CXL_EBR.h"
#include "common/Random.h"
#include "core/Context.h"
#include "protocol/Gradus/GradusExecutor.h"
#include "protocol/Gradus/GradusHot.h"
#include "protocol/Gradus/GradusTransaction.h"

#include <gflags/gflags.h>

#include <atomic>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>
#include <vector>

namespace star {
bool warmed_up = true;
}

DECLARE_int32(host_num);
DECLARE_uint64(gradus_hotset_heap_capacity);

namespace {

template <typename T>
concept HasHotLockMode = requires {
    typename T::HotLockMode;
};

template <typename T>
concept HasHotLockAccessors = requires(T key) {
    key.get_hot_lock_mode();
    key.clear_hot_lock();
};

template <typename T>
concept HasHotMetadataValidateRead = requires(const T metadata, uint64_t tid) {
    metadata.validate_read(tid);
};

template <typename T>
concept HasHotMetadataValidateReadWord = requires(const T metadata, uint64_t begin_word, uint64_t end_word) {
    metadata.validate_read_word(begin_word, end_word);
};

template <typename T>
concept HasHotMetadataValidateLockedWrite = requires(const T metadata, uint64_t tid) {
    metadata.validate_locked_write(tid);
};

static_assert(!HasHotLockMode<star::GradusRWKey>);
static_assert(!HasHotLockAccessors<star::GradusRWKey>);
static_assert(!HasHotMetadataValidateRead<star::GradusHotMetadata>);
static_assert(!HasHotMetadataValidateReadWord<star::GradusHotMetadata>);
static_assert(!HasHotMetadataValidateLockedWrite<star::GradusHotMetadata>);

void ensure_cxlalloc_initialized() {
    static std::once_flag once;
    std::call_once(once, [] { star::init_cxlalloc_for_given_thread(1, 0, 1, 0); });
}

star::GradusHotKey make_hot_key(std::uint64_t key, std::size_t table_id = 7) {
    return star::GradusHotKey(&key, sizeof(key), table_id);
}

const star::GradusHotSample* find_sample(const std::vector<star::GradusHotSample>& samples,
                                         const star::GradusHotKey& key) {
    auto it = std::find_if(samples.begin(), samples.end(), [&](const auto& sample) { return sample.key == key; });
    return it == samples.end() ? nullptr : &*it;
}

std::size_t sampler_shard_for(const star::GradusHotKey& key, std::size_t shard_count) {
    return star::GradusHotKeyHash{}(key) % shard_count;
}

star::GradusHotKey make_hot_key_for_sampler_shard(std::size_t shard, std::size_t shard_count, std::uint64_t start) {
    for (std::uint64_t value = start; value < start + 100000; ++value) {
        auto key = make_hot_key(value);
        if (sampler_shard_for(key, shard_count) == shard) {
            return key;
        }
    }
    CHECK(false);
    return make_hot_key(start);
}

void test_sampler_tracks_top_keys() {
    star::GradusHotSampler sampler(2, 16, 2);

    star::GradusHotKey hot_a = make_hot_key(1);
    star::GradusHotKey hot_b = make_hot_key(2);
    star::GradusHotKey hot_c = make_hot_key(3);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_b, 12);
    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_c, 13);

    auto snapshot = sampler.snapshot_and_clear();
    CHECK(snapshot.size() == 2);
    auto* hot_a_sample = find_sample(snapshot, hot_a);
    CHECK(hot_a_sample != nullptr);
    CHECK(hot_a_sample->partition_id == 11);
    CHECK(hot_a_sample->counter == 3);
    CHECK(sampler.size() == 0);

    sampler.record_sample(hot_b, 12);
    auto next_snapshot = sampler.snapshot();
    CHECK(next_snapshot.size() == 1);
    CHECK(next_snapshot[0].key == hot_b);
    CHECK(next_snapshot[0].partition_id == 12);
    CHECK(next_snapshot[0].counter == 1);
}

void test_sampler_decay_scales_entries_and_sketch_counts() {
    star::GradusHotSampler sampler(2, 16, 2);

    star::GradusHotKey hot_a = make_hot_key(1);
    star::GradusHotKey hot_b = make_hot_key(2);

    for (std::size_t i = 0; i < 10; ++i) {
        sampler.record_sample(hot_a, 11);
    }
    sampler.record_sample(hot_b, 12);

    auto snapshot = sampler.snapshot_and_decay(0.8);
    CHECK(snapshot.size() == 2);
    auto* hot_a_sample = find_sample(snapshot, hot_a);
    CHECK(hot_a_sample != nullptr);
    CHECK(hot_a_sample->counter == 10);

    auto decayed_snapshot = sampler.snapshot();
    CHECK(decayed_snapshot.size() == 2);
    auto* decayed_hot_a_sample = find_sample(decayed_snapshot, hot_a);
    auto* decayed_hot_b_sample = find_sample(decayed_snapshot, hot_b);
    CHECK(decayed_hot_a_sample != nullptr);
    CHECK(decayed_hot_a_sample->counter == 8);
    CHECK(decayed_hot_b_sample != nullptr);
    CHECK(decayed_hot_b_sample->counter == 0);

    auto next_counter = sampler.record_sample(hot_a, 11);
    CHECK(next_counter == 9);

    auto next_snapshot = sampler.snapshot();
    auto* next_hot_a_sample = find_sample(next_snapshot, hot_a);
    CHECK(next_hot_a_sample != nullptr);
    CHECK(next_hot_a_sample->counter == 9);
}

void test_sampler_zero_decay_matches_clear_behavior() {
    star::GradusHotSampler sampler(2, 16, 2);

    star::GradusHotKey hot_a = make_hot_key(1);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);

    auto snapshot = sampler.snapshot_and_decay(0);
    CHECK(snapshot.size() == 1);
    CHECK(sampler.size() == 0);

    auto next_counter = sampler.record_sample(hot_a, 11);
    CHECK(next_counter == 1);
}

void test_context_defaults_to_gradus_sample_decay() {
    star::Context context;
    CHECK(context.gradus_hotset_sample_decay_factor == 0.8);
    CHECK(context.gradus_hotset_heap_shard_count == 64);
}

void test_setup_context_binds_hotset_size_to_heap_capacity_times_host_count() {
    const auto old_host_num = FLAGS_host_num;
    const auto old_heap_capacity = FLAGS_gradus_hotset_heap_capacity;

    FLAGS_host_num = 3;
    FLAGS_gradus_hotset_heap_capacity = 7;

    star::Context context;
    star::setup_context(context);

    CHECK(context.coordinator_num == 3);
    CHECK(context.gradus_hotset_heap_capacity == 7);
    CHECK(context.gradus_hotset_size == 21);

    FLAGS_host_num = old_host_num;
    FLAGS_gradus_hotset_heap_capacity = old_heap_capacity;
}

void test_sampler_clear_resets_sketch_counts() {
    star::GradusHotSampler sampler(2, 16, 2);

    star::GradusHotKey hot_a = make_hot_key(1);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);
    sampler.clear();

    sampler.record_sample(hot_a, 11);
    auto snapshot = sampler.snapshot();
    CHECK(snapshot.size() == 1);
    CHECK(snapshot[0].key == hot_a);
    CHECK(snapshot[0].counter == 1);
}

void test_sampler_snapshot_preserves_heap_order_for_equal_counters() {
    star::GradusHotSampler sampler(2, 16, 2);

    star::GradusHotKey first = make_hot_key(100);
    star::GradusHotKey second = make_hot_key(1);

    sampler.record_sample(first, 11);
    sampler.record_sample(second, 12);

    auto snapshot = sampler.snapshot();
    CHECK(snapshot.size() == 2);
    CHECK(snapshot[0].key == first);
    CHECK(snapshot[0].counter == 1);
    CHECK(snapshot[1].key == second);
    CHECK(snapshot[1].counter == 1);
}

void test_sampler_splits_capacity_across_hash_shards() {
    constexpr std::size_t shard_count = 2;
    star::GradusHotSampler sampler(2, 16, 2, shard_count);

    auto shard0_cold = make_hot_key_for_sampler_shard(0, shard_count, 1000);
    auto shard0_hot = make_hot_key_for_sampler_shard(0, shard_count, 2000);
    auto shard1_key = make_hot_key_for_sampler_shard(1, shard_count, 3000);

    sampler.record_sample(shard0_cold, 10);
    sampler.record_sample(shard1_key, 11);
    sampler.record_sample(shard0_hot, 12);
    sampler.record_sample(shard0_hot, 12);

    auto snapshot = sampler.snapshot();
    CHECK(snapshot.size() == 2);
    CHECK(sampler.size() == 2);
    CHECK(find_sample(snapshot, shard0_cold) == nullptr);

    auto* shard0_sample = find_sample(snapshot, shard0_hot);
    CHECK(shard0_sample != nullptr);
    CHECK(shard0_sample->partition_id == 12);
    CHECK(shard0_sample->counter == 2);

    auto* shard1_sample = find_sample(snapshot, shard1_key);
    CHECK(shard1_sample != nullptr);
    CHECK(shard1_sample->partition_id == 11);
    CHECK(shard1_sample->counter == 1);
}

void test_hotset_supports_insert_and_readback() {
    ensure_cxlalloc_initialized();

    constexpr std::size_t key_count = 1024;
    star::GradusHotSet hot_set(key_count);

    for (std::size_t i = 0; i < key_count; ++i) {
        const auto value = static_cast<std::uint64_t>(i);
        CHECK(hot_set.insert(make_hot_key(value), star::GradusHotEntry(value + 1)));
    }

    CHECK(hot_set.size() == key_count);
    CHECK(!hot_set.insert(make_hot_key(1), star::GradusHotEntry(12345)));

    for (std::size_t i = 0; i < key_count; ++i) {
        auto* entry = hot_set.find(make_hot_key(i));
        CHECK(entry != nullptr);
        CHECK(reinterpret_cast<std::uintptr_t>(entry->value) == i + 1);
    }
    CHECK(hot_set.find(make_hot_key(999999)) == nullptr);
}

void test_hotset_does_not_grow_past_declared_capacity() {
    star::GradusHotSet hot_set(1);

    CHECK(hot_set.insert(make_hot_key(1), star::GradusHotEntry(11)));
    CHECK(!hot_set.insert(make_hot_key(2), star::GradusHotEntry(22)));
    CHECK(hot_set.size() == 1);
    CHECK(hot_set.find(make_hot_key(1)) != nullptr);
    CHECK(hot_set.find(make_hot_key(2)) == nullptr);
}

void test_hotset_deduplicates_inserts() {
    constexpr std::size_t insert_count = 8;
    star::GradusHotSet hot_set(insert_count);
    const auto key = make_hot_key(42);

    std::atomic<std::size_t> inserted_count{0};
    for (std::size_t i = 0; i < insert_count; ++i) {
        if (hot_set.insert(key, star::GradusHotEntry(99))) {
            inserted_count.fetch_add(1, std::memory_order_relaxed);
        }
    }

    CHECK(inserted_count.load(std::memory_order_relaxed) == 1);
    CHECK(hot_set.size() == 1);
    auto* entry = hot_set.find(key);
    CHECK(entry != nullptr);
    CHECK(reinterpret_cast<std::uintptr_t>(entry->value) == 99);
}

void test_hot_metadata_uses_occ_write_latch_and_versions() {
    star::GradusHotMetadata metadata;

    CHECK(metadata.load_tid() == 0);
    CHECK(!metadata.is_valid());

    metadata.set_valid(true);
    CHECK(metadata.is_valid());
    CHECK(metadata.load_tid() == 0);
    {
        std::unique_lock latch(metadata);
        CHECK(metadata.try_lock_row());
        CHECK(!metadata.try_lock_row());
        CHECK(metadata.is_row_locked());
    }
    CHECK(metadata.is_row_locked());
    metadata.unlock_after_write(2, true, 17);

    CHECK(metadata.is_valid());
    CHECK(metadata.load_tid() == 17);
    {
        std::shared_lock latch(metadata);
        CHECK(metadata.has_ownership(2));
    }
    CHECK(metadata.load_tid() != 0);
    CHECK(metadata.load_tid() == 17);

    {
        std::unique_lock latch(metadata);
        CHECK(metadata.try_lock_row());
        CHECK(metadata.is_row_locked());
    }
    metadata.unlock_after_write(0, false, 25);
    CHECK(!metadata.is_valid());
    CHECK(metadata.load_tid() == 25);
    {
        std::shared_lock latch(metadata);
        CHECK(!metadata.has_ownership(2));
    }
}

void test_hot_metadata_tracks_valid_and_ownership_bits() {
    star::GradusHotMetadata metadata;

    CHECK(!metadata.is_valid());
    metadata.set_valid(true);
    CHECK(metadata.is_valid());
    metadata.set_valid(false);
    CHECK(!metadata.is_valid());

    {
        std::unique_lock latch(metadata);
        CHECK(!metadata.has_ownership(2));
        metadata.set_valid(true);
        metadata.set_ownership(2);
        CHECK(metadata.has_ownership(2));
        metadata.set_ownership(5);
        CHECK(metadata.has_ownership(2));
        CHECK(metadata.has_ownership(5));
        metadata.clear_ownership();
        CHECK(!metadata.has_ownership(2));
        CHECK(!metadata.has_ownership(5));
    }
}

void test_hot_entry_constructs_initialized_metadata_without_latch_updates() {
    static_assert(!std::is_constructible_v<star::GradusHotMetadata, bool, uint16_t, uint64_t>);
    static_assert(!std::is_constructible_v<star::GradusHotEntry, uint64_t, bool, uint16_t, uint64_t>);

    star::GradusHotMetadata metadata(true, 1U << 3);

    CHECK(metadata.is_valid());
    CHECK(metadata.load_tid() == 0);
    {
        std::shared_lock latch(metadata);
        CHECK(metadata.has_ownership(3));
    }

    star::GradusHotMetadata entry_metadata(true, (1U << 2) | (1U << 5));
    star::GradusHotEntry entry(&entry_metadata, reinterpret_cast<void*>(12345));

    CHECK(reinterpret_cast<std::uintptr_t>(entry.value) == 12345);
    CHECK(entry.metadata == &entry_metadata);
    CHECK(entry.hot_metadata().is_valid());
    CHECK(entry.hot_metadata().load_tid() == 0);
    CHECK(!entry.hot_metadata().is_locked());
    CHECK(!entry.hot_metadata().is_row_locked());

    {
        std::shared_lock latch(entry.hot_metadata());
        CHECK(entry.hot_metadata().has_ownership(2));
        CHECK(entry.hot_metadata().has_ownership(5));
        CHECK(!entry.hot_metadata().has_ownership(1));
    }

    star::GradusHotMetadata missing_metadata(false, 0);
    star::GradusHotEntry missing_entry(&missing_metadata, nullptr);
    CHECK(!missing_entry.hot_metadata().is_valid());
    CHECK(missing_entry.value == nullptr);
}

void test_hot_metadata_exposes_standard_latch_and_row_lock_interfaces() {
    star::GradusHotMetadata metadata;
    metadata.set_valid(true);

    {
        std::shared_lock read_latch(metadata);
        CHECK(metadata.is_shared_locked());
        CHECK(metadata.is_locked());
        CHECK(!metadata.try_lock());
    }
    CHECK(!metadata.is_locked());

    {
        std::unique_lock write_latch(metadata);
        CHECK(metadata.is_exclusive_locked());
        CHECK(metadata.is_locked());
        CHECK(!metadata.try_lock());
        CHECK(!metadata.try_lock_shared());
        CHECK(metadata.try_lock_row());
        CHECK(!metadata.try_lock_row());
        CHECK(metadata.is_row_locked());
        metadata.unlock_row();
        CHECK(!metadata.is_row_locked());
    }
    CHECK(!metadata.is_locked());

    {
        std::unique_lock try_latch(metadata, std::try_to_lock);
        CHECK(try_latch.owns_lock());
        metadata.lock_row();
    }
    CHECK(metadata.is_row_locked());
    metadata.unlock_row();
}

class GradusHotScanTestTable : public star::ITable {
  public:
    static constexpr std::size_t kTableId = 7;
    static constexpr std::size_t kPartitionId = 0;

    GradusHotScanTestTable() : value(star::CXLHWccAllocator<std::uint64_t>::allocate(1)) {
        *value = kBottomValue;
        std::unique_lock lock(metadata);
        metadata.set_valid(true);
        metadata.set_ownership(0);
    }

    ~GradusHotScanTestTable() override { star::CXLHWccAllocator<std::uint64_t>::deallocate(value); }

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

    std::tuple<void*, void*> search(const void* key) override {
        search_count.fetch_add(1, std::memory_order_acq_rel);
        if (!has_row || compare_key(key, &row_key) != 0) {
            return {nullptr, nullptr};
        }
        return {&metadata, value.get()};
    }

    void* search_value(const void* key) override { return std::get<1>(search(key)); }

    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }

    void scan(const void* min_key, std::function<bool(const void*, void*, void*, bool)> scan_processor) override {
        if (has_row && compare_key(&row_key, min_key) >= 0) {
            scan_processor(&row_key, &metadata, value.get(), true);
        }
    }

    bool insert(const void*, const void*, bool = false) override { return false; }

    bool remove(const void*) override {
        has_row = false;
        return true;
    }

    void update(
        const void* key, const void* new_value,
        std::function<void(const void*, const void*)> on_update = [](const void*, const void*) {}) override {
        CHECK(compare_key(key, &row_key) == 0);
        std::memcpy(value.get(), new_value, sizeof(std::uint64_t));
        on_update(key, new_value);
    }

    void deserialize_value(const void*, star::StringPiece) override {}

    void serialize_value(star::Encoder&, const void*) override {}

    std::size_t key_size() const override { return sizeof(std::uint64_t); }

    std::size_t value_size() const override { return sizeof(std::uint64_t); }

    std::size_t field_size() const override { return 1; }

    std::size_t tableID() const override { return kTableId; }

    std::size_t partitionID() const override { return kPartitionId; }

    int tableType() const override { return star::ITable::BTREE; }

    void set_local_tid(std::uint64_t tid) { metadata.store_tid(tid); }

    std::size_t local_ownership_count() {
        std::shared_lock lock(metadata);
        return metadata.ownership_count();
    }

    bool local_is_shared() {
        std::shared_lock lock(metadata);
        return metadata.is_shared();
    }

    void reset_search_count() { search_count.store(0, std::memory_order_relaxed); }

    std::size_t get_search_count() const { return search_count.load(std::memory_order_acquire); }

    static constexpr std::uint64_t kKey = 42;
    static constexpr std::uint64_t kBottomValue = 111;

  private:
    std::uint64_t row_key{kKey};
    star::GradusMetadataLocal metadata{true};
    star::CXLOffsetPtr<std::uint64_t> value;
    bool has_row{true};
    std::atomic<std::size_t> search_count{0};
};

class GradusHotScanTestDatabase {
  public:
    using ContextType = star::Context;
    using RandomType = star::Random;

    star::ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        CHECK(table_id == GradusHotScanTestTable::kTableId);
        CHECK(partition_id == GradusHotScanTestTable::kPartitionId);
        return const_cast<GradusHotScanTestTable*>(&table);
    }

    mutable GradusHotScanTestTable table;
    std::atomic<std::uint64_t> global_total_commit{0};
};

class GradusHotRemoteTestTable : public star::ITable {
  public:
    static constexpr std::size_t kTableId = 7;
    static constexpr std::size_t kPartitionId = 0;

    GradusHotRemoteTestTable() : value(star::CXLHWccAllocator<std::uint64_t>::allocate(1)) {
        *value = kBottomValue;
        std::unique_lock lock(metadata);
        metadata.set_ownership(star::GradusMetadataRemote::Ownership::EXCLUSIVE);
        metadata.store_tid(13);
    }

    ~GradusHotRemoteTestTable() override { star::CXLHWccAllocator<std::uint64_t>::deallocate(value); }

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

    std::tuple<void*, void*> search(const void* key) override {
        if (compare_key(key, &row_key) != 0) {
            return {nullptr, nullptr};
        }
        return {&metadata, value.get()};
    }

    void* search_value(const void* key) override { return std::get<1>(search(key)); }

    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }

    void scan(const void* min_key, std::function<bool(const void*, void*, void*, bool)> scan_processor) override {
        if (compare_key(&row_key, min_key) >= 0) {
            scan_processor(&row_key, &metadata, value.get(), true);
        }
    }

    bool insert(const void*, const void*, bool = false) override { return false; }

    bool remove(const void*) override { return false; }

    void update(
        const void* key, const void* new_value,
        std::function<void(const void*, const void*)> on_update = [](const void*, const void*) {}) override {
        CHECK(compare_key(key, &row_key) == 0);
        std::memcpy(value.get(), new_value, sizeof(std::uint64_t));
        on_update(key, new_value);
    }

    void deserialize_value(const void*, star::StringPiece) override {}

    void serialize_value(star::Encoder&, const void*) override {}

    std::size_t key_size() const override { return sizeof(std::uint64_t); }

    std::size_t value_size() const override { return sizeof(std::uint64_t); }

    std::size_t field_size() const override { return 1; }

    std::size_t tableID() const override { return kTableId; }

    std::size_t partitionID() const override { return kPartitionId; }

    int tableType() const override { return star::ITable::BTREE; }

    star::GradusMetadataRemote::Ownership ownership() const {
        std::shared_lock lock(metadata);
        return metadata.get_ownership();
    }

    static constexpr std::uint64_t kKey = 42;
    static constexpr std::uint64_t kBottomValue = 111;

  private:
    std::uint64_t row_key{kKey};
    mutable star::GradusMetadataRemote metadata{true};
    star::CXLOffsetPtr<std::uint64_t> value;
};

class GradusHotRemoteTestDatabase {
  public:
    star::ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        CHECK(table_id == GradusHotRemoteTestTable::kTableId);
        CHECK(partition_id == GradusHotRemoteTestTable::kPartitionId);
        return const_cast<GradusHotRemoteTestTable*>(&table);
    }

    mutable GradusHotRemoteTestTable table;
};

struct GradusHotNeverMasterPartitioner {
    bool has_master_partition(std::size_t) const { return false; }

    std::size_t master_coordinator(std::size_t) const { return 1; }
};

class GradusHotScanTestWorkload {
  public:
    using DatabaseType = GradusHotScanTestDatabase;
    using TransactionType = star::GradusTransaction;
    using StorageType = int;

    GradusHotScanTestWorkload(std::size_t, DatabaseType&, star::Random&, star::Partitioner&) {}

    std::unique_ptr<TransactionType> next_transaction(const star::Context&, std::size_t, std::size_t) {
        return nullptr;
    }
};

class GradusHotScanTestTransaction : public star::GradusTransaction {
  public:
    GradusHotScanTestTransaction(std::size_t coordinator_id, std::size_t partition_id, star::Partitioner& partitioner)
        : GradusTransaction(coordinator_id, partition_id, partitioner, 0) {
        transaction_id = 1;
        network_size.store(0);
    }

    size_t get_txn_type() override { return 0; }

    int32_t get_partition_count() override { return 1; }

    int32_t get_partition(int) override { return static_cast<int32_t>(partition_id); }

    int32_t get_partition_granule_count(int) override { return 1; }

    int32_t get_granule(int, int) override { return 0; }

    bool is_single_partition() override { return true; }

    const std::string serialize(std::size_t = 0) override { return {}; }

    void reset_query() override {}

    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

class TestGradusAbortTransaction : public star::GradusTransaction {
  public:
    TestGradusAbortTransaction(star::Partitioner& partitioner) : star::GradusTransaction(0, 0, partitioner, 0) {}

    size_t get_txn_type() override { return 0; }

    int32_t get_partition_count() override { return 0; }

    int32_t get_partition(int) override { return 0; }

    int32_t get_partition_granule_count(int) override { return 0; }

    int32_t get_granule(int, int) override { return 0; }

    bool is_single_partition() override { return true; }

    const std::string serialize(std::size_t = 0) override { return {}; }

    void reset_query() override {}

    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

void test_abort_source_first_wins_and_bucket_helpers() {
    star::HashPartitioner partitioner(0, 1);
    TestGradusAbortTransaction txn(partitioner);

    CHECK(txn.get_abort_source() == star::GradusAbortSource::NONE);
    CHECK(!txn.has_abort_source());

    txn.set_abort_source(star::GradusAbortSource::LOCK_HOTSET_WRITE);
    txn.set_abort_source(star::GradusAbortSource::READ_VALIDATION);

    CHECK(txn.get_abort_source() == star::GradusAbortSource::LOCK_HOTSET_WRITE);
    CHECK(txn.has_abort_source());
    CHECK(txn.is_abort_lock());
    CHECK(!txn.is_abort_read_validation());
    CHECK(!txn.is_abort_insert());
    CHECK(!txn.is_abort_delete());
    CHECK(!txn.is_abort_ownership());

    txn.clear_abort_source();
    CHECK(txn.get_abort_source() == star::GradusAbortSource::NONE);

    txn.set_abort_source(star::GradusAbortSource::READ_VALIDATION);
    CHECK(txn.is_abort_read_validation());
    CHECK(!txn.is_abort_lock());
}

void test_commit_stops_on_any_existing_abort_source() {
    GradusHotScanTestDatabase db;
    star::Context context;
    context.coordinator_id = 0;

    star::HashPartitioner partitioner(0, 1);
    star::Gradus<GradusHotScanTestDatabase> protocol(db, context, partitioner);
    TestGradusAbortTransaction txn(partitioner);
    txn.message_flusher = [] {};
    txn.remote_request_handler = [](std::size_t) { return 0; };

    std::vector<std::unique_ptr<star::Message>> messages;
    txn.set_abort_source(star::GradusAbortSource::READ_VALIDATION);

    CHECK(!protocol.commit(txn, messages));
}

void test_remote_rebuild_uses_owner_published_shared_slots() {
    ensure_cxlalloc_initialized();

    GradusHotRemoteTestDatabase db;

    star::GradusHotSharedState shared_state(2, 1);

    auto sample_buffer_0 = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    auto sample_buffer_1 = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer_0.get()) star::GradusHotSample();
    new (sample_buffer_1.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer_0.get());
    shared_state.set_sample_buffer(1, sample_buffer_1.get());

    star::Context context;
    context.coordinator_id = 1;
    context.coordinator_num = 2;
    context.partition_num = 2;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 1;

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    star::HashPartitioner partitioner(1, 2);
    const auto hot_key = make_hot_key(GradusHotRemoteTestTable::kKey, GradusHotRemoteTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotRemoteTestTable::kPartitionId);
    auto owner_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *owner_value = 222;

    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    std::atomic<bool> callback_seen{false};
    std::atomic<bool> rebuild_returned{false};

    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner, [&] {
            callback_seen.store(true, std::memory_order_release);
            std::this_thread::yield();
        });
        rebuild_returned.store(true, std::memory_order_release);
    });

    shared_state.barrier(0, 1, [] {});

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (!callback_seen.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    CHECK(callback_seen.load(std::memory_order_acquire));

    shared_state.barrier(0, 2, [] {});
    shared_state.publish_hot_slot(0, 0, true, 0, star::cxl_pointer_to_offset(owner_value.get()));
    shared_state.barrier(0, 3, [] {});
    shared_state.barrier(0, 4, [] {});

    const auto return_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (!rebuild_returned.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < return_deadline) {
        std::this_thread::yield();
    }

    rebuild_thread.join();

    CHECK(rebuild_returned.load(std::memory_order_acquire));
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);
    CHECK(hot_entry->metadata == shared_state.metadata_slot(0, 0));
    CHECK(hot_entry->value == owner_value.get());

    delete hotset;
    sample_buffer_0->~GradusHotSample();
    sample_buffer_1->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer_0);
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer_1);
    star::CXLHWccAllocator<std::uint64_t>::deallocate(owner_value);
}

void test_rebuild_blocks_workers_before_populating_new_hotset() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 2;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(2, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);

    std::atomic<std::size_t> wait_callbacks{0};
    std::atomic<bool> rebuild_returned{false};
    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner, [&] {
            wait_callbacks.fetch_add(1, std::memory_order_acq_rel);
            std::this_thread::yield();
        });
        rebuild_returned.store(true, std::memory_order_release);
    });

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (wait_callbacks.load(std::memory_order_acquire) == 0 && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::yield();
    }
    CHECK(wait_callbacks.load(std::memory_order_acquire) > 0);
    CHECK(db.table.get_search_count() == 0);

    std::thread blocked_worker_0([&] { runtime.wait_if_rebuilding(0, [] {}); });
    std::thread blocked_worker_1([&] { runtime.wait_if_rebuilding(1, [] {}); });
    blocked_worker_0.join();
    blocked_worker_1.join();
    rebuild_thread.join();

    CHECK(rebuild_returned.load(std::memory_order_acquire));
    CHECK(db.table.get_search_count() == 1);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_rebuild_initializes_local_hot_entry_tid_to_zero() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;
    db.table.set_local_tid(37);

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);
    CHECK(hot_entry->hot_metadata().load_tid() == 0);

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_rebuild_resets_existing_hot_entry_tid() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 2;
    context.partition_num = 2;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 2);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(2);
    for (std::size_t i = 0; i < 2; ++i) {
        new (&sample_buffer.get()[i]) star::GradusHotSample();
    }
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 2, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    const auto extra_hot_key = make_hot_key(GradusHotScanTestTable::kKey + 1, GradusHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 2);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* old_entry = runtime.hotset()->find(hot_key);
    CHECK(old_entry != nullptr);
    auto old_hot_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *old_hot_value = 777;
    old_entry->value = old_hot_value.get();
    {
        std::unique_lock latch(old_entry->hot_metadata());
        CHECK(old_entry->hot_metadata().try_lock_row());
    }
    old_entry->hot_metadata().unlock_after_write(0, true, 41);

    db.table.set_local_tid(99);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    runtime.record_sample(extra_hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* new_hotset = runtime.hotset();
    CHECK(new_hotset != nullptr);
    auto* new_entry = new_hotset->find(hot_key);
    CHECK(new_entry != nullptr);
    CHECK(new_entry->value == old_hot_value.get());
    CHECK(new_entry->hot_metadata().load_tid() == 0);
    {
        std::shared_lock latch(new_entry->hot_metadata());
        CHECK(new_entry->hot_metadata().has_ownership(0));
    }
    CHECK(!new_entry->hot_metadata().is_locked());
    CHECK(!new_entry->hot_metadata().is_row_locked());

    delete new_hotset;
    for (std::size_t i = 0; i < 2; ++i) {
        sample_buffer.get()[i].~GradusHotSample();
    }
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer, 2);
    star::CXLHWccAllocator<std::uint64_t>::deallocate(old_hot_value);
}

void test_rebuild_skips_hotset_switch_when_samples_match_existing_buffer() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(db.table.get_search_count() == 1);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    CHECK(runtime.hotset() == first_hotset);
    CHECK(db.table.get_search_count() == 1);

    delete first_hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_rebuild_reuses_existing_hotset_when_current_samples_are_already_hot() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    const auto stale_sample_key = make_hot_key(GradusHotScanTestTable::kKey + 1, GradusHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(first_hotset->find(hot_key) != nullptr);
    CHECK(db.table.get_search_count() == 1);

    std::vector<star::GradusHotSample> stale_samples{
        star::GradusHotSample(stale_sample_key, GradusHotScanTestTable::kPartitionId, 1)};
    shared_state.publish_samples(0, stale_samples);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    CHECK(runtime.hotset() == first_hotset);
    CHECK(db.table.get_search_count() == 1);

    delete first_hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_rebuild_reuse_difference_rate_comes_from_context() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_reuse_difference_rate = 0.0;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* second_hotset = runtime.hotset();
    CHECK(second_hotset != nullptr);
    CHECK(second_hotset != first_hotset);

    delete second_hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_rebuild_binds_hotset_size_to_heap_capacity_times_host_count() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 2;
    context.gradus_hotset_size = context.gradus_hotset_heap_capacity * context.coordinator_num;

    star::GradusHotSharedState shared_state(1, 2);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(2);
    for (std::size_t i = 0; i < 2; ++i) {
        new (&sample_buffer.get()[i]) star::GradusHotSample();
    }
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 2, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    const auto extra_hot_key = make_hot_key(GradusHotScanTestTable::kKey + 1, GradusHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    runtime.record_sample(extra_hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    CHECK(hotset->size() == context.gradus_hotset_heap_capacity * context.coordinator_num);
    CHECK(hotset->find(hot_key) != nullptr);
    CHECK(hotset->find(extra_hot_key) != nullptr);

    delete hotset;
    for (std::size_t i = 0; i < 2; ++i) {
        sample_buffer.get()[i].~GradusHotSample();
    }
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer, 2);
}

void test_rebuild_preserves_local_table_ownership() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    CHECK(db.table.local_ownership_count() == 0);
    CHECK(db.table.local_is_shared());
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);
    {
        std::shared_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().has_ownership(context.coordinator_id));
    }
    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_hot_rebuild_thread_can_start_and_stop_without_runtime() {
    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.gradus_hot_runtime = nullptr;

    star::GradusHotRebuildThread rebuild_thread(0, db, context);
    rebuild_thread.start();
    rebuild_thread.stop();
    rebuild_thread.join();
}

void test_rebuild_thread_shutdown_epoch_unblocks_inflight_rebuild_barrier() {
    ensure_cxlalloc_initialized();

    star::GradusHotSharedState shared_state(2, 1);
    star::GradusHotRuntime runtime_0(0, 1, 16, 2, &shared_state);
    star::GradusHotRuntime runtime_1(0, 1, 16, 2, &shared_state);

    std::atomic<bool> host_0_waited{false};
    std::atomic<bool> host_0_returned{false};

    std::thread host_0_shutdown([&] {
        runtime_0.shutdown_rebuild_thread(0, [&] {
            host_0_waited.store(true, std::memory_order_release);
            std::this_thread::yield();
        });
        host_0_returned.store(true, std::memory_order_release);
    });

    const auto wait_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (!host_0_waited.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < wait_deadline) {
        std::this_thread::yield();
    }
    CHECK(host_0_waited.load(std::memory_order_acquire));

    shared_state.barrier(1, 1, [] {});
    CHECK(!host_0_returned.load(std::memory_order_acquire));

    runtime_1.shutdown_rebuild_thread(1, [] {});
    host_0_shutdown.join();
    CHECK(host_0_returned.load(std::memory_order_acquire));
}

void test_non_master_rebuild_drops_remote_cached_ownership() {
    ensure_cxlalloc_initialized();

    GradusHotRemoteTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 2;
    context.partition_num = 2;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(2, 1);
    auto sample_buffer_0 = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    auto sample_buffer_1 = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer_0.get()) star::GradusHotSample();
    new (sample_buffer_1.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer_0.get());
    shared_state.set_sample_buffer(1, sample_buffer_1.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    const auto hot_key = make_hot_key(GradusHotRemoteTestTable::kKey, GradusHotRemoteTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotRemoteTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    GradusHotNeverMasterPartitioner partitioner;
    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner, [] { std::this_thread::yield(); });
    });

    shared_state.barrier(1, 1, [] {});
    shared_state.barrier(1, 2, [] {});
    shared_state.publish_hot_slot(1, 0, false, 0, 0);
    shared_state.barrier(1, 3, [] {});
    shared_state.barrier(1, 4, [] {});
    rebuild_thread.join();

    CHECK(db.table.ownership() == star::GradusMetadataRemote::Ownership::NONE);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    delete hotset;
    sample_buffer_0->~GradusHotSample();
    sample_buffer_1->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer_0);
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer_1);
}

void test_sampling_skips_local_index_reads() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_sample_probability = 1.0;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t value = 0;
    txn.search_local_index(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, value, true);

    executor.sample_committed_transaction(txn);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    CHECK(hotset->find(hot_key) == nullptr);

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_sampling_skips_unmarked_local_reads() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_sample_probability = 1.0;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t value = 0;
    txn.search_for_read(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, value);

    executor.sample_committed_transaction(txn);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    CHECK(hotset->find(hot_key) == nullptr);

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_sampling_keeps_hotset_hits_visible() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_sample_probability = 1.0;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t value = 0;
    txn.search_for_read(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, value);
    star::GradusHotEntry hot_entry(reinterpret_cast<void*>(1));
    txn.readSet[0].set_hot_entry(&hot_entry);

    executor.sample_committed_transaction(txn);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, partitioner, [] {});

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    CHECK(hotset->find(hot_key) != nullptr);

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_local_scan_routes_materialized_keys_through_hotset_read_path() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, hotset_partitioner, [] {});
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    auto hot_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *hot_value = 222;
    hot_entry->value = hot_value.get();
    db.table.reset_search_count();

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::vector<star::Row> scan_results;
    std::uint64_t min_key = GradusHotScanTestTable::kKey;
    std::uint64_t max_key = GradusHotScanTestTable::kKey;
    txn.scan_for_read(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, min_key, max_key, 1,
                      &scan_results);

    CHECK(!txn.process_requests(0));
    CHECK(scan_results.size() == 1);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == hot_entry);
    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(*static_cast<std::uint64_t*>(scan_results[0].value) == *hot_value);
    CHECK(db.table.get_search_count() == 0);

    {
        std::unique_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().try_lock_row());
    }
    hot_entry->hot_metadata().unlock_row();

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
    star::CXLHWccAllocator<std::uint64_t>::deallocate(hot_value);
}

void test_hot_update_locks_at_commit_and_bumps_hot_tid() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, hotset_partitioner, [] {});
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t read_value = 0;
    txn.search_for_update(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, read_value);

    CHECK(!txn.process_requests(0));
    CHECK(read_value == GradusHotScanTestTable::kBottomValue);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == hot_entry);
    CHECK(!txn.readSet[0].get_write_lock_bit());
    {
        std::unique_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().try_lock_row());
    }
    hot_entry->hot_metadata().unlock_row();

    const auto initial_hot_tid = hot_entry->hot_metadata().load_tid();
    std::uint64_t updated_value = 333;
    txn.update(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, updated_value);

    CHECK(executor.protocol.commit(txn, executor.messages));
    CHECK(hot_entry->hot_metadata().load_tid() == initial_hot_tid + 1);

    auto* hot_value = static_cast<std::uint64_t*>(hot_entry->value);
    CHECK(hot_value != nullptr);
    CHECK(*hot_value == updated_value);
    {
        std::shared_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().has_ownership(0));
    }

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_hot_read_waits_for_hot_row_lock_like_local_owned_read() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, hotset_partitioner, [] {});
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    {
        std::unique_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().try_lock_row());
    }

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t read_value = 0;
    txn.search_for_read(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, read_value);

    std::thread unlocker([hot_entry] {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        hot_entry->hot_metadata().unlock_row();
    });

    const bool aborted = txn.process_requests(0);
    unlocker.join();

    CHECK(!aborted);
    CHECK(!txn.has_abort_source());
    CHECK(read_value == GradusHotScanTestTable::kBottomValue);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == hot_entry);
    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(!hot_entry->hot_metadata().is_row_locked());

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_hot_read_validation_requires_hot_ownership() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;

    star::HashPartitioner partitioner(0, 1);
    star::Gradus<GradusHotScanTestDatabase> protocol(db, context, partitioner);
    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, partitioner);
    txn.message_flusher = [] {};
    txn.remote_request_handler = [](std::size_t) { return 0; };

    auto hot_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *hot_value = GradusHotScanTestTable::kBottomValue;
    star::GradusHotMetadata hot_metadata(false, 0);
    star::GradusHotEntry hot_entry(&hot_metadata, hot_value.get());
    {
        std::unique_lock latch(hot_entry.hot_metadata());
        hot_entry.hot_metadata().set_valid(true);
    }

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t value = 0;
    star::GradusRWKey read_key;
    read_key.set_table_id(GradusHotScanTestTable::kTableId);
    read_key.set_partition_id(GradusHotScanTestTable::kPartitionId);
    read_key.set_key(&key);
    read_key.set_value(&value);
    read_key.set_hot_entry(&hot_entry);
    read_key.set_tid(hot_entry.hot_metadata().load_tid());
    read_key.set_read_request_bit();
    txn.readSet.push_back(read_key);

    std::vector<std::unique_ptr<star::Message>> messages;
    CHECK(!protocol.commit(txn, messages));
    CHECK(txn.get_abort_source() == star::GradusAbortSource::READ_VALIDATION);

    star::CXLHWccAllocator<std::uint64_t>::deallocate(hot_value);
}

void test_local_index_read_skips_hot_validation() {
    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;

    star::HashPartitioner partitioner(0, 1);
    star::Gradus<GradusHotScanTestDatabase> protocol(db, context, partitioner);
    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, partitioner);
    txn.message_flusher = [] {};
    txn.remote_request_handler = [](std::size_t) { return 0; };

    star::GradusHotEntry hot_entry;
    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t value = 0;
    star::GradusRWKey read_key;
    read_key.set_table_id(GradusHotScanTestTable::kTableId);
    read_key.set_partition_id(GradusHotScanTestTable::kPartitionId);
    read_key.set_key(&key);
    read_key.set_value(&value);
    read_key.set_hot_entry(&hot_entry);
    read_key.set_local_index_read_bit();
    read_key.set_read_request_bit();
    txn.readSet.push_back(read_key);

    std::vector<std::unique_ptr<star::Message>> messages;
    CHECK(protocol.commit(txn, messages));
    CHECK(!txn.has_abort_source());
}

void test_hot_update_uses_commit_tid_derived_from_hot_read_tid() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotSharedState shared_state(1, 1);
    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotSample>::allocate(1);
    new (sample_buffer.get()) star::GradusHotSample();
    shared_state.set_sample_buffer(0, sample_buffer.get());

    star::GradusHotRuntime runtime(0, 1, 16, 2, &shared_state);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotScanTestTable::kKey, GradusHotScanTestTable::kTableId);
    runtime.record_sample(hot_key, GradusHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    runtime.maybe_rebuild_hotset(context, db, hotset_partitioner, [] {});
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    for (std::uint64_t i = 0; i < 9; ++i) {
        {
            std::unique_lock latch(hot_entry->hot_metadata());
            CHECK(hot_entry->hot_metadata().try_lock_row());
        }
        hot_entry->hot_metadata().unlock_after_write(0, true, i + 1);
    }
    CHECK(hot_entry->hot_metadata().load_tid() == 9);

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotScanTestTable::kKey;
    std::uint64_t read_value = 0;
    txn.search_for_update(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, read_value);

    CHECK(!txn.process_requests(0));

    std::uint64_t updated_value = 444;
    txn.update(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, key, updated_value);

    CHECK(executor.protocol.commit(txn, executor.messages));
    CHECK(txn.commit_tid == 10);
    CHECK(hot_entry->hot_metadata().load_tid() == txn.commit_tid);

    delete hotset;
    sample_buffer->~GradusHotSample();
    star::CXLHWccAllocator<star::GradusHotSample>::deallocate(sample_buffer);
}

void test_local_scan_fallback_reuses_scan_metadata_without_index_search() {
    ensure_cxlalloc_initialized();

    GradusHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;

    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusExecutor<GradusHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotScanTestTransaction txn(0, GradusHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::vector<star::Row> scan_results;
    std::uint64_t min_key = GradusHotScanTestTable::kKey;
    std::uint64_t max_key = GradusHotScanTestTable::kKey;
    db.table.reset_search_count();
    txn.scan_for_read(GradusHotScanTestTable::kTableId, GradusHotScanTestTable::kPartitionId, min_key, max_key, 1,
                      &scan_results);

    CHECK(!txn.process_requests(0));
    CHECK(scan_results.size() == 1);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == nullptr);
    CHECK(*static_cast<std::uint64_t*>(scan_results[0].value) == GradusHotScanTestTable::kBottomValue);
    CHECK(db.table.get_search_count() == 0);
}

void test_remove_response_decrements_pending_response() {
    GradusHotScanTestTable table;
    star::HashPartitioner partitioner(0, 1);
    TestGradusAbortTransaction txn(partitioner);
    txn.pendingResponses = 1;

    std::vector<std::unique_ptr<star::Message>> messages;
    messages.emplace_back(std::make_unique<star::Message>());
    messages[0]->set_dest_node_id(0);

    star::Message response;
    response.set_dest_node_id(0);
    auto message_size = star::GradusMessageFactory::new_remove_response_message(response, table, true);
    CHECK(message_size == star::MessagePiece::get_header_size() + sizeof(bool));

    auto handlers = star::GradusMessageHandler::get_message_handlers();
    auto piece = *response.begin();
    handlers[static_cast<int>(star::GradusMessage::REMOVE_RESPONSE)](piece, messages, 1, table, &txn);

    CHECK(txn.pendingResponses == 0);
}

} // namespace

int main() {
    test_sampler_tracks_top_keys();
    test_sampler_decay_scales_entries_and_sketch_counts();
    test_sampler_zero_decay_matches_clear_behavior();
    test_context_defaults_to_gradus_sample_decay();
    test_setup_context_binds_hotset_size_to_heap_capacity_times_host_count();
    test_sampler_clear_resets_sketch_counts();
    test_sampler_snapshot_preserves_heap_order_for_equal_counters();
    test_sampler_splits_capacity_across_hash_shards();
    test_hotset_supports_insert_and_readback();
    test_hotset_does_not_grow_past_declared_capacity();
    test_hotset_deduplicates_inserts();
    test_remote_rebuild_uses_owner_published_shared_slots();
    test_rebuild_blocks_workers_before_populating_new_hotset();
    test_rebuild_initializes_local_hot_entry_tid_to_zero();
    test_rebuild_resets_existing_hot_entry_tid();
    test_rebuild_skips_hotset_switch_when_samples_match_existing_buffer();
    test_rebuild_reuses_existing_hotset_when_current_samples_are_already_hot();
    test_rebuild_reuse_difference_rate_comes_from_context();
    test_rebuild_binds_hotset_size_to_heap_capacity_times_host_count();
    test_rebuild_preserves_local_table_ownership();
    test_hot_rebuild_thread_can_start_and_stop_without_runtime();
    test_rebuild_thread_shutdown_epoch_unblocks_inflight_rebuild_barrier();
    test_non_master_rebuild_drops_remote_cached_ownership();
    test_sampling_skips_local_index_reads();
    test_sampling_skips_unmarked_local_reads();
    test_sampling_keeps_hotset_hits_visible();
    test_hot_metadata_uses_occ_write_latch_and_versions();
    test_hot_metadata_tracks_valid_and_ownership_bits();
    test_hot_entry_constructs_initialized_metadata_without_latch_updates();
    test_hot_metadata_exposes_standard_latch_and_row_lock_interfaces();
    test_abort_source_first_wins_and_bucket_helpers();
    test_commit_stops_on_any_existing_abort_source();
    test_local_scan_routes_materialized_keys_through_hotset_read_path();
    test_hot_update_locks_at_commit_and_bumps_hot_tid();
    test_hot_read_waits_for_hot_row_lock_like_local_owned_read();
    test_hot_read_validation_requires_hot_ownership();
    test_local_index_read_skips_hot_validation();
    test_hot_update_uses_commit_tid_derived_from_hot_read_tid();
    test_local_scan_fallback_reuses_scan_metadata_without_index_search();
    test_remove_response_decrements_pending_response();

    return 0;
}
