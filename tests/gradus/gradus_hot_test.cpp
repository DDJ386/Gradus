#include "protocol/Gradus/GradusHot.h"

#include <atomic>
#include <cstdint>
#include <thread>
#include <vector>

namespace {

star::GradusHotKey make_hot_key(std::uint64_t key, std::size_t table_id = 7) {
    return star::GradusHotKey(&key, sizeof(key), table_id);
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
    CHECK(snapshot[0].key == hot_a);
    CHECK(snapshot[0].partition_id == 11);
    CHECK(snapshot[0].counter >= snapshot[1].counter);
    CHECK(sampler.size() == 0);

    sampler.record_sample(hot_b, 12);
    auto next_snapshot = sampler.snapshot();
    CHECK(next_snapshot.size() == 1);
    CHECK(next_snapshot[0].key == hot_b);
    CHECK(next_snapshot[0].partition_id == 12);
}

void test_hotset_supports_parallel_insert_and_readback() {
    star::init_cxlalloc_for_given_thread(1, 0, 1, 0);

    constexpr std::size_t thread_count = 8;
    constexpr std::size_t keys_per_thread = 128;
    star::GradusHotSet hot_set(thread_count * keys_per_thread);

    std::vector<std::thread> threads;
    threads.reserve(thread_count);
    for (std::size_t thread_id = 0; thread_id < thread_count; ++thread_id) {
        threads.emplace_back([&hot_set, thread_id] {
            for (std::size_t i = 0; i < keys_per_thread; ++i) {
                const auto value = static_cast<std::uint64_t>(thread_id * keys_per_thread + i);
                const auto key = make_hot_key(value);
                CHECK(hot_set.insert(key, star::GradusHotEntry(value + 1)));
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    CHECK(hot_set.size() == thread_count * keys_per_thread);
    CHECK(!hot_set.insert(make_hot_key(1), star::GradusHotEntry(12345)));

    for (std::size_t i = 0; i < thread_count * keys_per_thread; ++i) {
        auto* entry = hot_set.find(make_hot_key(i));
        CHECK(entry != nullptr);
        CHECK(entry->cxl_value_offset == i + 1);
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

void test_hotset_deduplicates_concurrent_inserts() {
    constexpr std::size_t thread_count = 8;
    star::GradusHotSet hot_set(thread_count);
    const auto key = make_hot_key(42);

    std::atomic<std::size_t> inserted_count{0};
    std::vector<std::thread> threads;
    threads.reserve(thread_count);
    for (std::size_t thread_id = 0; thread_id < thread_count; ++thread_id) {
        threads.emplace_back([&] {
            if (hot_set.insert(key, star::GradusHotEntry(99))) {
                inserted_count.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    CHECK(inserted_count.load(std::memory_order_relaxed) == 1);
    CHECK(hot_set.size() == 1);
    auto* entry = hot_set.find(key);
    CHECK(entry != nullptr);
    CHECK(entry->cxl_value_offset == 99);
}

void test_hot_metadata_uses_no_wait_2pl() {
    star::GradusHotMetadata metadata;

    CHECK(metadata.try_lock_shared());
    CHECK(metadata.try_lock_shared());
    CHECK(!metadata.try_lock());
    metadata.unlock_shared();
    CHECK(!metadata.try_lock());
    metadata.unlock_shared();

    CHECK(metadata.try_lock());
    CHECK(!metadata.try_lock_shared());
    CHECK(!metadata.try_lock());
    metadata.unlock();

    CHECK(metadata.try_lock_shared());
    metadata.unlock_shared();
}

void test_hot_metadata_tracks_valid_and_ownership_bits() {
    star::GradusHotMetadata metadata;

    CHECK(!metadata.is_valid());
    metadata.set_valid(true);
    CHECK(metadata.is_valid());
    metadata.set_valid(false);
    CHECK(!metadata.is_valid());

    CHECK(!metadata.has_ownership(2));
    metadata.set_ownership(2);
    CHECK(metadata.has_ownership(2));
    metadata.set_ownership(5);
    CHECK(metadata.has_ownership(2));
    CHECK(metadata.has_ownership(5));
    metadata.clear_ownership();
    CHECK(!metadata.has_ownership(2));
    CHECK(!metadata.has_ownership(5));
}

} // namespace

int main() {
    test_sampler_tracks_top_keys();
    test_hotset_supports_parallel_insert_and_readback();
    test_hotset_does_not_grow_past_declared_capacity();
    test_hotset_deduplicates_concurrent_inserts();
    test_hot_metadata_uses_no_wait_2pl();
    test_hot_metadata_tracks_valid_and_ownership_bits();

    return 0;
}
