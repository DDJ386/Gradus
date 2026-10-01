#include "common/CXL_EBR.h"
#include "common/MessageBuffers.h"
#include "common/Random.h"
#include "core/Context.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccExecutor.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHot.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"
#include "tests/MessageBuffersFixture.h"

#include <gflags/gflags.h>

#include <algorithm>
#include <array>
#include <atomic>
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
DECLARE_uint64(gradus_hotset_size);
DECLARE_uint64(gradus_hotset_sample_ring_capacity);

namespace {

constexpr std::size_t kTestSampleRingCapacity = 128;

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

template <typename T>
concept HasNoFenceFlushHelpers = requires(const void* addr, uint64_t len) {
    T::clflush_no_fence(addr, len);
    T::clwb_no_fence(addr, len);
    T::sfence();
};

static_assert(!HasHotLockMode<star::GradusHotOccColdOccRWKey>);
static_assert(!HasHotLockAccessors<star::GradusHotOccColdOccRWKey>);
static_assert(!HasHotMetadataValidateRead<star::GradusHotOccColdOccHotMetadata>);
static_assert(!HasHotMetadataValidateReadWord<star::GradusHotOccColdOccHotMetadata>);
static_assert(!HasHotMetadataValidateLockedWrite<star::GradusHotOccColdOccHotMetadata>);
static_assert(HasNoFenceFlushHelpers<star::GradusHelper>);

void ensure_cxlalloc_initialized() {
    static std::once_flag once;
    std::call_once(once, [] { star::init_cxlalloc_for_given_thread(1, 0, 1, 0); });
}

star::GradusHotOccColdOccHotKey make_hot_key(std::uint64_t key, std::size_t table_id = 7) {
    return star::GradusHotOccColdOccHotKey(&key, sizeof(key), table_id);
}

std::uint64_t hot_key_value(const star::GradusHotOccColdOccHotKey& key) {
    std::uint64_t value = 0;
    CHECK(key.key_size == sizeof(value));
    std::memcpy(&value, key.key_buffer.data(), sizeof(value));
    return value;
}

const star::GradusHotOccColdOccHotSample* find_sample(const std::vector<star::GradusHotOccColdOccHotSample>& samples,
                                         const star::GradusHotOccColdOccHotKey& key) {
    auto it = std::find_if(samples.begin(), samples.end(), [&](const auto& sample) { return sample.key == key; });
    return it == samples.end() ? nullptr : &*it;
}

const star::GradusHotOccColdOccHotSampleCandidate* find_candidate(const std::vector<star::GradusHotOccColdOccHotSampleCandidate>& samples,
                                                     const star::GradusHotOccColdOccHotKey& key) {
    auto it = std::find_if(samples.begin(), samples.end(), [&](const auto& sample) { return sample.key == key; });
    return it == samples.end() ? nullptr : &*it;
}

std::vector<star::GradusHotOccColdOccHotSampleCandidate> drain_ring(star::GradusHotOccColdOccHotSampleRingBuffer& ring) {
    std::vector<star::GradusHotOccColdOccHotSampleCandidate> samples;
    ring.drain([&](const star::GradusHotOccColdOccHotSampleCandidate& sample) { samples.push_back(sample); });
    return samples;
}

std::vector<star::GradusHotOccColdOccHotSample> sampler_snapshot(const star::GradusHotOccColdOccHotSampler& sampler) {
    std::vector<star::GradusHotOccColdOccHotSample> samples;
    samples.reserve(sampler.size());
    auto* buffer = sampler.samples();
    for (std::size_t i = 0; i < sampler.size(); ++i) {
        samples.push_back(buffer[i]);
    }
    return samples;
}

star::GradusHotOccColdOccHotEntry make_hot_entry(star::GradusHotOccColdOccHotMetadata& metadata, std::uintptr_t value) {
    return star::GradusHotOccColdOccHotEntry(&metadata, reinterpret_cast<void*>(value));
}

template <typename DatabaseType, typename PartitionerType>
void maybe_rebuild_hotset_with_workers(star::GradusHotOccColdOccHotRuntime& runtime, const star::Context& context,
                                       const DatabaseType& db, const PartitionerType& partitioner) {
    std::atomic<bool> rebuild_returned{false};
    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner);
        rebuild_returned.store(true, std::memory_order_release);
    });

    std::vector<std::thread> blocked_workers;
    blocked_workers.reserve(context.worker_num);
    for (std::size_t worker_id = 0; worker_id < context.worker_num; ++worker_id) {
        blocked_workers.emplace_back([&runtime, &rebuild_returned, worker_id] {
            bool blocked = false;
            while (!blocked && !rebuild_returned.load(std::memory_order_acquire)) {
                runtime.wait_if_rebuilding(worker_id, [&] {
                    blocked = true;
                    __builtin_ia32_pause();
                });
                if (!blocked) {
                    std::this_thread::yield();
                }
            }
        });
    }

    rebuild_thread.join();
    for (auto& worker : blocked_workers) {
        worker.join();
    }
    CHECK(rebuild_returned.load(std::memory_order_acquire));
}

void test_sampler_tracks_top_keys() {
    std::vector<star::GradusHotOccColdOccHotSample> sample_buffer(2);
    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.data(), sample_buffer.size(), 16, 2);

    star::GradusHotOccColdOccHotKey hot_a = make_hot_key(1);
    star::GradusHotOccColdOccHotKey hot_b = make_hot_key(2);
    star::GradusHotOccColdOccHotKey hot_c = make_hot_key(3);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_b, 12);
    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_c, 13);

    auto snapshot = sampler_snapshot(sampler);
    sampler.clear();
    CHECK(snapshot.size() == 2);
    auto* hot_a_sample = find_sample(snapshot, hot_a);
    CHECK(hot_a_sample != nullptr);
    CHECK(hot_a_sample->partition_id == 11);
    CHECK(hot_a_sample->counter == 3);
    CHECK(sampler.size() == 0);

    sampler.record_sample(hot_b, 12);
    auto next_snapshot = sampler_snapshot(sampler);
    CHECK(next_snapshot.size() == 1);
    CHECK(next_snapshot[0].key == hot_b);
    CHECK(next_snapshot[0].partition_id == 12);
    CHECK(next_snapshot[0].counter == 1);
}

void test_sampler_shift_scales_entries_and_sketch_counts() {
    std::vector<star::GradusHotOccColdOccHotSample> sample_buffer(2);
    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.data(), sample_buffer.size(), 16, 2);

    star::GradusHotOccColdOccHotKey hot_a = make_hot_key(1);
    star::GradusHotOccColdOccHotKey hot_b = make_hot_key(2);

    for (std::size_t i = 0; i < 10; ++i) {
        sampler.record_sample(hot_a, 11);
    }
    sampler.record_sample(hot_b, 12);

    auto snapshot = sampler_snapshot(sampler);
    sampler.decay_by_shift(1);
    CHECK(snapshot.size() == 2);
    auto* hot_a_sample = find_sample(snapshot, hot_a);
    CHECK(hot_a_sample != nullptr);
    CHECK(hot_a_sample->counter == 10);

    auto decayed_snapshot = sampler_snapshot(sampler);
    CHECK(decayed_snapshot.size() == 2);
    auto* decayed_hot_a_sample = find_sample(decayed_snapshot, hot_a);
    auto* decayed_hot_b_sample = find_sample(decayed_snapshot, hot_b);
    CHECK(decayed_hot_a_sample != nullptr);
    CHECK(decayed_hot_a_sample->counter == 5);
    CHECK(decayed_hot_b_sample != nullptr);
    CHECK(decayed_hot_b_sample->counter == 0);

    auto next_counter = sampler.record_sample(hot_a, 11);
    CHECK(next_counter == 6);

    auto next_snapshot = sampler_snapshot(sampler);
    auto* next_hot_a_sample = find_sample(next_snapshot, hot_a);
    CHECK(next_hot_a_sample != nullptr);
    CHECK(next_hot_a_sample->counter == 6);
}

void test_sampler_max_shift_zeros_counters() {
    std::vector<star::GradusHotOccColdOccHotSample> sample_buffer(2);
    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.data(), sample_buffer.size(), 16, 2);

    star::GradusHotOccColdOccHotKey hot_a = make_hot_key(1);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);

    auto snapshot = sampler_snapshot(sampler);
    sampler.decay_by_shift(63);
    CHECK(snapshot.size() == 1);
    CHECK(sampler.size() == 1);

    auto next_counter = sampler.record_sample(hot_a, 11);
    CHECK(next_counter == 1);
}

void test_context_defaults_to_gradus_sample_decay() {
    star::Context context;
    CHECK(context.gradus_hotset_sample_decay_shift == 1);
    CHECK(context.gradus_hotset_sample_ring_capacity == 1024);
}

void test_setup_context_configures_hotset_size_independently_from_heap_capacity() {
    const auto old_host_num = FLAGS_host_num;
    const auto old_heap_capacity = FLAGS_gradus_hotset_heap_capacity;
    const auto old_hotset_size = FLAGS_gradus_hotset_size;
    const auto old_ring_capacity = FLAGS_gradus_hotset_sample_ring_capacity;

    FLAGS_host_num = 3;
    FLAGS_gradus_hotset_heap_capacity = 7;
    FLAGS_gradus_hotset_size = 12;
    FLAGS_gradus_hotset_sample_ring_capacity = 5;

    star::Context context;
    star::setup_context(context);

    CHECK(context.coordinator_num == 3);
    CHECK(context.gradus_hotset_heap_capacity == 7);
    CHECK(context.gradus_hotset_size == 12);
    CHECK(context.gradus_hotset_sample_ring_capacity == 5);

    FLAGS_host_num = old_host_num;
    FLAGS_gradus_hotset_heap_capacity = old_heap_capacity;
    FLAGS_gradus_hotset_size = old_hotset_size;
    FLAGS_gradus_hotset_sample_ring_capacity = old_ring_capacity;
}

void test_sampler_clear_resets_sketch_counts() {
    std::vector<star::GradusHotOccColdOccHotSample> sample_buffer(2);
    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.data(), sample_buffer.size(), 16, 2);

    star::GradusHotOccColdOccHotKey hot_a = make_hot_key(1);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_a, 11);
    sampler.clear();

    sampler.record_sample(hot_a, 11);
    auto snapshot = sampler_snapshot(sampler);
    CHECK(snapshot.size() == 1);
    CHECK(snapshot[0].key == hot_a);
    CHECK(snapshot[0].counter == 1);
}

void test_sampler_builds_heap_entries_in_external_sample_buffer() {
    ensure_cxlalloc_initialized();

    auto sample_buffer = star::CXLHWccAllocator<star::GradusHotOccColdOccHotSample>::allocate(2);
    for (std::size_t i = 0; i < 2; ++i) {
        new (&sample_buffer.get()[i]) star::GradusHotOccColdOccHotSample();
    }

    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.get(), 2, 16, 2);
    const auto hot_a = make_hot_key(1);
    const auto hot_b = make_hot_key(2);

    sampler.record_sample(hot_a, 11);
    sampler.record_sample(hot_b, 12);
    sampler.record_sample(hot_a, 11);

    std::vector<star::GradusHotOccColdOccHotSample> buffer_entries{sample_buffer.get()[0], sample_buffer.get()[1]};
    auto* hot_a_sample = find_sample(buffer_entries, hot_a);
    auto* hot_b_sample = find_sample(buffer_entries, hot_b);
    CHECK(hot_a_sample != nullptr);
    CHECK(hot_a_sample->counter == 2);
    CHECK(hot_b_sample != nullptr);
    CHECK(hot_b_sample->counter == 1);

    for (std::size_t i = 0; i < 2; ++i) {
        sample_buffer.get()[i].~GradusHotSample();
    }
    star::CXLHWccAllocator<star::GradusHotOccColdOccHotSample>::deallocate(sample_buffer, 2);
}

void test_sample_ring_capacity_zero_is_noop() {
    star::GradusHotOccColdOccHotSampleRingBuffer ring(0);
    const auto key = make_hot_key(7000);

    ring.push(key, 11);

    auto drained = drain_ring(ring);
    CHECK(drained.empty());
}

void test_sample_ring_drains_in_insertion_order_before_full() {
    star::GradusHotOccColdOccHotSampleRingBuffer ring(4);
    const auto first = make_hot_key(7001);
    const auto second = make_hot_key(7002);
    const auto third = make_hot_key(7003);

    ring.push(first, 11);
    ring.push(second, 12);
    ring.push(third, 13);

    auto drained = drain_ring(ring);
    CHECK(drained.size() == 3);
    CHECK(drained[0].key == first);
    CHECK(drained[0].partition_id == 11);
    CHECK(drained[1].key == second);
    CHECK(drained[1].partition_id == 12);
    CHECK(drained[2].key == third);
    CHECK(drained[2].partition_id == 13);
}

void test_sample_ring_overwrites_oldest_entries() {
    star::GradusHotOccColdOccHotSampleRingBuffer ring(2);
    const auto overwritten = make_hot_key(7010);
    const auto retained_a = make_hot_key(7011);
    const auto retained_b = make_hot_key(7012);

    ring.push(overwritten, 21);
    ring.push(retained_a, 22);
    ring.push(retained_b, 23);

    auto drained = drain_ring(ring);
    CHECK(drained.size() == 2);
    CHECK(find_candidate(drained, overwritten) == nullptr);
    auto* retained_a_sample = find_candidate(drained, retained_a);
    auto* retained_b_sample = find_candidate(drained, retained_b);
    CHECK(retained_a_sample != nullptr);
    CHECK(retained_a_sample->partition_id == 22);
    CHECK(retained_b_sample != nullptr);
    CHECK(retained_b_sample->partition_id == 23);
}

void test_sample_ring_reuses_slots_after_drain() {
    star::GradusHotOccColdOccHotSampleRingBuffer ring(2);
    const auto first = make_hot_key(7020);
    const auto second = make_hot_key(7021);
    const auto third = make_hot_key(7022);

    ring.push(first, 31);
    ring.push(second, 32);

    auto first_drain = drain_ring(ring);
    CHECK(first_drain.size() == 2);

    ring.push(third, 33);

    auto second_drain = drain_ring(ring);
    CHECK(second_drain.size() == 1);
    CHECK(second_drain[0].key == third);
    CHECK(second_drain[0].partition_id == 33);
}

void test_hot_sample_ring_drain_bounded_respects_limit() {
    star::GradusHotOccColdOccHotSampleRingBuffer ring(8);

    const auto key1 = make_hot_key(7030);
    const auto key2 = make_hot_key(7031);
    const auto key3 = make_hot_key(7032);

    ring.push(key1, 41);
    ring.push(key2, 42);
    ring.push(key3, 43);

    std::vector<star::GradusHotOccColdOccHotSampleCandidate> first_batch;
    const auto first_count = ring.drain_bounded(2, [&](const auto& sample) { first_batch.push_back(sample); });
    CHECK(first_count == 2);
    CHECK(first_batch.size() == 2);
    CHECK(first_batch[0].key == key1);
    CHECK(first_batch[1].key == key2);

    std::vector<star::GradusHotOccColdOccHotSampleCandidate> second_batch;
    const auto second_count = ring.drain_bounded(8, [&](const auto& sample) { second_batch.push_back(sample); });
    CHECK(second_count == 1);
    CHECK(second_batch.size() == 1);
    CHECK(second_batch[0].key == key3);
}

void test_sample_ring_concurrent_push_and_drain_produces_valid_samples() {
    constexpr std::size_t capacity = 64;
    constexpr std::uint64_t iterations = 20000;
    constexpr std::uint64_t key_base = 8000;
    constexpr std::uint64_t key_limit = key_base + iterations;

    star::GradusHotOccColdOccHotSampleRingBuffer ring(capacity);
    std::atomic<bool> producer_done{false};
    std::atomic<std::uint64_t> produced{0};
    std::atomic<std::uint64_t> consumed{0};
    std::vector<std::atomic_uint8_t> seen(iterations);
    for (auto& flag : seen) {
        flag.store(0, std::memory_order_relaxed);
    }

    std::thread producer([&] {
        for (std::uint64_t i = 0; i < iterations; ++i) {
            ring.push(make_hot_key(key_base + i), i % 17);
            produced.fetch_add(1, std::memory_order_relaxed);
            if ((i & 0x3f) == 0) {
                std::this_thread::yield();
            }
        }
        producer_done.store(true, std::memory_order_release);
    });

    std::thread consumer([&] {
        while (!producer_done.load(std::memory_order_acquire)) {
            ring.drain([&](const star::GradusHotOccColdOccHotSampleCandidate& sample) {
                const auto value = hot_key_value(sample.key);
                CHECK(value >= key_base);
                CHECK(value < key_limit);
                CHECK(sample.partition_id < 17);
                const auto offset = value - key_base;
                auto previous = seen[offset].exchange(1, std::memory_order_acq_rel);
                CHECK(previous == 0);
                consumed.fetch_add(1, std::memory_order_relaxed);
            });
            std::this_thread::yield();
        }

        for (std::size_t i = 0; i < capacity; ++i) {
            ring.drain([&](const star::GradusHotOccColdOccHotSampleCandidate& sample) {
                const auto value = hot_key_value(sample.key);
                CHECK(value >= key_base);
                CHECK(value < key_limit);
                CHECK(sample.partition_id < 17);
                const auto offset = value - key_base;
                auto previous = seen[offset].exchange(1, std::memory_order_acq_rel);
                CHECK(previous == 0);
                consumed.fetch_add(1, std::memory_order_relaxed);
            });
            std::this_thread::yield();
        }
    });

    producer.join();
    consumer.join();

    CHECK(produced.load(std::memory_order_relaxed) == iterations);
    CHECK(consumed.load(std::memory_order_relaxed) <= iterations);
}

void test_sampler_snapshot_preserves_heap_order_for_equal_counters() {
    std::vector<star::GradusHotOccColdOccHotSample> sample_buffer(2);
    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.data(), sample_buffer.size(), 16, 2);

    star::GradusHotOccColdOccHotKey first = make_hot_key(100);
    star::GradusHotOccColdOccHotKey second = make_hot_key(1);

    sampler.record_sample(first, 11);
    sampler.record_sample(second, 12);

    auto snapshot = sampler_snapshot(sampler);
    CHECK(snapshot.size() == 2);
    CHECK(snapshot[0].key == first);
    CHECK(snapshot[0].counter == 1);
    CHECK(snapshot[1].key == second);
    CHECK(snapshot[1].counter == 1);
}

void test_sampler_replaces_coldest_entry_in_single_heap() {
    std::vector<star::GradusHotOccColdOccHotSample> sample_buffer(2);
    star::GradusHotOccColdOccHotSampler sampler(sample_buffer.data(), sample_buffer.size(), 16, 2);

    auto cold_key = make_hot_key(1000);
    auto hot_key = make_hot_key(2000);
    auto retained_key = make_hot_key(3000);

    sampler.record_sample(cold_key, 10);
    sampler.record_sample(retained_key, 11);
    sampler.record_sample(hot_key, 12);
    sampler.record_sample(hot_key, 12);

    auto snapshot = sampler_snapshot(sampler);
    CHECK(snapshot.size() == 2);
    CHECK(sampler.size() == 2);
    CHECK(find_sample(snapshot, cold_key) == nullptr);

    auto* hot_sample = find_sample(snapshot, hot_key);
    CHECK(hot_sample != nullptr);
    CHECK(hot_sample->partition_id == 12);
    CHECK(hot_sample->counter == 2);

    auto* retained_sample = find_sample(snapshot, retained_key);
    CHECK(retained_sample != nullptr);
    CHECK(retained_sample->partition_id == 11);
    CHECK(retained_sample->counter == 1);
}

void test_hotset_supports_insert_and_readback() {
    ensure_cxlalloc_initialized();

    constexpr std::size_t key_count = 1024;
    star::GradusHotOccColdOccHotSet hot_set(key_count);
    std::vector<star::GradusHotOccColdOccHotMetadata> metadata(key_count);

    for (std::size_t i = 0; i < key_count; ++i) {
        const auto value = static_cast<std::uint64_t>(i);
        CHECK(hot_set.insert(make_hot_key(value), make_hot_entry(metadata[i], value + 1)));
    }

    CHECK(hot_set.size() == key_count);
    CHECK(!hot_set.insert(make_hot_key(1), make_hot_entry(metadata[1], 12345)));

    for (std::size_t i = 0; i < key_count; ++i) {
        auto* entry = hot_set.find(make_hot_key(i));
        CHECK(entry != nullptr);
        CHECK(reinterpret_cast<std::uintptr_t>(entry->value) == i + 1);
    }
    CHECK(hot_set.find(make_hot_key(999999)) == nullptr);
}

void test_hotset_tracks_inserted_table_ids() {
    ensure_cxlalloc_initialized();

    star::GradusHotOccColdOccHotSet hot_set(2);
    std::array<star::GradusHotOccColdOccHotMetadata, 2> metadata;

    CHECK(!hot_set.contains_table(7));
    CHECK(!hot_set.contains_table(8));

    CHECK(hot_set.insert(make_hot_key(42, 7), make_hot_entry(metadata[0], 99)));

    CHECK(hot_set.contains_table(7));
    CHECK(!hot_set.contains_table(8));

    CHECK(hot_set.insert(make_hot_key(43, 8), make_hot_entry(metadata[1], 100)));

    CHECK(hot_set.contains_table(7));
    CHECK(hot_set.contains_table(8));
}

void test_hotset_does_not_grow_past_declared_capacity() {
    star::GradusHotOccColdOccHotSet hot_set(1);
    std::array<star::GradusHotOccColdOccHotMetadata, 2> metadata;

    CHECK(hot_set.insert(make_hot_key(1), make_hot_entry(metadata[0], 11)));
    CHECK(!hot_set.insert(make_hot_key(2), make_hot_entry(metadata[1], 22)));
    CHECK(hot_set.size() == 1);
    CHECK(hot_set.find(make_hot_key(1)) != nullptr);
    CHECK(hot_set.find(make_hot_key(2)) == nullptr);
}

void test_hotset_deduplicates_inserts() {
    constexpr std::size_t insert_count = 8;
    star::GradusHotOccColdOccHotSet hot_set(insert_count);
    star::GradusHotOccColdOccHotMetadata metadata;
    const auto key = make_hot_key(42);

    std::atomic<std::size_t> inserted_count{0};
    for (std::size_t i = 0; i < insert_count; ++i) {
        if (hot_set.insert(key, make_hot_entry(metadata, 99))) {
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
    star::GradusHotOccColdOccHotMetadata metadata;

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
    {
        std::unique_lock latch(metadata);
        metadata.set_valid(true);
        metadata.clear_ownership();
        metadata.set_ownership(2);
        metadata.store_tid(17);
    }
    CHECK(metadata.is_row_locked());
    metadata.unlock_row();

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
    {
        std::unique_lock latch(metadata);
        metadata.set_valid(false);
        metadata.clear_ownership();
        metadata.store_tid(25);
    }
    CHECK(metadata.is_row_locked());
    metadata.unlock_row();
    CHECK(!metadata.is_valid());
    CHECK(metadata.load_tid() == 25);
    {
        std::shared_lock latch(metadata);
        CHECK(!metadata.has_ownership(2));
    }
}

void test_hot_metadata_tracks_valid_and_ownership_bits() {
    star::GradusHotOccColdOccHotMetadata metadata;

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

void test_local_metadata_clear_ownership_preserves_saved_bits() {
    star::GradusHotOccColdOccMetadataLocal metadata;

    {
        std::unique_lock latch(metadata);
        metadata.set_valid(true);
        metadata.set_ownership(2);
        metadata.set_ownership(5);
        const auto ownership = metadata.get_ownership();

        metadata.set_shared();
        metadata.clear_ownership();

        CHECK(ownership == ((1U << 2) | (1U << 5)));
        CHECK(metadata.get_ownership() == 0);
        CHECK(metadata.ownership_count() == 0);
        CHECK(metadata.is_shared());
    }
}

void test_hot_entry_constructs_initialized_metadata_without_latch_updates() {
    static_assert(!std::is_constructible_v<star::GradusHotOccColdOccHotMetadata, bool, uint16_t, uint64_t>);
    static_assert(!std::is_constructible_v<star::GradusHotOccColdOccHotEntry, uint64_t, bool, uint16_t, uint64_t>);

    star::GradusHotOccColdOccHotMetadata metadata(true, 1U << 3);

    CHECK(metadata.is_valid());
    CHECK(metadata.load_tid() == 0);
    {
        std::shared_lock latch(metadata);
        CHECK(metadata.has_ownership(3));
    }

    star::GradusHotOccColdOccHotMetadata entry_metadata(true, (1U << 2) | (1U << 5));
    star::GradusHotOccColdOccHotEntry entry(&entry_metadata, reinterpret_cast<void*>(12345));

    CHECK(reinterpret_cast<std::uintptr_t>(entry.value) == 12345);
    CHECK(entry.metadata == &entry_metadata);
    CHECK(entry.hot_metadata().is_valid());
    CHECK(entry.hot_metadata().load_tid() == 0);
    CHECK(!entry.hot_metadata().is_row_locked());

    {
        std::shared_lock latch(entry.hot_metadata());
        CHECK(entry.hot_metadata().has_ownership(2));
        CHECK(entry.hot_metadata().has_ownership(5));
        CHECK(!entry.hot_metadata().has_ownership(1));
    }

    star::GradusHotOccColdOccHotMetadata missing_metadata(false, 0);
    star::GradusHotOccColdOccHotEntry missing_entry(&missing_metadata, nullptr);
    CHECK(!missing_entry.hot_metadata().is_valid());
    CHECK(missing_entry.value == nullptr);
}

void test_hot_metadata_exposes_standard_latch_and_row_lock_interfaces() {
    star::GradusHotOccColdOccHotMetadata metadata;
    metadata.set_valid(true);

    {
        std::shared_lock read_latch(metadata);
        CHECK(!metadata.try_lock());
    }

    {
        std::unique_lock write_latch(metadata);
        CHECK(!metadata.try_lock());
        CHECK(!metadata.try_lock_shared());
        CHECK(metadata.try_lock_row());
        CHECK(!metadata.try_lock_row());
        CHECK(metadata.is_row_locked());
        metadata.unlock_row();
        CHECK(!metadata.is_row_locked());
    }

    {
        std::unique_lock try_latch(metadata, std::try_to_lock);
        CHECK(try_latch.owns_lock());
        metadata.lock_row();
    }
    CHECK(metadata.is_row_locked());
    metadata.unlock_row();
}

class GradusHotOccColdOccHotScanTestTable : public star::ITable {
  public:
    static constexpr std::size_t kTableId = 7;
    static constexpr std::size_t kPartitionId = 0;
    static constexpr std::size_t kRowCount = 8;

    GradusHotOccColdOccHotScanTestTable() : value(star::CXLHWccAllocator<std::uint64_t>::allocate(kRowCount)) {
        for (std::size_t i = 0; i < kRowCount; ++i) {
            row_keys[i] = kKey + i;
            value.get()[i] = kBottomValue + i;
            has_rows[i] = true;
            std::unique_lock lock(metadata[i]);
            metadata[i].set_valid(true);
            metadata[i].set_ownership(0);
        }
    }

    ~GradusHotOccColdOccHotScanTestTable() override { star::CXLHWccAllocator<std::uint64_t>::deallocate(value, kRowCount); }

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
        for (std::size_t i = 0; i < kRowCount; ++i) {
            if (has_rows[i] && compare_key(key, &row_keys[i]) == 0) {
                return {&metadata[i], &value.get()[i]};
            }
        }
        return {nullptr, nullptr};
    }

    void* search_value(const void* key) override { return std::get<1>(search(key)); }

    void* search_metadata(const void* key) override { return std::get<0>(search(key)); }

    void scan(const void* min_key, std::function<bool(const void*, void*, void*, bool)> scan_processor) override {
        for (std::size_t i = 0; i < kRowCount; ++i) {
            if (has_rows[i] && compare_key(&row_keys[i], min_key) >= 0
                && !scan_processor(&row_keys[i], &metadata[i], &value.get()[i], true)) {
                return;
            }
        }
    }

    bool insert(const void*, const void*, bool = false) override { return false; }

    bool remove(const void* key) override {
        for (std::size_t i = 0; i < kRowCount; ++i) {
            if (compare_key(key, &row_keys[i]) == 0) {
                has_rows[i] = false;
                return true;
            }
        }
        return false;
    }

    void update(
        const void* key, const void* new_value,
        std::function<void(const void*, const void*)> on_update = [](const void*, const void*) {}) override {
        for (std::size_t i = 0; i < kRowCount; ++i) {
            if (compare_key(key, &row_keys[i]) == 0) {
                std::memcpy(&value.get()[i], new_value, sizeof(std::uint64_t));
                on_update(key, new_value);
                return;
            }
        }
        CHECK(false) << "missing test row";
    }

    void deserialize_value(const void*, star::StringPiece) override {}

    void serialize_value(star::Encoder&, const void*) override {}

    std::size_t key_size() const override { return sizeof(std::uint64_t); }

    std::size_t value_size() const override { return sizeof(std::uint64_t); }

    std::size_t field_size() const override { return 1; }

    std::size_t tableID() const override { return kTableId; }

    std::size_t partitionID() const override { return kPartitionId; }

    int tableType() const override { return star::ITable::BTREE; }

    void set_local_tid(std::uint64_t tid) { metadata[0].store_tid(tid); }

    std::size_t local_ownership_count() {
        std::shared_lock lock(metadata[0]);
        return metadata[0].ownership_count();
    }

    bool local_is_shared() {
        std::shared_lock lock(metadata[0]);
        return metadata[0].is_shared();
    }

    bool local_is_exclusive() {
        std::shared_lock lock(metadata[0]);
        return metadata[0].is_exclusive();
    }

    bool local_has_ownership(std::size_t node_id) {
        std::shared_lock lock(metadata[0]);
        return metadata[0].has_ownership(node_id);
    }

    void reset_search_count() { search_count.store(0, std::memory_order_relaxed); }

    std::size_t get_search_count() const { return search_count.load(std::memory_order_acquire); }

    static constexpr std::uint64_t kKey = 42;
    static constexpr std::uint64_t kBottomValue = 111;

  private:
    std::array<std::uint64_t, kRowCount> row_keys{};
    std::array<star::GradusHotOccColdOccMetadataLocal, kRowCount> metadata{};
    star::CXLOffsetPtr<std::uint64_t> value;
    std::array<bool, kRowCount> has_rows{};
    std::atomic<std::size_t> search_count{0};
};

class GradusHotOccColdOccHotScanTestDatabase {
  public:
    using ContextType = star::Context;
    using RandomType = star::Random;

    star::ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        CHECK(table_id == GradusHotOccColdOccHotScanTestTable::kTableId);
        CHECK(partition_id == GradusHotOccColdOccHotScanTestTable::kPartitionId);
        return const_cast<GradusHotOccColdOccHotScanTestTable*>(&table);
    }

    mutable GradusHotOccColdOccHotScanTestTable table;
    std::atomic<std::uint64_t> global_total_commit{0};
};

class GradusHotOccColdOccHotRemoteTestTable : public star::ITable {
  public:
    static constexpr std::size_t kTableId = 7;
    static constexpr std::size_t kPartitionId = 0;

    GradusHotOccColdOccHotRemoteTestTable() : value(star::CXLHWccAllocator<std::uint64_t>::allocate(1)) {
        *value = kBottomValue;
        std::unique_lock lock(metadata);
        metadata.set_ownership(star::GradusHotOccColdOccMetadataRemote::Ownership::EXCLUSIVE);
        metadata.store_tid(13);
    }

    ~GradusHotOccColdOccHotRemoteTestTable() override { star::CXLHWccAllocator<std::uint64_t>::deallocate(value); }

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

    star::GradusHotOccColdOccMetadataRemote::Ownership ownership() const {
        std::shared_lock lock(metadata);
        return metadata.get_ownership();
    }

    static constexpr std::uint64_t kKey = 42;
    static constexpr std::uint64_t kBottomValue = 111;

  private:
    std::uint64_t row_key{kKey};
    mutable star::GradusHotOccColdOccMetadataRemote metadata{true};
    star::CXLOffsetPtr<std::uint64_t> value;
};

class GradusHotOccColdOccHotRemoteTestDatabase {
  public:
    star::ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        CHECK(table_id == GradusHotOccColdOccHotRemoteTestTable::kTableId);
        CHECK(partition_id == GradusHotOccColdOccHotRemoteTestTable::kPartitionId);
        return const_cast<GradusHotOccColdOccHotRemoteTestTable*>(&table);
    }

    mutable GradusHotOccColdOccHotRemoteTestTable table;
};

struct GradusHotOccColdOccHotNeverMasterPartitioner {
    bool has_master_partition(std::size_t) const { return false; }

    std::size_t master_coordinator(std::size_t) const { return 1; }
};

class GradusHotOccColdOccHotScanTestWorkload {
  public:
    using DatabaseType = GradusHotOccColdOccHotScanTestDatabase;
    using TransactionType = star::GradusHotOccColdOccTransaction;
    using StorageType = int;

    GradusHotOccColdOccHotScanTestWorkload(std::size_t, DatabaseType&, star::Random&, star::Partitioner&) {}

    std::unique_ptr<TransactionType> next_transaction(const star::Context&, std::size_t, std::size_t) {
        return nullptr;
    }
};

class GradusHotOccColdOccHotScanTestTransaction : public star::GradusHotOccColdOccTransaction {
  public:
    GradusHotOccColdOccHotScanTestTransaction(std::size_t coordinator_id, std::size_t partition_id, star::Partitioner& partitioner)
        : GradusHotOccColdOccTransaction(coordinator_id, partition_id, partitioner, 0) {
        transaction_id = 1;
        network_size.store(0);
    }

    size_t get_txn_type() override { return 0; }

    int32_t get_partition_count() override { return 1; }

    int32_t get_partition(int) override { return static_cast<int32_t>(partition_id); }

    bool is_single_partition() override { return true; }

    const std::string serialize(std::size_t = 0) override { return {}; }

    void reset_query() override {}

    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

class TestGradusHotOccColdOccAbortTransaction : public star::GradusHotOccColdOccTransaction {
  public:
    TestGradusHotOccColdOccAbortTransaction(star::Partitioner& partitioner) : star::GradusHotOccColdOccTransaction(0, 0, partitioner, 0) {}

    size_t get_txn_type() override { return 0; }

    int32_t get_partition_count() override { return 0; }

    int32_t get_partition(int) override { return 0; }

    bool is_single_partition() override { return true; }

    const std::string serialize(std::size_t = 0) override { return {}; }

    void reset_query() override {}

    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

void test_transaction_access_counters_reset_per_attempt() {
    star::HashPartitioner partitioner(0, 1);
    TestGradusHotOccColdOccAbortTransaction txn(partitioner);

    txn.record_access(3);
    txn.record_access_with_req();

    CHECK_EQ(txn.get_access_count(), 3);
    CHECK_EQ(txn.get_access_with_req_count(), 1);
    CHECK(txn.distributed_transaction);

    txn.reset();

    CHECK_EQ(txn.get_access_count(), 0);
    CHECK_EQ(txn.get_access_with_req_count(), 0);
    CHECK(!txn.distributed_transaction);
}

void test_abort_source_first_wins_and_bucket_helpers() {
    star::HashPartitioner partitioner(0, 1);
    TestGradusHotOccColdOccAbortTransaction txn(partitioner);

    CHECK(txn.get_abort_source() == star::GradusHotOccColdOccAbortSource::NONE);
    CHECK(!txn.has_abort_source());

    txn.set_abort_source(star::GradusHotOccColdOccAbortSource::LOCK_HOTSET_WRITE);
    txn.set_abort_source(star::GradusHotOccColdOccAbortSource::READ_VALIDATION);

    CHECK(txn.get_abort_source() == star::GradusHotOccColdOccAbortSource::LOCK_HOTSET_WRITE);
    CHECK(txn.has_abort_source());
    CHECK(txn.is_abort_lock());
    CHECK(!txn.is_abort_read_validation());
    CHECK(!txn.is_abort_insert());
    CHECK(!txn.is_abort_delete());
    CHECK(!txn.is_abort_ownership());

    txn.clear_abort_source();
    CHECK(txn.get_abort_source() == star::GradusHotOccColdOccAbortSource::NONE);

    txn.set_abort_source(star::GradusHotOccColdOccAbortSource::READ_VALIDATION);
    CHECK(txn.is_abort_read_validation());
    CHECK(!txn.is_abort_lock());
}

void test_commit_stops_on_any_existing_abort_source() {
    GradusHotOccColdOccHotScanTestDatabase db;
    star::Context context;
    context.coordinator_id = 0;

    star::HashPartitioner partitioner(0, 1);
    star::GradusHotOccColdOcc<GradusHotOccColdOccHotScanTestDatabase> protocol(db, context, partitioner);
    TestGradusHotOccColdOccAbortTransaction txn(partitioner);
    txn.remote_request_handler = [](std::size_t) { return 0; };

    star::test::MessageBuffersTopology topology(1);
    auto buffers = topology.make_endpoint(0);
    txn.set_abort_source(star::GradusHotOccColdOccAbortSource::READ_VALIDATION);

    CHECK(!protocol.commit(txn, *buffers));
}

void test_shared_state_separates_sample_and_metadata_capacities() {
    ensure_cxlalloc_initialized();

    star::GradusHotOccColdOccHotSharedState shared_state(2, 4, 1);

    CHECK(shared_state.metadata_slot(0, 0) != nullptr);
    CHECK(shared_state.metadata_slot(1, 0) != nullptr);
}

void test_remote_rebuild_uses_owner_published_shared_slots() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotRemoteTestDatabase db;

    star::GradusHotOccColdOccHotSharedState shared_state(2, 1);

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

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    star::HashPartitioner partitioner(1, 2);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotRemoteTestTable::kKey, GradusHotOccColdOccHotRemoteTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotRemoteTestTable::kPartitionId);
    auto owner_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *owner_value = 222;

    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    std::atomic<bool> rebuild_returned{false};

    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner);
        rebuild_returned.store(true, std::memory_order_release);
    });

    shared_state.barrier(0, 1, [] {});
    shared_state.barrier(0, 2, [] {});
    shared_state.barrier(0, 3, [] {});

    std::atomic<bool> worker_blocked{false};
    std::thread blocked_worker([&] {
        while (!worker_blocked.load(std::memory_order_acquire) && !rebuild_returned.load(std::memory_order_acquire)) {
            runtime.wait_if_rebuilding(0, [&] { worker_blocked.store(true, std::memory_order_release); });
            std::this_thread::yield();
        }
    });

    shared_state.barrier(0, 4, [] {});
    shared_state.publish_hot_slot(0, 0, true, 0, star::cxl_pointer_to_offset(owner_value.get()));
    shared_state.barrier(0, 5, [] {});

    const auto return_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while (!rebuild_returned.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < return_deadline) {
        std::this_thread::yield();
    }

    rebuild_thread.join();
    blocked_worker.join();

    CHECK(rebuild_returned.load(std::memory_order_acquire));
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);
    CHECK(hot_entry->metadata == shared_state.metadata_slot(0, 0));
    CHECK(hot_entry->value == owner_value.get());

    delete hotset;
    star::CXLHWccAllocator<std::uint64_t>::deallocate(owner_value);
}

void test_rebuild_blocks_workers_before_populating_new_hotset() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 2;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(2, 1, 16, 2, kTestSampleRingCapacity, &shared_state, context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);

    std::atomic<bool> rebuild_returned{false};
    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner);
        rebuild_returned.store(true, std::memory_order_release);
    });

    std::atomic<bool> worker_0_blocked{false};
    std::atomic<bool> worker_1_blocked{false};
    std::thread blocked_worker_0([&] {
        while (!worker_0_blocked.load(std::memory_order_acquire) && !rebuild_returned.load(std::memory_order_acquire)) {
            runtime.wait_if_rebuilding(0, [&] { worker_0_blocked.store(true, std::memory_order_release); });
            std::this_thread::yield();
        }
    });
    std::thread blocked_worker_1([&] {
        while (!worker_1_blocked.load(std::memory_order_acquire) && !rebuild_returned.load(std::memory_order_acquire)) {
            runtime.wait_if_rebuilding(1, [&] { worker_1_blocked.store(true, std::memory_order_release); });
            std::this_thread::yield();
        }
    });
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    while ((!worker_0_blocked.load(std::memory_order_acquire) || !worker_1_blocked.load(std::memory_order_acquire))
           && std::chrono::steady_clock::now() < deadline) {
        CHECK(db.table.get_search_count() == 0);
        std::this_thread::yield();
    }
    CHECK(worker_0_blocked.load(std::memory_order_acquire));
    CHECK(worker_1_blocked.load(std::memory_order_acquire));
    blocked_worker_0.join();
    blocked_worker_1.join();
    rebuild_thread.join();

    CHECK(rebuild_returned.load(std::memory_order_acquire));
    CHECK(db.table.get_search_count() == 1);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    delete hotset;
}

void test_rebuild_initializes_local_hot_entry_tid_to_zero() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;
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

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);
    CHECK(hot_entry->hot_metadata().load_tid() == 0);

    delete hotset;
}

void test_rebuild_can_prepare_after_pausing_workers() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;
    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_precompute_before_pause = false;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);
    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity,
                                               &shared_state, context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey,
                                      GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    CHECK(runtime.hotset() != nullptr);
    CHECK(runtime.hotset()->find(hot_key) != nullptr);
    CHECK_EQ(runtime.pause_rebuild_count(), 1);
    delete runtime.hotset();
}

void test_rebuild_preserves_existing_hot_entry_metadata() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 2;
    context.partition_num = 2;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 2);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 2, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto extra_hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 2);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    auto* old_entry = first_hotset->find(hot_key);
    CHECK(old_entry != nullptr);
    auto old_hot_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *old_hot_value = 777;
    old_entry->value = old_hot_value.get();
    {
        std::unique_lock latch(old_entry->hot_metadata());
        CHECK(old_entry->hot_metadata().try_lock_row());
        old_entry->hot_metadata().set_valid(true);
        old_entry->hot_metadata().clear_ownership();
        old_entry->hot_metadata().set_ownership(0);
        old_entry->hot_metadata().store_tid(41);
    }
    old_entry->hot_metadata().unlock_row();

    db.table.set_local_tid(99);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, extra_hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* new_hotset = runtime.hotset();
    CHECK(new_hotset != nullptr);
    auto* new_entry = new_hotset->find(hot_key);
    CHECK(new_entry != nullptr);
    CHECK(new_entry->value == old_hot_value.get());
    CHECK(new_entry->hot_metadata().load_tid() == 41);
    {
        std::shared_lock latch(new_entry->hot_metadata());
        CHECK(new_entry->hot_metadata().has_ownership(0));
    }
    CHECK(!new_entry->hot_metadata().is_row_locked());

    delete new_hotset;
    star::CXLHWccAllocator<std::uint64_t>::deallocate(old_hot_value);
}

void test_rebuild_skips_hotset_switch_when_samples_match_existing_buffer() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(db.table.get_search_count() == 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    CHECK(runtime.hotset() == first_hotset);
    CHECK(db.table.get_search_count() == 1);

    delete first_hotset;
}

void test_rebuild_reuses_existing_hotset_when_current_samples_are_already_hot() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto stale_sample_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(first_hotset->find(hot_key) != nullptr);
    CHECK(db.table.get_search_count() == 1);

    shared_state.sample_buffer(0)[0] = star::GradusHotOccColdOccHotSample(stale_sample_key, GradusHotOccColdOccHotScanTestTable::kPartitionId, 1);
    shared_state.publish_sample_buffer(0, 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    CHECK(runtime.hotset() == first_hotset);
    CHECK(db.table.get_search_count() == 1);

    delete first_hotset;
}

void test_rebuild_extends_old_hotset_when_union_fits_capacity() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 3;
    context.gradus_hotset_size = context.gradus_hotset_heap_capacity * context.coordinator_num;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   kTestSampleRingCapacity, &shared_state, context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto new_hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    auto* first_entry = first_hotset->find(hot_key);
    CHECK(first_entry != nullptr);
    CHECK(first_entry->metadata == shared_state.metadata_slot(0, 0));

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, new_hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    CHECK(runtime.hotset() == first_hotset);
    CHECK(first_hotset->size() == 2);
    auto* retained_entry = first_hotset->find(hot_key);
    CHECK(retained_entry != nullptr);
    CHECK(retained_entry->metadata == shared_state.metadata_slot(0, 0));
    auto* inserted_entry = first_hotset->find(new_hot_key);
    CHECK(inserted_entry != nullptr);
    CHECK(inserted_entry->metadata == shared_state.metadata_slot(0, 1));

    delete first_hotset;
}

void test_rebuild_replacement_recycles_removed_candidate_slot() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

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
    context.gradus_hotset_sample_decay_shift = 63;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);
    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   kTestSampleRingCapacity, &shared_state, context.coordinator_id);

    const auto old_a = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto old_b = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto new_c = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 2, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, old_a, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, old_b, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(first_hotset->find(old_a)->metadata == shared_state.metadata_slot(0, 0));
    CHECK(first_hotset->find(old_b)->metadata == shared_state.metadata_slot(0, 1));

    runtime.enqueue_sample(0, old_b, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, new_c, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* second_hotset = runtime.hotset();
    CHECK(second_hotset != nullptr);
    CHECK(second_hotset != first_hotset);
    CHECK(second_hotset->find(old_a) == nullptr);
    CHECK(second_hotset->find(old_b)->metadata == shared_state.metadata_slot(0, 1));
    CHECK(second_hotset->find(new_c)->metadata == shared_state.metadata_slot(0, 0));

    delete second_hotset;
}

void test_invalid_inserted_candidate_does_not_enter_hotset() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 1;
    context.gradus_hotset_size = 1;
    context.gradus_hotset_reuse_difference_rate = 0.0;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);
    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   kTestSampleRingCapacity, &shared_state, context.coordinator_id);

    const auto missing_key =
        make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + GradusHotOccColdOccHotScanTestTable::kRowCount,
                     GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, missing_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    CHECK(hotset->size() == 0);
    CHECK(hotset->find(missing_key) == nullptr);

    delete hotset;
}

void test_replacement_rebuild_does_not_fill_with_removed_candidates() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 3;
    context.gradus_hotset_size = context.gradus_hotset_heap_capacity * context.coordinator_num;
    context.gradus_hotset_sample_decay_shift = 63;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);
    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   kTestSampleRingCapacity, &shared_state, context.coordinator_id);

    const auto old_a = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto old_b = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto old_c = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 2, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto new_d = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 3, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, old_a, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, old_b, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, old_c, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(first_hotset->find(old_a)->metadata == shared_state.metadata_slot(0, 0));
    CHECK(first_hotset->find(old_b)->metadata == shared_state.metadata_slot(0, 1));
    CHECK(first_hotset->find(old_c)->metadata == shared_state.metadata_slot(0, 2));

    runtime.enqueue_sample(0, new_d, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* second_hotset = runtime.hotset();
    CHECK(second_hotset != nullptr);
    CHECK(second_hotset != first_hotset);
    CHECK(second_hotset->size() == 1);
    CHECK(second_hotset->find(old_a) == nullptr);
    CHECK(second_hotset->find(new_d)->metadata == shared_state.metadata_slot(0, 0));

    delete second_hotset;
}

void test_replacement_rebuild_reuses_unconsumed_removed_slot_later() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 3;
    context.gradus_hotset_size = context.gradus_hotset_heap_capacity * context.coordinator_num;
    context.gradus_hotset_sample_decay_shift = 63;
    context.gradus_hotset_reuse_difference_rate = 0.0;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);
    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   kTestSampleRingCapacity, &shared_state, context.coordinator_id);

    const auto old_a = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto old_b = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto old_c = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 2, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto new_d = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 3, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto new_e = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 4, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, old_a, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, old_b, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, old_c, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);
    CHECK(first_hotset->find(old_a)->metadata == shared_state.metadata_slot(0, 0));
    CHECK(first_hotset->find(old_b)->metadata == shared_state.metadata_slot(0, 1));
    CHECK(first_hotset->find(old_c)->metadata == shared_state.metadata_slot(0, 2));

    runtime.enqueue_sample(0, old_c, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, new_d, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* second_hotset = runtime.hotset();
    CHECK(second_hotset != nullptr);
    CHECK(second_hotset != first_hotset);
    CHECK(second_hotset->find(old_a) == nullptr);
    CHECK(second_hotset->find(old_b) == nullptr);
    CHECK(second_hotset->find(old_c)->metadata == shared_state.metadata_slot(0, 2));
    CHECK(second_hotset->find(new_d)->metadata == shared_state.metadata_slot(0, 0));
    CHECK(shared_state.hot_value_offset(0, 1) == 0);

    runtime.enqueue_sample(0, old_c, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, new_d, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, new_e, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* third_hotset = runtime.hotset();
    CHECK(third_hotset != nullptr);
    CHECK(third_hotset != second_hotset);
    CHECK(third_hotset->find(old_c)->metadata == shared_state.metadata_slot(0, 2));
    CHECK(third_hotset->find(new_d)->metadata == shared_state.metadata_slot(0, 0));
    CHECK(third_hotset->find(new_e)->metadata == shared_state.metadata_slot(0, 1));

    delete third_hotset;
}

void test_rebuild_reuse_difference_rate_comes_from_context() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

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

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* first_hotset = runtime.hotset();
    CHECK(first_hotset != nullptr);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* second_hotset = runtime.hotset();
    CHECK(second_hotset != nullptr);
    CHECK(second_hotset != first_hotset);

    delete second_hotset;
}

void test_rebuild_rotates_published_sample_buffers() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 1;
    context.gradus_hotset_size = 1;
    context.gradus_hotset_reuse_difference_rate = 0.0;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);
    auto* first_buffer = shared_state.sample_buffer(0, 0);
    auto* second_buffer = shared_state.sample_buffer(0, 1);
    CHECK(first_buffer != second_buffer);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   kTestSampleRingCapacity, &shared_state, context.coordinator_id);
    star::HashPartitioner partitioner(0, 1);

    const auto first_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto second_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);

    runtime.enqueue_sample(0, first_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    CHECK(shared_state.published_sample_buffer(0) == first_buffer);
    CHECK(shared_state.sample_count(0) == 1);
    CHECK(first_buffer[0].key == first_key);

    runtime.enqueue_sample(0, second_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    CHECK(shared_state.published_sample_buffer(0) == second_buffer);
    CHECK(shared_state.sample_count(0) == 1);
    CHECK(second_buffer[0].key == second_key);
    CHECK(first_buffer[0].key == first_key);

    delete runtime.hotset();
}

void test_rebuild_binds_hotset_size_to_heap_capacity_times_host_count() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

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

    star::GradusHotOccColdOccHotSharedState shared_state(1, 2);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 2, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto extra_hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    star::HashPartitioner partitioner(0, 1);

    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, extra_hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    CHECK(hotset->size() == context.gradus_hotset_heap_capacity * context.coordinator_num);
    CHECK(hotset->find(hot_key) != nullptr);
    CHECK(hotset->find(extra_hot_key) != nullptr);

    delete hotset;
}

void test_worker_sample_ring_overwrites_oldest_candidates() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;
    context.gradus_hotset_heap_capacity = 3;
    context.gradus_hotset_size = context.gradus_hotset_heap_capacity * context.coordinator_num;
    context.gradus_hotset_sample_ring_capacity = 2;

    star::GradusHotOccColdOccHotSharedState shared_state(1, context.gradus_hotset_heap_capacity);
    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, context.gradus_hotset_heap_capacity, 16, 2,
                                   context.gradus_hotset_sample_ring_capacity, &shared_state, context.coordinator_id);

    const auto overwritten_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto retained_key_a = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 1, GradusHotOccColdOccHotScanTestTable::kTableId);
    const auto retained_key_b = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey + 2, GradusHotOccColdOccHotScanTestTable::kTableId);

    runtime.enqueue_sample(0, overwritten_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, retained_key_a, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    runtime.enqueue_sample(0, retained_key_b, GradusHotOccColdOccHotScanTestTable::kPartitionId);

    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    std::atomic<bool> rebuild_returned{false};
    std::thread rebuild_thread([&] {
        runtime.maybe_rebuild_hotset(context, db, partitioner);
        rebuild_returned.store(true, std::memory_order_release);
    });

    std::atomic<bool> worker_blocked{false};
    std::thread blocked_worker([&] {
        while (!worker_blocked.load(std::memory_order_acquire) && !rebuild_returned.load(std::memory_order_acquire)) {
            runtime.wait_if_rebuilding(0, [&] { worker_blocked.store(true, std::memory_order_release); });
            std::this_thread::yield();
        }
    });
    blocked_worker.join();
    rebuild_thread.join();

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    CHECK(hotset->find(overwritten_key) == nullptr);
    CHECK(hotset->find(retained_key_a) != nullptr);
    CHECK(hotset->find(retained_key_b) != nullptr);

    delete hotset;
}

void test_rebuild_preserves_local_table_ownership() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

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
}

void test_hot_rebuild_thread_can_start_and_stop_without_runtime() {
    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.gradus_hot_runtime = nullptr;

    star::GradusHotOccColdOccHotRebuildThread rebuild_thread(0, db, context);
    rebuild_thread.start();
    rebuild_thread.stop();
    rebuild_thread.join();
}

void test_rebuild_thread_shutdown_epoch_unblocks_inflight_rebuild_barrier() {
    ensure_cxlalloc_initialized();

    star::GradusHotOccColdOccHotSharedState shared_state(2, 1);
    star::GradusHotOccColdOccHotRuntime runtime_0(0, 1, 16, 2, kTestSampleRingCapacity, &shared_state, 0);
    star::GradusHotOccColdOccHotRuntime runtime_1(0, 1, 16, 2, kTestSampleRingCapacity, &shared_state, 1);

    std::atomic<bool> host_0_returned{false};

    std::thread host_0_shutdown([&] {
        runtime_0.shutdown_rebuild_thread(0);
        host_0_returned.store(true, std::memory_order_release);
    });

    shared_state.barrier(1, 1, [] { __builtin_ia32_pause(); });
    CHECK(!host_0_returned.load(std::memory_order_acquire));

    runtime_1.shutdown_rebuild_thread(1);
    host_0_shutdown.join();
    CHECK(host_0_returned.load(std::memory_order_acquire));
}

void test_non_master_rebuild_drops_remote_cached_ownership() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotRemoteTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 2;
    context.partition_num = 2;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(2, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotRemoteTestTable::kKey, GradusHotOccColdOccHotRemoteTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotRemoteTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    GradusHotOccColdOccHotNeverMasterPartitioner partitioner;
    std::thread rebuild_thread([&] { runtime.maybe_rebuild_hotset(context, db, partitioner); });

    shared_state.barrier(1, 1, [] {});
    shared_state.barrier(1, 2, [] {});
    shared_state.barrier(1, 3, [] {});
    std::atomic<bool> worker_blocked{false};
    std::thread blocked_worker([&] {
        while (!worker_blocked.load(std::memory_order_acquire)) {
            runtime.wait_if_rebuilding(0, [&] { worker_blocked.store(true, std::memory_order_release); });
            std::this_thread::yield();
        }
    });
    shared_state.barrier(1, 4, [] {});
    shared_state.publish_hot_slot(1, 0, false, 0, 0);
    shared_state.barrier(1, 5, [] {});
    rebuild_thread.join();
    blocked_worker.join();

    CHECK(db.table.ownership() == star::GradusHotOccColdOccMetadataRemote::Ownership::NONE);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    delete hotset;
}

void test_sampling_skips_local_index_reads() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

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

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t value = 0;
    txn.search_local_index(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, value, true);
    CHECK(!txn.process_requests(0));
    CHECK_EQ(txn.get_access_count(), 0);
    CHECK_EQ(txn.get_access_with_req_count(), 0);

    executor.sample_transaction_attempt(txn);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    CHECK(hotset->find(hot_key) == nullptr);

    delete hotset;
}

void test_sampling_skips_unmarked_local_reads() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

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

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t value = 0;
    txn.search_for_read(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, value);
    CHECK(!txn.process_requests(0));
    CHECK_EQ(txn.get_access_count(), 1);
    CHECK_EQ(txn.get_access_with_req_count(), 0);

    executor.sample_transaction_attempt(txn);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    CHECK(hotset->find(hot_key) == nullptr);

    delete hotset;
}

void test_sampling_keeps_hotset_hits_visible() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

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

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t value = 0;
    txn.search_for_read(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, value);
    star::GradusHotOccColdOccHotMetadata hot_metadata(false, 0);
    star::GradusHotOccColdOccHotEntry hot_entry(&hot_metadata, reinterpret_cast<void*>(1));
    txn.readSet[0].set_hot_entry(&hot_entry);

    executor.sample_transaction_attempt(txn);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, partitioner);

    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    CHECK(hotset->find(hot_key) != nullptr);

    delete hotset;
}

void test_local_scan_routes_materialized_keys_through_hotset_read_path() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, hotset_partitioner);
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    auto hot_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *hot_value = 222;
    hot_entry->value = hot_value.get();
    db.table.reset_search_count();

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::vector<star::RowRef> scan_results;
    std::uint64_t min_key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t max_key = GradusHotOccColdOccHotScanTestTable::kKey;
    txn.scan_for_read(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, min_key, max_key, 1,
                      &scan_results);

    CHECK(!txn.process_requests(0));
    CHECK(scan_results.size() == 1);
    CHECK_EQ(txn.get_access_count(), 1);
    CHECK_EQ(txn.get_access_with_req_count(), 0);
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
    star::CXLHWccAllocator<std::uint64_t>::deallocate(hot_value);
}

void test_hot_update_locks_at_commit_and_bumps_hot_tid() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, hotset_partitioner);
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t read_value = 0;
    txn.search_for_update(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, read_value);

    CHECK(!txn.process_requests(0));
    CHECK(read_value == GradusHotOccColdOccHotScanTestTable::kBottomValue);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == hot_entry);
    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(!hot_entry->hot_metadata().is_row_locked());

    const auto initial_hot_tid = hot_entry->hot_metadata().load_tid();
    read_value = 333;
    txn.update(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, read_value);

    CHECK(executor.protocol.commit(txn, executor.message_buffers));
    CHECK(hot_entry->hot_metadata().load_tid() == initial_hot_tid + 1);
    CHECK(!hot_entry->hot_metadata().is_row_locked());

    auto* hot_value = static_cast<std::uint64_t*>(hot_entry->value);
    CHECK(hot_value != nullptr);
    CHECK(*hot_value == read_value);
    {
        std::shared_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().has_ownership(0));
    }

    delete hotset;
}

void test_hot_read_waits_for_hot_row_lock_like_local_owned_read() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, hotset_partitioner);
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    {
        std::unique_lock latch(hot_entry->hot_metadata());
        CHECK(hot_entry->hot_metadata().try_lock_row());
    }

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t read_value = 0;
    txn.search_for_read(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, read_value);

    std::thread unlocker([hot_entry] {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        hot_entry->hot_metadata().unlock_row();
    });

    const bool aborted = txn.process_requests(0);
    unlocker.join();

    CHECK(!aborted);
    CHECK(!txn.has_abort_source());
    CHECK(read_value == GradusHotOccColdOccHotScanTestTable::kBottomValue);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == hot_entry);
    CHECK(!txn.readSet[0].get_write_lock_bit());
    CHECK(!hot_entry->hot_metadata().is_row_locked());

    delete hotset;
}

void test_hot_read_validation_requires_hot_ownership() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;

    star::HashPartitioner partitioner(0, 1);
    star::GradusHotOccColdOcc<GradusHotOccColdOccHotScanTestDatabase> protocol(db, context, partitioner);
    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, partitioner);
    txn.remote_request_handler = [](std::size_t) { return 0; };

    auto hot_value = star::CXLHWccAllocator<std::uint64_t>::allocate(1);
    *hot_value = GradusHotOccColdOccHotScanTestTable::kBottomValue;
    star::GradusHotOccColdOccHotMetadata hot_metadata(false, 0);
    star::GradusHotOccColdOccHotEntry hot_entry(&hot_metadata, hot_value.get());
    {
        std::unique_lock latch(hot_entry.hot_metadata());
        hot_entry.hot_metadata().set_valid(true);
    }

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t value = 0;
    star::GradusHotOccColdOccRWKey read_key;
    read_key.set_table_id(GradusHotOccColdOccHotScanTestTable::kTableId);
    read_key.set_partition_id(GradusHotOccColdOccHotScanTestTable::kPartitionId);
    read_key.set_key(&key);
    read_key.set_value(&value);
    read_key.set_hot_entry(&hot_entry);
    read_key.set_tid(hot_entry.hot_metadata().load_tid());
    read_key.set_read_request_bit();
    txn.readSet.push_back(read_key);

    star::test::MessageBuffersTopology topology(1);
    auto buffers = topology.make_endpoint(0);
    CHECK(!protocol.commit(txn, *buffers));
    CHECK(txn.get_abort_source() == star::GradusHotOccColdOccAbortSource::READ_VALIDATION);

    star::CXLHWccAllocator<std::uint64_t>::deallocate(hot_value);
}

void test_local_index_read_skips_hot_validation() {
    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;

    star::HashPartitioner partitioner(0, 1);
    star::GradusHotOccColdOcc<GradusHotOccColdOccHotScanTestDatabase> protocol(db, context, partitioner);
    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, partitioner);
    txn.remote_request_handler = [](std::size_t) { return 0; };

    star::GradusHotOccColdOccHotMetadata hot_metadata(false, 0);
    star::GradusHotOccColdOccHotEntry hot_entry(&hot_metadata, nullptr);
    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t value = 0;
    star::GradusHotOccColdOccRWKey read_key;
    read_key.set_table_id(GradusHotOccColdOccHotScanTestTable::kTableId);
    read_key.set_partition_id(GradusHotOccColdOccHotScanTestTable::kPartitionId);
    read_key.set_key(&key);
    read_key.set_value(&value);
    read_key.set_hot_entry(&hot_entry);
    read_key.set_local_index_read_bit();
    read_key.set_read_request_bit();
    txn.readSet.push_back(read_key);

    star::test::MessageBuffersTopology topology(1);
    auto buffers = topology.make_endpoint(0);
    CHECK(protocol.commit(txn, *buffers));
    CHECK(!txn.has_abort_source());
}

void test_hot_update_uses_commit_tid_derived_from_hot_read_tid() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;
    context.gradus_hotset_window_ms = 1;

    star::GradusHotOccColdOccHotSharedState shared_state(1, 1);

    star::GradusHotOccColdOccHotRuntime runtime(context.worker_num, 1, 16, 2, kTestSampleRingCapacity, &shared_state,
                                   context.coordinator_id);
    context.gradus_hot_runtime = &runtime;

    const auto hot_key = make_hot_key(GradusHotOccColdOccHotScanTestTable::kKey, GradusHotOccColdOccHotScanTestTable::kTableId);
    runtime.enqueue_sample(0, hot_key, GradusHotOccColdOccHotScanTestTable::kPartitionId);
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    star::HashPartitioner hotset_partitioner(0, 1);
    maybe_rebuild_hotset_with_workers(runtime, context, db, hotset_partitioner);
    auto* hotset = runtime.hotset();
    CHECK(hotset != nullptr);
    auto* hot_entry = hotset->find(hot_key);
    CHECK(hot_entry != nullptr);

    for (std::uint64_t i = 0; i < 9; ++i) {
        {
            std::unique_lock latch(hot_entry->hot_metadata());
            CHECK(hot_entry->hot_metadata().try_lock_row());
            hot_entry->hot_metadata().set_valid(true);
            hot_entry->hot_metadata().clear_ownership();
            hot_entry->hot_metadata().set_ownership(0);
            hot_entry->hot_metadata().store_tid(i + 1);
        }
        hot_entry->hot_metadata().unlock_row();
    }
    CHECK(hot_entry->hot_metadata().load_tid() == 9);

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t read_value = 0;
    txn.search_for_update(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, read_value);

    CHECK(!txn.process_requests(0));

    read_value = 444;
    txn.update(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, key, read_value);

    CHECK(executor.protocol.commit(txn, executor.message_buffers));
    CHECK(txn.commit_tid == 10);
    CHECK(hot_entry->hot_metadata().load_tid() == txn.commit_tid);

    delete hotset;
}

void test_local_scan_fallback_reuses_scan_metadata_without_index_search() {
    ensure_cxlalloc_initialized();

    GradusHotOccColdOccHotScanTestDatabase db;

    star::Context context;
    context.coordinator_id = 0;
    context.coordinator_num = 1;
    context.partition_num = 1;
    context.worker_num = 1;
    context.io_thread_num = 0;
    context.partitioner = "hash";
    context.wal_group_commit_time = 0;

    star::test::ContextMessageBuffersFixture message_context(context);
    std::atomic<std::uint32_t> worker_status{0};
    std::atomic<std::uint32_t> n_complete_workers{0};
    std::atomic<std::uint32_t> n_started_workers{0};
    star::GradusHotOccColdOccExecutor<GradusHotOccColdOccHotScanTestWorkload> executor(0, 0, db, context, worker_status, n_complete_workers,
                                                             n_started_workers);

    GradusHotOccColdOccHotScanTestTransaction txn(0, GradusHotOccColdOccHotScanTestTable::kPartitionId, *executor.partitioner);
    executor.setupHandlers(txn);

    std::vector<star::RowRef> scan_results;
    std::uint64_t min_key = GradusHotOccColdOccHotScanTestTable::kKey;
    std::uint64_t max_key = GradusHotOccColdOccHotScanTestTable::kKey;
    db.table.reset_search_count();
    txn.scan_for_read(GradusHotOccColdOccHotScanTestTable::kTableId, GradusHotOccColdOccHotScanTestTable::kPartitionId, min_key, max_key, 1,
                      &scan_results);

    CHECK(!txn.process_requests(0));
    CHECK(scan_results.size() == 1);
    CHECK(txn.readSet.size() == 1);
    CHECK(txn.readSet[0].get_hot_entry() == nullptr);
    CHECK(*static_cast<std::uint64_t*>(scan_results[0].value) == GradusHotOccColdOccHotScanTestTable::kBottomValue);
    CHECK(db.table.get_search_count() == 0);
}

void test_remove_response_decrements_pending_response() {
    GradusHotOccColdOccHotScanTestTable table;
    star::HashPartitioner partitioner(0, 1);
    TestGradusHotOccColdOccAbortTransaction txn(partitioner);
    txn.pendingResponses = 1;

    star::test::MessageBuffersTopology topology(2);
    auto sender = topology.make_endpoint(0);
    auto receiver = topology.make_endpoint(1);
    auto message_size =
        star::GradusHotOccColdOccMessageFactory::new_remove_response_message(*sender, 1, 0, table, true);
    CHECK(message_size == star::Message::kHeaderSize + sizeof(bool));

    CHECK_EQ(receiver->drain_public_buffer(1), 1);
    star::Message response;
    CHECK(receiver->try_receive(response));
    auto handlers = star::GradusHotOccColdOccMessageHandler::get_message_handlers();
    handlers[static_cast<int>(star::GradusHotOccColdOccMessage::REMOVE_RESPONSE)](response, *receiver, table, &txn);

    CHECK(txn.pendingResponses == 0);
}

void test_read_request_with_write_lock_grants_exclusive_ownership() {
    GradusHotOccColdOccHotScanTestTable table;
    star::HashPartitioner partitioner(0, 2);
    TestGradusHotOccColdOccAbortTransaction txn(partitioner);

    star::test::MessageBuffersTopology topology(2);
    auto primary = topology.make_endpoint(0);
    auto requester = topology.make_endpoint(1);
    const std::uint64_t key = GradusHotOccColdOccHotScanTestTable::kKey;
    constexpr std::uint32_t key_offset = 3;
    auto message_size = star::GradusHotOccColdOccMessageFactory::new_read_request_message(
        *requester, 0, 0, table, &key, key_offset, true);
    CHECK(message_size == star::Message::kHeaderSize + table.key_size() + sizeof(key_offset) + sizeof(bool));

    CHECK_EQ(primary->drain_public_buffer(1), 1);
    star::Message request;
    CHECK(primary->try_receive(request));
    auto handlers = star::GradusHotOccColdOccMessageHandler::get_message_handlers();
    handlers[static_cast<int>(star::GradusHotOccColdOccMessage::READ_REQUEST)](request, *primary, table, &txn);

    CHECK(table.local_is_exclusive());
    CHECK(table.local_ownership_count() == 1);
    CHECK(table.local_has_ownership(1));
    CHECK(!table.local_has_ownership(0));
}

void test_any_worker_in_group_handles_scan_request_and_responds_to_origin_worker() {
    GradusHotOccColdOccHotScanTestTable table;
    star::HashPartitioner partitioner(1, 2);
    GradusHotOccColdOccHotScanTestTransaction txn(
        1, GradusHotOccColdOccHotScanTestTable::kPartitionId, partitioner);

    star::test::MessageBuffersTopology topology(2, 2, 2);
    auto requester = topology.make_endpoint(0, 0);
    auto handler = topology.make_endpoint(1, 1);
    const std::uint64_t min_key = GradusHotOccColdOccHotScanTestTable::kKey;
    const std::uint64_t max_key = GradusHotOccColdOccHotScanTestTable::kKey;

    (void)star::GradusHotOccColdOccMessageFactory::new_scan_request_message(
        *requester, 1, 0, table, &min_key, &max_key, 1, 0);
    CHECK_EQ(handler->drain_public_buffer(1), 1);

    star::Message request;
    CHECK(handler->try_receive(request));
    CHECK(request.is_anycast());
    auto handlers = star::GradusHotOccColdOccMessageHandler::get_message_handlers();
    handlers[static_cast<int>(star::GradusHotOccColdOccMessage::SCAN_REQUEST)](request, *handler, table, &txn);

    CHECK(!txn.has_abort_source());
    CHECK(txn.network_size.load() > 0);
    CHECK_EQ(requester->drain_public_buffer(1), 1);
    star::Message response;
    CHECK(requester->try_receive(response));
    CHECK(response.is_direct());
    CHECK_EQ(response.destination_host_id(), 0);
    CHECK_EQ(response.destination_worker_id(), 0);
    CHECK_EQ(response.message_type(), static_cast<std::uint8_t>(star::GradusHotOccColdOccMessage::SCAN_RESPONSE));
}

void test_intermediate_invalidate_response_uses_payload_origin_without_transaction_sets() {
    GradusHotOccColdOccHotScanTestTable table;
    star::HashPartitioner partitioner(1, 3);
    GradusHotOccColdOccHotScanTestTransaction txn(
        1, GradusHotOccColdOccHotScanTestTable::kPartitionId, partitioner);
    star::GradusHotOccColdOccMetadataLocal metadata{true};
    metadata.set_pending(1);

    star::test::MessageBuffersTopology topology(3, 2, 2);
    auto origin = topology.make_endpoint(0, 0);
    auto intermediate = topology.make_endpoint(1, 1);
    auto owner = topology.make_endpoint(2, 0);

    (void)star::GradusHotOccColdOccMessageFactory::new_invalidate_response_message(
        *owner, 1, 1, table, true, 17, 0, star::GradusHotOccColdOccRequestType::READ, &metadata, 0, 0, 9);
    CHECK_EQ(intermediate->drain_public_buffer(1), 1);

    star::Message invalidate_response;
    CHECK(intermediate->try_receive(invalidate_response));
    CHECK(invalidate_response.is_direct());
    CHECK(txn.readSet.empty());
    CHECK(txn.writeSet.empty());
    CHECK(txn.deleteSet.empty());
    auto handlers = star::GradusHotOccColdOccMessageHandler::get_message_handlers();
    handlers[static_cast<int>(star::GradusHotOccColdOccMessage::INVALIDATE_RESPONSE)](
        invalidate_response, *intermediate, table, &txn);

    CHECK(txn.readSet.empty());
    CHECK(txn.writeSet.empty());
    CHECK(txn.deleteSet.empty());
    CHECK_EQ(origin->drain_public_buffer(1), 1);
    star::Message final_response;
    CHECK(origin->try_receive(final_response));
    CHECK(final_response.is_direct());
    CHECK_EQ(final_response.destination_host_id(), 0);
    CHECK_EQ(final_response.destination_worker_id(), 0);
    CHECK_EQ(final_response.message_type(), static_cast<std::uint8_t>(star::GradusHotOccColdOccMessage::READ_RESPONSE));
}

} // namespace

int main() {
    test_transaction_access_counters_reset_per_attempt();
    test_sampler_tracks_top_keys();
    test_sampler_shift_scales_entries_and_sketch_counts();
    test_sampler_max_shift_zeros_counters();
    test_context_defaults_to_gradus_sample_decay();
    test_setup_context_configures_hotset_size_independently_from_heap_capacity();
    test_sampler_clear_resets_sketch_counts();
    test_sampler_builds_heap_entries_in_external_sample_buffer();
    test_sample_ring_capacity_zero_is_noop();
    test_sample_ring_drains_in_insertion_order_before_full();
    test_sample_ring_overwrites_oldest_entries();
    test_sample_ring_reuses_slots_after_drain();
    test_hot_sample_ring_drain_bounded_respects_limit();
    test_sample_ring_concurrent_push_and_drain_produces_valid_samples();
    test_sampler_snapshot_preserves_heap_order_for_equal_counters();
    test_sampler_replaces_coldest_entry_in_single_heap();
    test_hotset_supports_insert_and_readback();
    test_hotset_tracks_inserted_table_ids();
    test_hotset_does_not_grow_past_declared_capacity();
    test_hotset_deduplicates_inserts();
    test_remote_rebuild_uses_owner_published_shared_slots();
    test_rebuild_blocks_workers_before_populating_new_hotset();
    test_rebuild_initializes_local_hot_entry_tid_to_zero();
    test_rebuild_can_prepare_after_pausing_workers();
    test_rebuild_preserves_existing_hot_entry_metadata();
    test_rebuild_skips_hotset_switch_when_samples_match_existing_buffer();
    test_rebuild_reuses_existing_hotset_when_current_samples_are_already_hot();
    test_rebuild_extends_old_hotset_when_union_fits_capacity();
    test_rebuild_replacement_recycles_removed_candidate_slot();
    test_invalid_inserted_candidate_does_not_enter_hotset();
    test_replacement_rebuild_does_not_fill_with_removed_candidates();
    test_replacement_rebuild_reuses_unconsumed_removed_slot_later();
    test_rebuild_reuse_difference_rate_comes_from_context();
    test_rebuild_rotates_published_sample_buffers();
    test_rebuild_binds_hotset_size_to_heap_capacity_times_host_count();
    test_worker_sample_ring_overwrites_oldest_candidates();
    test_rebuild_preserves_local_table_ownership();
    test_hot_rebuild_thread_can_start_and_stop_without_runtime();
    test_rebuild_thread_shutdown_epoch_unblocks_inflight_rebuild_barrier();
    test_non_master_rebuild_drops_remote_cached_ownership();
    test_sampling_skips_local_index_reads();
    test_sampling_skips_unmarked_local_reads();
    test_sampling_keeps_hotset_hits_visible();
    test_hot_metadata_uses_occ_write_latch_and_versions();
    test_hot_metadata_tracks_valid_and_ownership_bits();
    test_local_metadata_clear_ownership_preserves_saved_bits();
    test_hot_entry_constructs_initialized_metadata_without_latch_updates();
    test_hot_metadata_exposes_standard_latch_and_row_lock_interfaces();
    test_abort_source_first_wins_and_bucket_helpers();
    test_commit_stops_on_any_existing_abort_source();
    test_shared_state_separates_sample_and_metadata_capacities();
    test_local_scan_routes_materialized_keys_through_hotset_read_path();
    test_hot_update_locks_at_commit_and_bumps_hot_tid();
    test_hot_read_waits_for_hot_row_lock_like_local_owned_read();
    test_hot_read_validation_requires_hot_ownership();
    test_local_index_read_skips_hot_validation();
    test_hot_update_uses_commit_tid_derived_from_hot_read_tid();
    test_local_scan_fallback_reuses_scan_metadata_without_index_search();
    test_remove_response_decrements_pending_response();
    test_read_request_with_write_lock_grants_exclusive_ownership();
    test_any_worker_in_group_handles_scan_request_and_responds_to_origin_worker();
    test_intermediate_invalidate_response_uses_payload_origin_without_transaction_sets();

    return 0;
}
