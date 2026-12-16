#pragma once

#include "common/CXLMemory.h"
#include "common/SpinLock.h"
#include "common/Time.h"
#include "common/parallel_hashmap/phmap.h"
#include "core/Partitioner.h"
#include "protocol/Gradus/GradusHotKey.h"
#include "protocol/Gradus/GradusHotSampling.h"
#include "protocol/Gradus/GradusHotSet.h"
#include "protocol/Gradus/GradusHelper.h"
#include "protocol/Gradus/GradusPromotionRuntime.h"

#include <glog/logging.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <string_view>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

namespace star {

class GradusHotRebuildThreadHandle {
  public:
    virtual ~GradusHotRebuildThreadHandle() = default;
    virtual void start() = 0;
    virtual void stop() = 0;
    virtual void join() = 0;
    virtual std::thread& native_thread() = 0;
};

template <class RebuildThread> class GradusHotRebuildThreadAdapter : public GradusHotRebuildThreadHandle {
  public:
    template <class... Args> explicit GradusHotRebuildThreadAdapter(Args&&... args) : thread(std::forward<Args>(args)...) {}

    void start() override { thread.start(); }
    void stop() override { thread.stop(); }
    void join() override { thread.join(); }
    std::thread& native_thread() override { return thread.native_thread(); }

  private:
    RebuildThread thread;
};

template <typename HotMetadata> class GradusHotSharedState {
  public:
    static constexpr std::size_t MAX_HOSTS = 64;
    static constexpr std::size_t SAMPLE_BUFFER_COUNT = 2;

    GradusHotSharedState(std::size_t host_num, std::size_t sample_capacity)
        : GradusHotSharedState(host_num, sample_capacity, sample_capacity) {}

    GradusHotSharedState(std::size_t host_num, std::size_t sample_capacity, std::size_t metadata_capacity)
        : host_num(host_num), sample_capacity(sample_capacity), metadata_capacity(metadata_capacity) {
        CHECK(host_num > 0 && host_num <= MAX_HOSTS);
        for (std::size_t i = 0; i < MAX_HOSTS; ++i) {
            for (std::size_t buffer_id = 0; buffer_id < SAMPLE_BUFFER_COUNT; ++buffer_id) {
                sample_offsets[i][buffer_id].store(0, std::memory_order_relaxed);
            }
            metadata_offsets[i].store(0, std::memory_order_relaxed);
            value_offset_offsets[i].store(0, std::memory_order_relaxed);
            sample_counts[i].store(0, std::memory_order_relaxed);
            published_sample_buffer_ids[i].store(0, std::memory_order_relaxed);
            sample_reuses[i].store(false, std::memory_order_relaxed);
            barrier_epochs[i].store(0, std::memory_order_relaxed);
        }
        for (std::size_t host = 0; host < host_num; ++host) {
            for (std::size_t buffer_id = 0; buffer_id < SAMPLE_BUFFER_COUNT; ++buffer_id) {
                auto* samples = CXLSWccAllocator<GradusHotSample>::allocate(sample_capacity).get();
                for (std::size_t i = 0; i < this->sample_capacity; ++i) {
                    new (&samples[i]) GradusHotSample();
                }
                set_sample_buffer(host, buffer_id, samples);
            }
            auto* metadata = CXLHWccAllocator<HotMetadata>::allocate(metadata_capacity).get();
            auto* value_offsets = CXLSWccAllocator<uint64_t>::allocate(metadata_capacity).get();
            for (std::size_t i = 0; i < metadata_capacity; ++i) {
                new (&metadata[i]) HotMetadata();
                value_offsets[i] = 0;
            }
            set_metadata_buffer(host, metadata);
            set_value_offset_buffer(host, value_offsets);
        }
        if (SwccRegion::wc) GradusHelper::sfence();
    }

    GradusHotSample* sample_buffer(std::size_t host_id, std::size_t buffer_id) const {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        auto offset = sample_offsets[host_id][buffer_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<GradusHotSample*>(cxl_offset_to_pointer(offset));
    }

    GradusHotSample* published_sample_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        GradusHelper::clflush(&published_sample_buffer_ids[host_id], sizeof(published_sample_buffer_ids[host_id]));
        const auto buffer_id = published_sample_buffer_ids[host_id].load(std::memory_order_acquire);
        return sample_buffer(host_id, buffer_id);
    }

    GradusHotSample* sample_buffer(std::size_t host_id) const { return published_sample_buffer(host_id); }

    HotMetadata* metadata_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = metadata_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<HotMetadata*>(cxl_offset_to_pointer(offset));
    }

    HotMetadata* metadata_slot(std::size_t host_id, std::size_t slot) const {
        CHECK(slot < metadata_capacity);
        return &metadata_buffer(host_id)[slot];
    }

    uint64_t* value_offset_buffer(std::size_t host_id) const {
        CHECK(host_id < host_num);
        auto offset = value_offset_offsets[host_id].load(std::memory_order_acquire);
        CHECK(offset != 0);
        return reinterpret_cast<uint64_t*>(cxl_offset_to_pointer(offset));
    }

    uint64_t* value_offset_slot(std::size_t host_id, std::size_t slot) const {
        CHECK(slot < metadata_capacity);
        return &value_offset_buffer(host_id)[slot];
    }

    void publish_hot_slot(std::size_t host_id, std::size_t slot, bool valid, uint16_t ownership,
                          uint64_t value_offset) {
        auto* metadata = metadata_slot(host_id, slot);
        *metadata = HotMetadata(valid, valid ? ownership : 0);
        // GradusHelper::clwb_no_fence(metadata, sizeof(*metadata));

        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        *value_offset_ptr = valid ? value_offset : 0;
        GradusHelper::clwb_no_fence(value_offset_ptr, sizeof(*value_offset_ptr));
    }

    uint64_t hot_value_offset(std::size_t host_id, std::size_t slot) const {
        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        GradusHelper::clflush(value_offset_ptr, sizeof(*value_offset_ptr));
        return *value_offset_ptr;
    }

    void clear_hot_value_offset(std::size_t host_id, std::size_t slot) {
        auto* value_offset_ptr = value_offset_slot(host_id, slot);
        *value_offset_ptr = 0;
        GradusHelper::clwb_no_fence(value_offset_ptr, sizeof(*value_offset_ptr));
    }

    void publish_sample_buffer(std::size_t host_id, std::size_t buffer_id, std::size_t count) {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        CHECK(count <= sample_capacity);
        auto* buffer = sample_buffer(host_id, buffer_id);
        GradusHelper::clwb_no_fence(buffer, sizeof(GradusHotSample) * count);
        published_sample_buffer_ids[host_id].store(static_cast<uint8_t>(buffer_id), std::memory_order_release);
        GradusHelper::clwb_no_fence(&published_sample_buffer_ids[host_id],
                                    sizeof(published_sample_buffer_ids[host_id]));
        sample_counts[host_id].store(count, std::memory_order_release);
        GradusHelper::clwb_no_fence(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        sample_reuses[host_id].store(false, std::memory_order_release);
        GradusHelper::clwb_no_fence(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
        GradusHelper::sfence();
    }

    void publish_sample_buffer(std::size_t host_id, std::size_t count) {
        CHECK(host_id < host_num);
        GradusHelper::clflush(&published_sample_buffer_ids[host_id], sizeof(published_sample_buffer_ids[host_id]));
        const auto buffer_id = published_sample_buffer_ids[host_id].load(std::memory_order_acquire);
        publish_sample_buffer(host_id, buffer_id, count);
    }

    bool publish_samples_or_reuse(std::size_t host_id, std::size_t buffer_id, GradusHotSet<HotMetadata>* hotset,
                                  const GradusHotSample* samples, std::size_t count, double reuse_difference_rate) {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        CHECK(count <= sample_capacity);
        if (SwccRegion::local_rebuild) {
            if (count) std::memcpy(sample_buffer(host_id, buffer_id), samples, count * sizeof(*samples));
            GradusHelper::sfence();
        } else {
            CHECK(samples == sample_buffer(host_id, buffer_id));
        }
        const bool can_reuse = samples_are_close_to_hotset(host_id, hotset, samples, count, reuse_difference_rate);
        publish_sample_buffer(host_id, buffer_id, count);
        if (can_reuse) {
            sample_reuses[host_id].store(true, std::memory_order_release);
            GradusHelper::clwb(&sample_reuses[host_id], sizeof(sample_reuses[host_id]));
        }
        return can_reuse;
    }

    std::size_t sample_count(std::size_t host_id) const {
        CHECK(host_id < host_num);
        GradusHelper::clflush(&sample_counts[host_id], sizeof(sample_counts[host_id]));
        return sample_counts[host_id].load(std::memory_order_acquire);
    }

    bool all_hosts_reused_samples() const {
        for (std::size_t host = 0; host < host_num; ++host) {
            GradusHelper::clflush(&sample_reuses[host], sizeof(sample_reuses[host]));
            if (!sample_reuses[host].load(std::memory_order_acquire)) {
                return false;
            }
        }
        return true;
    }

    template <typename Callback> void barrier(std::size_t host_id, uint64_t epoch, Callback&& while_waiting) {
        CHECK(host_id < host_num);
        barrier_epochs[host_id].store(epoch, std::memory_order_release);
        GradusHelper::clwb_no_fence(&barrier_epochs[host_id], sizeof(barrier_epochs[host_id]));
        GradusHelper::sfence();
        bool done = false;
        while (!done) {
            done = true;
            for (std::size_t i = 0; i < host_num; ++i) {
                GradusHelper::clflush(&barrier_epochs[i], sizeof(barrier_epochs[i]));
                if (barrier_epochs[i].load(std::memory_order_acquire) < epoch) {
                    done = false;
                    break;
                }
            }
            if (!done) {
                while_waiting();
            }
        }
        if (SwccRegion::wc) _mm_mfence();
        return;
    }

    std::size_t hosts() const { return host_num; }

    std::size_t sample_capacity_value() const { return sample_capacity; }

    std::size_t metadata_capacity_value() const { return metadata_capacity; }

  private:
    void set_sample_buffer(std::size_t host_id, std::size_t buffer_id, GradusHotSample* samples) {
        CHECK(host_id < host_num);
        CHECK(buffer_id < SAMPLE_BUFFER_COUNT);
        sample_offsets[host_id][buffer_id].store(cxl_pointer_to_offset(samples), std::memory_order_release);
    }

    void set_metadata_buffer(std::size_t host_id, HotMetadata* metadata) {
        CHECK(host_id < host_num);
        metadata_offsets[host_id].store(cxl_pointer_to_offset(metadata), std::memory_order_release);
    }

    void set_value_offset_buffer(std::size_t host_id, uint64_t* value_offsets) {
        CHECK(host_id < host_num);
        value_offset_offsets[host_id].store(cxl_pointer_to_offset(value_offsets), std::memory_order_release);
    }

    bool samples_are_close_to_hotset(std::size_t host_id, GradusHotSet<HotMetadata>* hotset,
                                     const GradusHotSample* samples, std::size_t count,
                                     double reuse_difference_rate) const {
        CHECK(host_id < host_num);
        const auto sample_count = std::min(count, sample_capacity);
        const auto required_hit_rate = 1 - reuse_difference_rate;
        if (reuse_difference_rate <= 0 || hotset == nullptr) {
            LOG(INFO) << "Gradus hotset reuse check: host=" << host_id << ", hotset_size="
                      << (hotset == nullptr ? 0 : hotset->size()) << ", sample_count=" << sample_count
                      << ", hotset_hits=0, sample_hit_rate=0, required_hit_rate=" << required_hit_rate
                      << ", reuse_difference_rate=" << reuse_difference_rate << ", can_reuse=0";
            return false;
        }

        if (sample_count == 0) {
            LOG(INFO) << "Gradus hotset reuse check: host=" << host_id << ", hotset_size=" << hotset->size()
                      << ", sample_count=0, hotset_hits=0, sample_hit_rate=1, required_hit_rate=" << required_hit_rate
                      << ", reuse_difference_rate=" << reuse_difference_rate << ", can_reuse=1";
            return true;
        }

        std::size_t hotset_hits = 0;
        for (std::size_t i = 0; i < sample_count; ++i) {
            if (hotset->find(samples[i].key) != nullptr) {
                ++hotset_hits;
            }
        }

        const auto sample_hit_rate = static_cast<double>(hotset_hits) / static_cast<double>(sample_count);
        const bool can_reuse = sample_hit_rate >= required_hit_rate;
        LOG(INFO) << "Gradus hotset reuse check: host=" << host_id << ", hotset_size=" << hotset->size()
                  << ", sample_count=" << sample_count << ", hotset_hits=" << hotset_hits
                  << ", sample_hit_rate=" << sample_hit_rate << ", required_hit_rate=" << required_hit_rate
                  << ", reuse_difference_rate=" << reuse_difference_rate << ", can_reuse=" << can_reuse;
        return can_reuse;
    }

    const std::size_t host_num;
    const std::size_t sample_capacity;
    const std::size_t metadata_capacity;
    std::atomic<uint64_t> sample_offsets[MAX_HOSTS][SAMPLE_BUFFER_COUNT];
    std::atomic<uint64_t> metadata_offsets[MAX_HOSTS];
    std::atomic<uint64_t> value_offset_offsets[MAX_HOSTS];
    std::atomic<uint64_t> sample_counts[MAX_HOSTS];
    std::atomic<uint8_t> published_sample_buffer_ids[MAX_HOSTS];
    std::atomic<bool> sample_reuses[MAX_HOSTS];
    std::atomic<uint64_t> barrier_epochs[MAX_HOSTS];
};

template <typename HotMetadata, typename MetadataLocal, typename MetadataRemote> class GradusHotRuntime {
  public:
    GradusHotRuntime(std::size_t worker_num, std::size_t sample_capacity, std::size_t sketch_width,
                     std::size_t sketch_depth, std::size_t sample_ring_capacity,
                     GradusHotSharedState<HotMetadata>* gradus_hot_shared_state, std::size_t host_id)
        : worker_num(worker_num), last_rebuild_time(std::chrono::steady_clock::now()),
          gradus_hot_shared_state(gradus_hot_shared_state) {
        CHECK(worker_num <= MAX_WORKERS);
        for (std::size_t buffer_id = 0; buffer_id < GradusHotSharedState<HotMetadata>::SAMPLE_BUFFER_COUNT; ++buffer_id) {
            auto* buffer = sample_buffer_for(gradus_hot_shared_state, host_id, buffer_id);
            if (SwccRegion::local_rebuild) {
                local_samples[buffer_id].resize(sample_capacity);
                buffer = local_samples[buffer_id].data();
            }
            samplers[buffer_id] =
                std::make_unique<GradusHotSampler>(buffer,
                                                   sample_capacity, sketch_width, sketch_depth);
        }
        sample_rings.reserve(worker_num);
        for (std::size_t i = 0; i < worker_num; ++i) {
            sample_rings.emplace_back(std::make_unique<GradusHotSampleRingBuffer>(sample_ring_capacity));
        }
    }

    void enqueue_sample(std::size_t worker_id, const GradusHotKey& key, uint64_t partition_id) {
        CHECK(worker_id < sample_rings.size());
        sample_rings[worker_id]->push(key, partition_id);
    }

    template <typename ContextType, typename DatabaseType, typename PartitionerType>
    void maybe_rebuild_hotset(const ContextType& context, const DatabaseType& db, const PartitionerType& partitioner) {
        if (gradus_hot_shared_state == nullptr || context.gradus_hotset_window_ms == 0
            || context.gradus_hotset_size == 0) {
            return;
        }
        drain_worker_sample_buffers_bounded(kNormalDrainBudget);

        const auto now = std::chrono::steady_clock::now();
        if (last_rebuild_time.time_since_epoch().count() != 0
            && std::chrono::duration_cast<std::chrono::milliseconds>(now - last_rebuild_time).count()
                   < static_cast<int64_t>(context.gradus_hotset_window_ms)) {
            return;
        }
        auto* shared_state = gradus_hot_shared_state;

        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });

        GradusHotSet<HotMetadata>* old_hotset = current_hotset.load(std::memory_order_acquire);
        const auto old_hotset_size_before_rebuild = old_hotset == nullptr ? 0 : old_hotset->size();

        publish_active_sampler_or_reuse_and_rotate(context, *shared_state, old_hotset);
        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });
        if (shared_state->all_hosts_reused_samples()) {
            const auto reused_hotset_size = old_hotset == nullptr ? 0 : old_hotset->size();
            const auto configured_capacity = context.gradus_hotset_size;
            const auto effective_capacity =
                std::min(configured_capacity, shared_state->hosts() * shared_state->metadata_capacity_value());
            const auto fill_rate = configured_capacity == 0
                                       ? 0.0
                                       : static_cast<double>(reused_hotset_size) / static_cast<double>(configured_capacity);
            const auto effective_fill_rate = effective_capacity == 0
                                                 ? 0.0
                                                 : static_cast<double>(reused_hotset_size)
                                                       / static_cast<double>(effective_capacity);
            int64_t reuse_elapsed_ms = -1;
            if constexpr (requires { context.benchmark_elapsed_ms(); }) {
                reuse_elapsed_ms = context.benchmark_elapsed_ms();
            }
            const auto reuse_count = reuse_count_since_start.fetch_add(1, std::memory_order_relaxed) + 1;
            LOG(INFO) << "Gradus hotset reuse: reuse=" << reuse_count
                      << ", reuse_elapsed_ms=" << reuse_elapsed_ms
                      << ", sample_count=" << shared_state->sample_count(context.coordinator_id)
                      << ", hotset_size=" << reused_hotset_size << ", configured_capacity=" << configured_capacity
                      << ", effective_capacity=" << effective_capacity << ", fill_rate=" << fill_rate
                      << ", effective_fill_rate=" << effective_fill_rate;
            last_rebuild_time = std::chrono::steady_clock::now();
            return;
        }

        int64_t rebuild_start_elapsed_ms = -1;
        if constexpr (requires { context.benchmark_elapsed_ms(); }) {
            rebuild_start_elapsed_ms = context.benchmark_elapsed_ms();
        }
        auto pause_start = std::chrono::steady_clock::time_point{};
        if (!context.gradus_hotset_precompute_before_pause) {
            pause_start = std::chrono::steady_clock::now();
            block_local_workers();
        }
        auto plan = choose_rebuild_plan(context, *shared_state, partitioner);
        const bool insert_only = can_insert_only(context, *shared_state, old_hotset, plan);
        GradusHotSet<HotMetadata>* target_hotset = nullptr;
        if (SwccRegion::local_rebuild) {
            // No reads of live row pointers, replicas or B-tree entries before quiescence.
            const auto& kept = insert_only ? cached_hot_candidates : plan.retained;
            target_hotset = prepare_local_hotset(context, *shared_state, kept, plan.inserted);
            if (context.gradus_hotset_precompute_before_pause) {
                pause_start = std::chrono::steady_clock::now();
                block_local_workers();
            }
            shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });
            if (!insert_only) release_local_removed_slots(context, db, *shared_state, old_hotset, plan);
            for (const auto& candidate : kept) {
                auto* previous = old_hotset->find(candidate.key);
                auto* next = target_hotset->find(candidate.key);
                CHECK(previous && next && previous->metadata == next->metadata);
                next->value = previous->value;
                next->local_value = std::exchange(previous->local_value, nullptr);
            }
        } else {
            prepare_primary_inserted_candidates(context, db, plan.inserted);
            if (!insert_only) {
                release_local_removed_slots(context, db, *shared_state, old_hotset, plan);
                shared_state->barrier(context.coordinator_id, next_rebuild_epoch(),
                                      [this] { drain_samples_while_waiting(); });
            }
            assign_slots(*shared_state, old_hotset, plan, insert_only);

            if (insert_only) {
                CHECK(old_hotset != nullptr);
                target_hotset = old_hotset;
            } else {
                target_hotset = build_replacement_hotset_with_retained(context, old_hotset, plan.retained);
            }
            for (const auto& candidate : plan.inserted) {
                auto* metadata = shared_state->metadata_slot(candidate.owner, candidate.slot);
                if (target_hotset->find(candidate.key) == nullptr) {
                    CHECK(target_hotset->insert(candidate.key, GradusHotEntry<HotMetadata>(metadata, nullptr)));
                }
            }

            if (context.gradus_hotset_precompute_before_pause) {
                pause_start = std::chrono::steady_clock::now();
                block_local_workers();
            }
            shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });
        }

        initialize_inserted_hot_slots(context, db, *shared_state, plan.inserted);
        shared_state->barrier(context.coordinator_id, next_rebuild_epoch(), [this] { drain_samples_while_waiting(); });

        finalize_preinserted_candidates(*shared_state, target_hotset, plan.inserted);
        const auto old_hotset_size = old_hotset_size_before_rebuild;
        const auto new_hotset_size = target_hotset->size();
        const auto overlap_count = old_hotset == nullptr ? 0 : (insert_only ? old_hotset_size : plan.retained.size());
        publish_rebuild_result(old_hotset, target_hotset, std::move(plan), insert_only);
        const auto pause_us = std::chrono::duration_cast<std::chrono::microseconds>(
                                  std::chrono::steady_clock::now() - pause_start)
                                  .count();
        const auto overlap_old_ratio = old_hotset_size == 0
                                           ? 0.0
                                           : static_cast<double>(overlap_count) / static_cast<double>(old_hotset_size);
        const auto overlap_new_ratio = new_hotset_size == 0
                                           ? 0.0
                                           : static_cast<double>(overlap_count) / static_cast<double>(new_hotset_size);
        const auto union_size = old_hotset_size + new_hotset_size - overlap_count;
        const auto overlap_jaccard = union_size == 0 ? 0.0 : static_cast<double>(overlap_count) / union_size;
        const auto configured_capacity = context.gradus_hotset_size;
        const auto effective_capacity =
            std::min(configured_capacity, shared_state->hosts() * shared_state->metadata_capacity_value());
        const auto fill_rate = configured_capacity == 0
                                   ? 0.0
                                   : static_cast<double>(new_hotset_size) / static_cast<double>(configured_capacity);
        const auto effective_fill_rate = effective_capacity == 0
                                             ? 0.0
                                             : static_cast<double>(new_hotset_size)
                                                   / static_cast<double>(effective_capacity);
        total_pause_us.fetch_add(static_cast<uint64_t>(pause_us), std::memory_order_relaxed);
        const auto rebuild_count = pause_count.fetch_add(1, std::memory_order_relaxed) + 1;
        LOG(INFO) << "Gradus hotset switch: rebuild=" << rebuild_count
                  << ", rebuild_start_elapsed_ms=" << rebuild_start_elapsed_ms << ", pause_us=" << pause_us
                  << ", old_size=" << old_hotset_size << ", new_size=" << new_hotset_size
                  << ", overlap_count=" << overlap_count << ", overlap_old_ratio=" << overlap_old_ratio
                  << ", overlap_new_ratio=" << overlap_new_ratio << ", overlap_jaccard=" << overlap_jaccard
                  << ", configured_capacity=" << configured_capacity << ", effective_capacity=" << effective_capacity
                  << ", fill_rate=" << fill_rate << ", effective_fill_rate=" << effective_fill_rate;
        last_rebuild_time = std::chrono::steady_clock::now();
        return;
    }

    template <typename WaitCallback> void wait_if_rebuilding(std::size_t worker_id, WaitCallback&& while_waiting) {
        CHECK(worker_id < MAX_WORKERS);
        if (!blocking.load(std::memory_order_acquire)) {
            return;
        }

        blocked_workers.fetch_add(1, std::memory_order_acq_rel);

        while (blocking.load(std::memory_order_acquire)) {
            while_waiting();
        }
    }

    GradusHotSet<HotMetadata>* hotset() const { return current_hotset.load(std::memory_order_acquire); }

    uint64_t total_pause_time_us() const { return total_pause_us.load(std::memory_order_relaxed); }
    uint64_t pause_rebuild_count() const { return pause_count.load(std::memory_order_relaxed); }

    void shutdown_rebuild_thread(std::size_t coordinator_id) {
        if (gradus_hot_shared_state == nullptr) {
            return;
        }
        gradus_hot_shared_state->barrier(coordinator_id, std::numeric_limits<uint64_t>::max(),
                                         [] { __builtin_ia32_pause(); });
    }

  private:
    static constexpr std::size_t MAX_WORKERS = 256;
    static constexpr std::size_t kNormalDrainBudget = 10240;
    static constexpr std::size_t kBarrierDrainBudget = 1024;

    struct RebuildPlan {
        std::vector<GradusHotCandidate> retained;
        std::vector<GradusHotCandidate> inserted;
        std::vector<GradusHotCandidate> removed;
    };

    struct HotSlotSnapshot {
        std::size_t owner;
        std::size_t slot;
        bool valid;
        uint16_t ownership;
        uint64_t value_offset;
    };

    using SampleScoreMap = std::unordered_map<GradusHotKey, std::pair<uint64_t, uint64_t>, GradusHotKeyHash>;

    GradusHotSampler& active_sampler() {
        CHECK(active_sampler_id < samplers.size());
        CHECK(samplers[active_sampler_id] != nullptr);
        return *samplers[active_sampler_id];
    }

    const GradusHotSampler& active_sampler() const {
        CHECK(active_sampler_id < samplers.size());
        CHECK(samplers[active_sampler_id] != nullptr);
        return *samplers[active_sampler_id];
    }

    void record_sample(const GradusHotKey& key, uint64_t partition_id) {
        active_sampler().record_sample(key, partition_id);
    }

    std::size_t drain_worker_sample_buffers_bounded(std::size_t max_items) {
        std::size_t drained = 0;
        for (auto& ring : sample_rings) {
            if (drained >= max_items) {
                break;
            }
            drained += ring->drain_bounded(max_items - drained, [this](const GradusHotSampleCandidate& sample) {
                this->record_sample(sample.key, sample.partition_id);
            });
        }
        return drained;
    }

    void drain_samples_while_waiting() {
        drain_worker_sample_buffers_bounded(kBarrierDrainBudget);
        __builtin_ia32_pause();
    }

    uint64_t next_rebuild_epoch() { return current_epoch.fetch_add(1, std::memory_order_acq_rel) + 1; }

    template <typename ContextType>
    void publish_active_sampler_or_reuse_and_rotate(const ContextType& context,
                                                    GradusHotSharedState<HotMetadata>& shared_state,
                                                    GradusHotSet<HotMetadata>* old_hotset) {
        const auto published_sampler_id = active_sampler_id;
        auto& published_sampler = active_sampler();
        shared_state.publish_samples_or_reuse(context.coordinator_id, published_sampler_id, old_hotset,
                                              published_sampler.samples(), published_sampler.size(),
                                              context.gradus_hotset_reuse_difference_rate);
        active_sampler_id = (active_sampler_id + 1) % GradusHotSharedState<HotMetadata>::SAMPLE_BUFFER_COUNT;
        active_sampler().clear();
    }

    SampleScoreMap collect_and_merge_published_samples(const GradusHotSharedState<HotMetadata>& shared_state) const {
        std::vector<GradusHotSample> scratch;
        SampleScoreMap key_partitions;
        key_partitions.reserve(shared_state.hosts() * shared_state.sample_capacity_value());

        for (std::size_t host = 0; host < shared_state.hosts(); ++host) {
            const GradusHotSample* buffer = shared_state.published_sample_buffer(host);
            const auto count = std::min(shared_state.sample_count(host), shared_state.sample_capacity_value());
            if (SwccRegion::local_rebuild && count) {
                scratch.resize(count);
                std::memcpy(scratch.data(), buffer, count * sizeof(*buffer));
                buffer = scratch.data();
            }
            for (std::size_t i = 0; i < count; ++i) {
                const auto& sample = buffer[i];
                auto [it, inserted] = key_partitions.try_emplace(sample.key, std::make_pair(sample.partition_id, 0));
                CHECK(inserted || it->second.first == sample.partition_id);
                it->second.second += sample.counter;
            }
        }

        return key_partitions;
    }

    static bool candidate_key_less(const GradusHotCandidate& lhs, const GradusHotCandidate& rhs) {
        return lhs.key < rhs.key;
    }

    static void sort_candidates_by_key(std::vector<GradusHotCandidate>& candidates) {
        std::sort(candidates.begin(), candidates.end(), candidate_key_less);
    }

    static std::vector<GradusHotCandidate> merge_candidates_by_key(const std::vector<GradusHotCandidate>& lhs,
                                                                   const std::vector<GradusHotCandidate>& rhs) {
        DCHECK(std::is_sorted(lhs.begin(), lhs.end(), candidate_key_less));
        DCHECK(std::is_sorted(rhs.begin(), rhs.end(), candidate_key_less));

        std::vector<GradusHotCandidate> candidates;
        candidates.reserve(lhs.size() + rhs.size());

        std::size_t lhs_pos = 0;
        std::size_t rhs_pos = 0;
        while (lhs_pos < lhs.size() || rhs_pos < rhs.size()) {
            if (rhs_pos == rhs.size()) {
                candidates.push_back(lhs[lhs_pos++]);
                continue;
            }
            if (lhs_pos == lhs.size()) {
                candidates.push_back(rhs[rhs_pos++]);
                continue;
            }

            if (candidate_key_less(lhs[lhs_pos], rhs[rhs_pos])) {
                candidates.push_back(lhs[lhs_pos++]);
            } else {
                candidates.push_back(rhs[rhs_pos++]);
            }
        }

        return candidates;
    }

    template <typename ContextType, typename PartitionerType>
    std::vector<GradusHotCandidate> build_sorted_sampled_candidates(const ContextType& context,
                                                                    const GradusHotSharedState<HotMetadata>& shared_state,
                                                                    const PartitionerType& partitioner,
                                                                    const SampleScoreMap& key_partitions) const {
        const auto hotset_capacity =
            std::min(context.gradus_hotset_size, shared_state.hosts() * shared_state.metadata_capacity_value());

        std::vector<GradusHotCandidate> sampled_candidates;
        sampled_candidates.reserve(key_partitions.size());
        for (const auto& [key, partition_info] : key_partitions) {
            const auto owner = partitioner.master_coordinator(partition_info.first);
            CHECK(owner < shared_state.hosts());
            sampled_candidates.push_back(GradusHotCandidate{key, partition_info.first, partition_info.second, owner,
                                                            GradusHotCandidate::UNASSIGNED_SLOT});
        }

        std::sort(sampled_candidates.begin(), sampled_candidates.end(), [](const auto& lhs, const auto& rhs) {
            if (lhs.score != rhs.score) {
                return lhs.score > rhs.score;
            }
            return lhs.key < rhs.key;
        });
        std::array<std::size_t, GradusHotSharedState<HotMetadata>::MAX_HOSTS> accepted_by_owner{};
        std::size_t accepted_count = 0;
        for (std::size_t i = 0; i < sampled_candidates.size() && accepted_count < hotset_capacity; ++i) {
            auto& candidate = sampled_candidates[i];
            if (accepted_by_owner[candidate.owner] >= shared_state.metadata_capacity_value()) {
                continue;
            }
            ++accepted_by_owner[candidate.owner];
            if (accepted_count != i) {
                sampled_candidates[accepted_count] = std::move(candidate);
            }
            ++accepted_count;
        }
        sampled_candidates.resize(accepted_count);
        sort_candidates_by_key(sampled_candidates);
        return sampled_candidates;
    }

    RebuildPlan build_rebuild_plan_from_sampled(const std::vector<GradusHotCandidate>& sampled_candidates,
                                                const GradusHotSharedState<HotMetadata>& shared_state) const {
        DCHECK(std::is_sorted(sampled_candidates.begin(), sampled_candidates.end(), candidate_key_less));
        DCHECK(std::is_sorted(cached_hot_candidates.begin(), cached_hot_candidates.end(), candidate_key_less));
        for (const auto& candidate : cached_hot_candidates) {
            DCHECK(candidate.owner < shared_state.hosts());
            DCHECK(candidate.slot < shared_state.metadata_capacity_value());
        }

        RebuildPlan plan;
        plan.retained.reserve(sampled_candidates.size());
        plan.inserted.reserve(sampled_candidates.size());
        plan.removed.reserve(cached_hot_candidates.size());

        std::size_t sampled_pos = 0;
        std::size_t cached_pos = 0;
        while (sampled_pos < sampled_candidates.size() || cached_pos < cached_hot_candidates.size()) {
            if (cached_pos == cached_hot_candidates.size()) {
                plan.inserted.push_back(sampled_candidates[sampled_pos++]);
                continue;
            }
            if (sampled_pos == sampled_candidates.size()) {
                plan.removed.push_back(cached_hot_candidates[cached_pos++]);
                continue;
            }

            const auto& sampled_candidate = sampled_candidates[sampled_pos];
            const auto& cached_candidate = cached_hot_candidates[cached_pos];
            if (sampled_candidate.key < cached_candidate.key) {
                plan.inserted.push_back(sampled_candidate);
                ++sampled_pos;
            } else if (cached_candidate.key < sampled_candidate.key) {
                plan.removed.push_back(cached_candidate);
                ++cached_pos;
            } else {
                auto retained_candidate = cached_candidate;
                CHECK(retained_candidate.owner == sampled_candidate.owner);
                retained_candidate.partition_id = sampled_candidate.partition_id;
                retained_candidate.score = sampled_candidate.score;
                plan.retained.push_back(retained_candidate);
                ++sampled_pos;
                ++cached_pos;
            }
        }
        return plan;
    }

    template <typename ContextType, typename PartitionerType>
    RebuildPlan choose_rebuild_plan(const ContextType& context, const GradusHotSharedState<HotMetadata>& shared_state,
                                    const PartitionerType& partitioner) {
        auto key_partitions = collect_and_merge_published_samples(shared_state);
        auto sampled_candidates = build_sorted_sampled_candidates(context, shared_state, partitioner, key_partitions);
        return build_rebuild_plan_from_sampled(sampled_candidates, shared_state);
    }

    template <typename ContextType>
    bool can_insert_only(const ContextType& context, const GradusHotSharedState<HotMetadata>& shared_state, GradusHotSet<HotMetadata>* old_hotset,
                         const RebuildPlan& plan) const {
        if (old_hotset == nullptr) {
            return false;
        }

        const auto hotset_capacity =
            std::min(context.gradus_hotset_size, shared_state.hosts() * shared_state.metadata_capacity_value());
        const auto union_size = plan.retained.size() + plan.inserted.size() + plan.removed.size();
        if (union_size >= hotset_capacity) {
            return false;
        }

        std::array<std::size_t, GradusHotSharedState<HotMetadata>::MAX_HOSTS> next_slot_by_owner{};
        for (const auto& candidate : cached_hot_candidates) {
            next_slot_by_owner[candidate.owner] = std::max(next_slot_by_owner[candidate.owner], candidate.slot + 1);
        }

        for (std::size_t owner = 0; owner < shared_state.hosts(); ++owner) {
            std::size_t inserted_count = 0;
            for (const auto& candidate : plan.inserted) {
                if (candidate.owner == owner) {
                    ++inserted_count;
                }
            }
            if (next_slot_by_owner[owner] + inserted_count > shared_state.metadata_capacity_value()) {
                return false;
            }
        }

        return true;
    }

    // Every host has the same sorted plan. Only retained slots are occupied,
    // so assigning free slots needs no shared offset scans or worker pause.
    template <typename ContextType>
    GradusHotSet<HotMetadata>* prepare_local_hotset(const ContextType& context,
                                                   const GradusHotSharedState<HotMetadata>& shared,
                                                   const std::vector<GradusHotCandidate>& kept,
                                                   std::vector<GradusHotCandidate>& inserted) const {
        auto* target = GradusHotSet<HotMetadata>::create(context.gradus_hotset_size);
        const auto capacity = shared.metadata_capacity_value();
        std::vector<uint8_t> occupied(shared.hosts() * capacity);
        std::vector<size_t> cursor(shared.hosts());
        auto add = [&](const GradusHotCandidate& c) {
            CHECK(target->insert(c.key, GradusHotEntry<HotMetadata>(shared.metadata_slot(c.owner, c.slot), nullptr)));
        };
        for (const auto& c : kept) {
            occupied[c.owner * capacity + c.slot] = 1;
            add(c);
        }
        for (auto& c : inserted) {
            auto& slot = cursor[c.owner];
            while (slot < capacity && occupied[c.owner * capacity + slot]) ++slot;
            CHECK_LT(slot, capacity);
            c.slot = slot++;
            add(c);
        }
        return target;
    }

    void assign_slots(const GradusHotSharedState<HotMetadata>& shared_state, GradusHotSet<HotMetadata>* old_hotset, RebuildPlan& plan,
                      bool insert_only) const {
        if (insert_only) {
            CHECK(old_hotset != nullptr);
            std::array<std::size_t, GradusHotSharedState<HotMetadata>::MAX_HOSTS> next_slot_by_owner{};
            for (const auto& candidate : cached_hot_candidates) {
                CHECK(candidate.owner < shared_state.hosts());
                CHECK(candidate.slot < shared_state.metadata_capacity_value());
                next_slot_by_owner[candidate.owner] =
                    std::max(next_slot_by_owner[candidate.owner], candidate.slot + 1);
            }
            for (auto& candidate : plan.inserted) {
                CHECK(candidate.slot == GradusHotCandidate::UNASSIGNED_SLOT);
                candidate.slot = next_slot_by_owner[candidate.owner]++;
                CHECK(candidate.slot < shared_state.metadata_capacity_value());
            }
            return;
        }

        std::array<std::size_t, GradusHotSharedState<HotMetadata>::MAX_HOSTS> inserted_count_by_owner{};
        for (const auto& candidate : plan.inserted) {
            CHECK(candidate.owner < shared_state.hosts());
            ++inserted_count_by_owner[candidate.owner];
        }
        for (std::size_t owner = 0; owner < shared_state.hosts(); ++owner) {
            CHECK(inserted_count_by_owner[owner] <= count_free_slots_for_owner(shared_state, owner));
        }

        std::array<std::size_t, GradusHotSharedState<HotMetadata>::MAX_HOSTS> start_slot_by_owner{};
        std::array<std::size_t, GradusHotSharedState<HotMetadata>::MAX_HOSTS> current_slot_by_owner{};

        auto allocate_free_slot = [&](std::size_t owner) {
            CHECK(owner < shared_state.hosts());
            CHECK(shared_state.metadata_capacity_value() > 0);
            const auto start_slot = start_slot_by_owner[owner];
            auto& current_slot = current_slot_by_owner[owner];
            do {
                const auto slot = current_slot;
                current_slot = (current_slot + 1) % shared_state.metadata_capacity_value();
                if (shared_state.hot_value_offset(owner, slot) == 0) {
                    return slot;
                }
            } while (current_slot != start_slot);

            CHECK(false) << "no free Gradus hot slot for owner " << owner;
            return GradusHotCandidate::UNASSIGNED_SLOT;
        };

        for (auto& candidate : plan.inserted) {
            CHECK(candidate.slot == GradusHotCandidate::UNASSIGNED_SLOT);
            candidate.slot = allocate_free_slot(candidate.owner);
            CHECK(candidate.slot < shared_state.metadata_capacity_value());
        }
    }

    template <typename ContextType, typename DatabaseType>
    void release_local_removed_slots(const ContextType& context, const DatabaseType& db,
                                     GradusHotSharedState<HotMetadata>& shared_state,
                                     GradusHotSet<HotMetadata>* old_hotset, const RebuildPlan& plan) const {
        for (const auto& candidate : plan.removed) {
            if (old_hotset != nullptr) {
                auto* old_entry = old_hotset->find(candidate.key);
                if (old_entry != nullptr) {
                    auto* table = db.find_table(candidate.key.table_id, candidate.partition_id);
                    CHECK(table != nullptr);
                    gradus_demote_hot_local_value<MetadataLocal>(context, *old_entry, table->value_size());
                }
            }
            CHECK(candidate.owner < shared_state.hosts());
            CHECK(candidate.slot < shared_state.metadata_capacity_value());
            if (candidate.owner == context.coordinator_id) {
                shared_state.clear_hot_value_offset(candidate.owner, candidate.slot);
            }
        }
        GradusHelper::sfence();
    }

    std::size_t count_free_slots_for_owner(const GradusHotSharedState<HotMetadata>& shared_state, std::size_t owner) const {
        CHECK(owner < shared_state.hosts());
        std::size_t free_slots = 0;
        for (std::size_t slot = 0; slot < shared_state.metadata_capacity_value(); ++slot) {
            if (shared_state.hot_value_offset(owner, slot) == 0) {
                ++free_slots;
            }
        }
        return free_slots;
    }

    template <typename ContextType>
    GradusHotSet<HotMetadata>* build_replacement_hotset_with_retained(const ContextType& context, GradusHotSet<HotMetadata>* old_hotset,
                                                         const std::vector<GradusHotCandidate>& retained) const {
        auto* new_hotset = GradusHotSet<HotMetadata>::create(context.gradus_hotset_size);
        for (const auto& candidate : retained) {
            if (!insert_retained_entry(new_hotset, old_hotset, candidate)) {
                GradusHotSet<HotMetadata>::destroy(new_hotset);
                CHECK(false) << "failed to insert retained hot candidate";
            }
        }
        return new_hotset;
    }

    bool insert_retained_entry(GradusHotSet<HotMetadata>* new_hotset, GradusHotSet<HotMetadata>* old_hotset,
                               const GradusHotCandidate& candidate) const {
        CHECK(new_hotset != nullptr);
        CHECK(old_hotset != nullptr);
        auto* old_entry = old_hotset->find(candidate.key);
        CHECK(old_entry != nullptr);
        if (!new_hotset->insert(candidate.key, *old_entry)) {
            return false;
        }
        auto* new_entry = new_hotset->find(candidate.key);
        CHECK(new_entry != nullptr);
        new_entry->local_value = old_entry->local_value;
        old_entry->local_value = nullptr;
        return true;
    }

    void block_local_workers() {
        blocked_workers.store(0, std::memory_order_release);
        blocking.store(true, std::memory_order_release);
        while (blocked_workers.load(std::memory_order_acquire) < worker_num) {
            drain_samples_while_waiting();
        }
    }

    template <typename ContextType, typename DatabaseType>
    void prepare_primary_inserted_candidates(const ContextType& context, const DatabaseType& db,
                                             std::vector<GradusHotCandidate>& inserted) {
        for (auto& candidate : inserted) {
            if (candidate.owner != context.coordinator_id) continue;
            auto* table = db.find_table(candidate.key.table_id, candidate.partition_id);
            CHECK(table != nullptr);
            auto [meta, data] = table->search(candidate.key.key_buffer.data());
            candidate.table_metadata = meta;
            candidate.table_value = data;
        }
    }

    template <typename ContextType, typename DatabaseType>
    HotSlotSnapshot make_inserted_hot_slot_snapshot_from_owner(const ContextType& context, const DatabaseType& db,
                                                               const GradusHotCandidate& candidate) {
        CHECK(candidate.owner == context.coordinator_id);

        bool valid = false;
        uint16_t ownership = 0;
        uint64_t value_offset = 0;

        auto* table = db.find_table(candidate.key.table_id, candidate.partition_id);
        CHECK(table != nullptr);
        auto* meta = candidate.table_metadata;
        auto* data = candidate.table_value;
        if (meta == nullptr || data == nullptr) {
            auto result = table->search(candidate.key.key_buffer.data());
            meta = std::get<0>(result);
            data = std::get<1>(result);
        }
        if (meta == nullptr || data == nullptr) {
            return HotSlotSnapshot{candidate.owner, candidate.slot, false, 0, 0};
        }

        auto& lmeta = *static_cast<MetadataLocal*>(meta);
        std::unique_lock lg(lmeta);
        if (!lmeta.is_valid()) {
            return HotSlotSnapshot{candidate.owner, candidate.slot, false, 0, 0};
        }
        valid = true;
        gradus_demote_for_publication(context, lmeta);
        value_offset = cxl_pointer_to_offset(data);
        GradusHelper::clwb(data, table->value_size());
        ownership = lmeta.get_ownership();
        lmeta.set_shared();
        lmeta.clear_ownership();
        return HotSlotSnapshot{candidate.owner, candidate.slot, valid, ownership, value_offset};
    }

    template <typename DatabaseType>
    void release_remote_cached_ownership(const DatabaseType& db, const GradusHotKey& key, uint64_t partition_id) {
        auto* table = db.find_table(key.table_id, partition_id);
        CHECK(table != nullptr);
        auto [meta, data] = table->search(key.key_buffer.data());
        if (meta == nullptr) {
            return;
        }

        auto& rmeta = *static_cast<MetadataRemote*>(meta);
        std::unique_lock latch(rmeta);
        if (!rmeta.is_valid()) {
            return;
        }

        const auto ownership = rmeta.get_ownership();
        if (ownership >= MetadataRemote::Ownership::SHARED) {
            if (data != nullptr) {
                GradusHelper::clwb(data, table->value_size());
            }
            rmeta.set_ownership(MetadataRemote::Ownership::NONE);
        }
    }

    template <typename ContextType, typename DatabaseType>
    void initialize_inserted_hot_slots(const ContextType& context, const DatabaseType& db,
                                       GradusHotSharedState<HotMetadata>& shared_state,
                                       const std::vector<GradusHotCandidate>& inserted) {
        std::vector<HotSlotSnapshot> owned_slot_snapshots;
        owned_slot_snapshots.reserve(inserted.size());

        for (const auto& candidate : inserted) {
            if (candidate.owner == context.coordinator_id) {
                owned_slot_snapshots.push_back(make_inserted_hot_slot_snapshot_from_owner(context, db, candidate));
            } else {
                release_remote_cached_ownership(db, candidate.key, candidate.partition_id);
            }
        }

        for (const auto& slot : owned_slot_snapshots) {
            shared_state.publish_hot_slot(slot.owner, slot.slot, slot.valid, slot.ownership, slot.value_offset);
        }
        GradusHelper::sfence();
    }

    void finalize_preinserted_candidates(GradusHotSharedState<HotMetadata>& shared_state, GradusHotSet<HotMetadata>* hotset,
                                         std::vector<GradusHotCandidate>& inserted) const {
        std::vector<uint64_t> offsets;
        const auto capacity = shared_state.metadata_capacity_value();
        if (SwccRegion::local_rebuild && !inserted.empty()) {
            offsets.resize(shared_state.hosts() * capacity);
            for (size_t owner = 0; owner < shared_state.hosts(); ++owner) {
                std::memcpy(offsets.data() + owner * capacity, shared_state.value_offset_buffer(owner),
                            capacity * sizeof(uint64_t));
            }
        }
        std::size_t initialized_count = 0;
        for (auto& candidate : inserted) {
            auto* entry = hotset->find(candidate.key);
            auto* metadata = shared_state.metadata_slot(candidate.owner, candidate.slot);
            if (metadata->is_valid()) {
                CHECK(entry != nullptr);
                auto offset = offsets.empty() ? shared_state.hot_value_offset(candidate.owner, candidate.slot)
                                              : offsets[candidate.owner * capacity + candidate.slot];
                CHECK_NE(offset, 0u);
                entry->value = cxl_offset_to_pointer(offset);
                inserted[initialized_count++] = candidate;
            } else if (entry != nullptr) {
                hotset->erase(candidate.key);
            }
        }
        inserted.resize(initialized_count);
    }

    std::vector<GradusHotCandidate> final_candidates_for_cache(RebuildPlan&& plan, bool insert_only) const {
        if (insert_only) {
            return merge_candidates_by_key(cached_hot_candidates, plan.inserted);
        }

        return merge_candidates_by_key(plan.retained, plan.inserted);
    }

    void publish_rebuild_result(GradusHotSet<HotMetadata>* old_hotset, GradusHotSet<HotMetadata>* new_hotset, RebuildPlan&& plan,
                                bool insert_only) {
        current_hotset.store(new_hotset, std::memory_order_release);
        blocking.store(false, std::memory_order_release);
        if (old_hotset != nullptr && old_hotset != new_hotset) {
            GradusHotSet<HotMetadata>::destroy(old_hotset);
        }
        cached_hot_candidates = final_candidates_for_cache(std::move(plan), insert_only);
    }

    static GradusHotSample* sample_buffer_for(GradusHotSharedState<HotMetadata>* gradus_hot_shared_state, std::size_t host_id,
                                              std::size_t buffer_id) {
        CHECK(gradus_hot_shared_state != nullptr);
        return gradus_hot_shared_state->sample_buffer(host_id, buffer_id);
    }

    std::size_t worker_num;
    std::array<std::vector<GradusHotSample>, GradusHotSharedState<HotMetadata>::SAMPLE_BUFFER_COUNT> local_samples;
    std::array<std::unique_ptr<GradusHotSampler>, GradusHotSharedState<HotMetadata>::SAMPLE_BUFFER_COUNT> samplers;
    std::size_t active_sampler_id{0};
    std::vector<std::unique_ptr<GradusHotSampleRingBuffer>> sample_rings;
    std::chrono::steady_clock::time_point last_rebuild_time{};
    std::atomic<uint64_t> current_epoch{0};
    std::atomic<bool> blocking{false};
    std::atomic<std::size_t> blocked_workers{0};
    std::atomic<GradusHotSet<HotMetadata>*> current_hotset{nullptr};
    std::atomic<uint64_t> total_pause_us{0};
    std::atomic<uint64_t> pause_count{0};
    std::atomic<uint64_t> reuse_count_since_start{0};
    GradusHotSharedState<HotMetadata>* gradus_hot_shared_state = nullptr;
    std::vector<GradusHotCandidate> cached_hot_candidates;
};

template <typename HotRuntime> class GradusHotRebuildThread {
  public:
    template <typename DatabaseType, typename ContextType>
    GradusHotRebuildThread(std::size_t coordinator_id, DatabaseType& db, ContextType& context) {
        const auto thread_id = context.worker_num + context.io_thread_num + 1;
        const auto coordinator_num = context.coordinator_num;
        auto partitioner = std::shared_ptr<Partitioner>(
            PartitionerFactory::create_partitioner(context.partitioner, coordinator_id, context.coordinator_num)
                .release());
        run_loop = [this, &db, &context, partitioner, thread_id, coordinator_num, coordinator_id] {
            init_cxlalloc_for_given_thread(context.worker_num + context.io_thread_num + 2, thread_id, coordinator_num,
                                           coordinator_id);
            LOG(INFO) << "Gradus hotset rebuild thread starts.";

            while (!stop_requested.load(std::memory_order_acquire)) {
                auto* runtime = static_cast<HotRuntime*>(context.gradus_hot_runtime);
                if (runtime != nullptr && !partitioner->is_backup()) {
                    runtime->maybe_rebuild_hotset(context, db, *partitioner);
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }

            if (auto* runtime = static_cast<HotRuntime*>(context.gradus_hot_runtime); runtime != nullptr) {
                runtime->shutdown_rebuild_thread(coordinator_id);
            }

            auto* runtime = static_cast<HotRuntime*>(context.gradus_hot_runtime);
            const auto final_hotset_size = runtime != nullptr && runtime->hotset() != nullptr
                                               ? runtime->hotset()->size()
                                               : 0;
            const auto final_fill_rate = context.gradus_hotset_size == 0
                                             ? 0.0
                                             : static_cast<double>(final_hotset_size)
                                                   / static_cast<double>(context.gradus_hotset_size);
            LOG(INFO) << "Gradus hotset rebuild thread exits. final hotset size: "
                      << final_hotset_size << ", capacity: " << context.gradus_hotset_size
                      << ", fill rate: " << final_fill_rate
                      << ", total pause time: " << (runtime != nullptr ? runtime->total_pause_time_us() : 0)
                      << " us, pause count: " << (runtime != nullptr ? runtime->pause_rebuild_count() : 0);
        };
    }

    GradusHotRebuildThread(const GradusHotRebuildThread&) = delete;
    GradusHotRebuildThread& operator=(const GradusHotRebuildThread&) = delete;

    ~GradusHotRebuildThread() {
        stop();
        join();
    }

    void start() {
        CHECK(run_loop != nullptr);
        CHECK(!thread.joinable());
        stop_requested.store(false, std::memory_order_release);
        thread = std::thread(run_loop);
    }

    void stop() { stop_requested.store(true, std::memory_order_release); }

    void join() {
        if (thread.joinable()) {
            thread.join();
        }
    }

    std::thread& native_thread() { return thread; }

  private:
    std::atomic<bool> stop_requested{false};
    std::thread thread;
    std::function<void()> run_loop;
};


} // namespace star
