//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "core/Context.h"

#include <atomic>
#include <chrono>
#include <glog/logging.h>
#include <memory>

namespace star {
namespace ycsb {

enum class YCSBWorkloadType { RMW, SCAN, INSERT, DELETE, MIXED };

enum class PartitionStrategy { RANGE, ROUND_ROBIN };

class Context : public star::Context {
  public:
    YCSBWorkloadType workloadType = YCSBWorkloadType::RMW;

    std::size_t getPartitionID(std::size_t key) const {
        DCHECK(key >= 0 && key < partition_num * keysPerPartition);

        if (strategy == PartitionStrategy::ROUND_ROBIN) {
            return key % partition_num;
        } else {
            return key / keysPerPartition;
        }
    }
    static void unit_testing(Context* ctx) {
        for (std::size_t i = 0; i < ctx->partition_num; ++i) {
            for (std::size_t k = 0; k < ctx->keysPerPartition; ++k) {
                auto complete_key = ctx->getGlobalKeyID(k, i);
                CHECK(ctx->getPartitionID(complete_key) == i);
            }
        }
    }

    std::size_t getGlobalKeyID(std::size_t key, std::size_t partitionID) const {
        DCHECK(key >= 0 && key < keysPerPartition && partitionID >= 0 && partitionID < partition_num);
        std::size_t ret_key;
        if (strategy == PartitionStrategy::ROUND_ROBIN) {
            ret_key = key * partition_num + partitionID;
        } else {
            ret_key = partitionID * keysPerPartition + key;
        }
        CHECK(ret_key >= 0 && ret_key < partition_num * keysPerPartition);
        return ret_key;
    }

    void on_benchmark_start() override {
        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now().time_since_epoch())
                                .count();
        benchmarkStartNs->store(now_ns, std::memory_order_release);
        workloadShiftLogged->store(false, std::memory_order_release);
    }

    int64_t benchmark_elapsed_ms() const {
        const auto start_ns = benchmarkStartNs->load(std::memory_order_acquire);
        if (start_ns == 0) {
            return -1;
        }
        const auto now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(
                                std::chrono::steady_clock::now().time_since_epoch())
                                .count();
        return (now_ns - start_ns) / 1'000'000;
    }

    std::size_t transform_dynamic_workload_key(std::size_t key) const {
        if (workloadShiftTimeS < 0 || workloadShiftKeyOffset == 0) {
            return key;
        }
        const auto elapsed_ms = benchmark_elapsed_ms();
        if (elapsed_ms < static_cast<int64_t>(workloadShiftTimeS) * 1000) {
            return key;
        }
        if (!workloadShiftLogged->exchange(true, std::memory_order_acq_rel)) {
            LOG(INFO) << "YCSB workload shifts at elapsed_ms=" << elapsed_ms
                      << ", key_offset=" << workloadShiftKeyOffset;
        }
        return (key + workloadShiftKeyOffset) % keysPerPartition;
    }

    std::size_t dynamic_workload_key_count() const {
        return workloadShiftTimeS < 0 ? keysPerPartition : keysPerPartition - workloadShiftKeyOffset;
    }

    Context get_single_partition_context() const {
        Context c = *this;
        c.crossPartitionProbability = 0;
        c.operation_replication = this->operation_replication;
        return c;
    }

    Context get_cross_partition_context() const {
        Context c = *this;
        c.crossPartitionProbability = 100;
        c.operation_replication = false;
        return c;
    }

  public:
    int readWriteRatio = 0;            // out of 100
    int readOnlyTransaction = 0;       //  out of 100
    int crossPartitionProbability = 0; // out of 100
    int crossPartitionPartNum = 2;
    std::size_t keysPerTransaction = 10;
    std::size_t keysPerPartition = 200000;

    std::size_t nop_prob = 0; // out of 10000
    std::size_t n_nop = 0;

    bool isUniform = true;

    int workloadShiftTimeS = -1;
    std::size_t workloadShiftKeyOffset = 0;
    std::shared_ptr<std::atomic<int64_t>> benchmarkStartNs = std::make_shared<std::atomic<int64_t>>(0);
    std::shared_ptr<std::atomic<bool>> workloadShiftLogged = std::make_shared<std::atomic<bool>>(false);

    PartitionStrategy strategy = PartitionStrategy::RANGE;
};
} // namespace ycsb
} // namespace star
