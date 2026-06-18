#include "core/WorkerPartitionSelector.h"

#include <set>
#include <vector>

#include <glog/logging.h>

using namespace star;

namespace {

void test_covers_all_partitions_when_partitions_exceed_workers() {
    constexpr std::size_t partition_num = 16;
    constexpr std::size_t coordinator_num = 4;
    constexpr std::size_t worker_num = 2;

    std::set<std::size_t> selected_partitions;
    for (std::size_t coordinator_id = 0; coordinator_id < coordinator_num; coordinator_id++) {
        for (std::size_t worker_id = 0; worker_id < worker_num; worker_id++) {
            const auto choice_count =
                worker_partition_choice_count(partition_num, coordinator_num, worker_id, worker_num);
            for (std::size_t choice = 0; choice < choice_count; choice++) {
                selected_partitions.insert(select_worker_partition(partition_num, coordinator_num, coordinator_id,
                                                                   worker_id, worker_num, choice));
            }
        }
    }

    CHECK_EQ(selected_partitions.size(), partition_num);
    for (std::size_t partition_id = 0; partition_id < partition_num; partition_id++) {
        CHECK(selected_partitions.contains(partition_id));
    }
}

void test_worker_selects_only_its_deterministic_subset() {
    constexpr std::size_t partition_num = 24;
    constexpr std::size_t coordinator_num = 4;
    constexpr std::size_t coordinator_id = 1;
    constexpr std::size_t worker_num = 2;

    std::vector<std::size_t> worker_0_partitions;
    const auto worker_0_choice_count = worker_partition_choice_count(partition_num, coordinator_num, 0, worker_num);
    for (std::size_t choice = 0; choice < worker_0_choice_count; choice++) {
        worker_0_partitions.push_back(
            select_worker_partition(partition_num, coordinator_num, coordinator_id, 0, worker_num, choice));
    }
    CHECK((worker_0_partitions == std::vector<std::size_t>{1, 9, 17}));

    std::vector<std::size_t> worker_1_partitions;
    const auto worker_1_choice_count = worker_partition_choice_count(partition_num, coordinator_num, 1, worker_num);
    for (std::size_t choice = 0; choice < worker_1_choice_count; choice++) {
        worker_1_partitions.push_back(
            select_worker_partition(partition_num, coordinator_num, coordinator_id, 1, worker_num, choice));
    }
    CHECK((worker_1_partitions == std::vector<std::size_t>{5, 13, 21}));
}

void test_workers_reuse_partitions_when_workers_exceed_partitions() {
    constexpr std::size_t partition_num = 4;
    constexpr std::size_t coordinator_num = 2;
    constexpr std::size_t coordinator_id = 1;
    constexpr std::size_t worker_num = 4;

    for (std::size_t worker_id = 0; worker_id < worker_num; worker_id++) {
        CHECK_EQ(worker_partition_choice_count(partition_num, coordinator_num, worker_id, worker_num), 1);
    }

    CHECK_EQ(select_worker_partition(partition_num, coordinator_num, coordinator_id, 0, worker_num, 0), 1);
    CHECK_EQ(select_worker_partition(partition_num, coordinator_num, coordinator_id, 1, worker_num, 0), 3);
    CHECK_EQ(select_worker_partition(partition_num, coordinator_num, coordinator_id, 2, worker_num, 0), 1);
    CHECK_EQ(select_worker_partition(partition_num, coordinator_num, coordinator_id, 3, worker_num, 0), 3);
}

} // namespace

int main() {
    test_covers_all_partitions_when_partitions_exceed_workers();
    test_worker_selects_only_its_deterministic_subset();
    test_workers_reuse_partitions_when_workers_exceed_partitions();
}
