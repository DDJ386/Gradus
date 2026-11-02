#pragma once

#include <cstddef>

#include "glog/logging.h"

namespace star {

inline std::size_t worker_partition_choice_count(std::size_t partition_num, std::size_t coordinator_num,
                                                 std::size_t worker_id, std::size_t worker_num) {
    CHECK_GT(partition_num, 0);
    CHECK_GT(coordinator_num, 0);
    CHECK_GT(worker_num, 0);
    CHECK_EQ(partition_num % coordinator_num, 0);

    const auto partition_num_per_node = partition_num / coordinator_num;
    CHECK_GT(partition_num_per_node, 0);

    if (partition_num_per_node <= worker_num) {
        return 1;
    }

    CHECK_LT(worker_id, worker_num);
    if (worker_id >= partition_num_per_node) {
        return 1;
    }

    return (partition_num_per_node - 1 - worker_id) / worker_num + 1;
}

inline std::size_t select_worker_partition(std::size_t partition_num, std::size_t coordinator_num,
                                           std::size_t coordinator_id, std::size_t worker_id, std::size_t worker_num,
                                           std::size_t choice_index) {
    CHECK_LT(coordinator_id, coordinator_num);

    const auto partition_num_per_node = partition_num / coordinator_num;
    const auto choice_count = worker_partition_choice_count(partition_num, coordinator_num, worker_id, worker_num);
    CHECK_LT(choice_index, choice_count);

    std::size_t local_partition_index;
    if (partition_num_per_node <= worker_num) {
        local_partition_index = worker_id % partition_num_per_node;
    } else {
        local_partition_index = worker_id + choice_index * worker_num;
    }

    CHECK_LT(local_partition_index, partition_num_per_node);
    return local_partition_index * coordinator_num + coordinator_id;
}

} // namespace star
