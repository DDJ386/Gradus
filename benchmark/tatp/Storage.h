//
// Created by Yi Lu on 9/12/18.
//

#pragma once

#include "benchmark/tatp/Schema.h"
#include "core/Table.h"

namespace star {

namespace tatp {
struct Storage {
    subscriber::key subscriber_key;
    subscriber::value* subscriber_value{nullptr};

    access_info::key access_info_key;
    access_info::value* access_info_value{nullptr};

    void cleanup() {
        subscriber_value = nullptr;
        access_info_value = nullptr;
    }
};

} // namespace tatp
} // namespace star
