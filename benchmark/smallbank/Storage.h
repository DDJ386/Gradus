//
// Created by Yi Lu on 9/12/18.
//

#pragma once

#include "benchmark/smallbank/Schema.h"
#include "core/Table.h"

namespace star {

namespace smallbank {
struct Storage {
    savings::key savings_key;
    savings::value* savings_value{nullptr};

    checking::key first_checking_key;
    checking::value* first_checking_value{nullptr};

    checking::key second_checking_key;
    checking::value* second_checking_value{nullptr};

    void cleanup() {
        savings_value = nullptr;
        first_checking_value = nullptr;
        second_checking_value = nullptr;
    }
};

} // namespace smallbank
} // namespace star
