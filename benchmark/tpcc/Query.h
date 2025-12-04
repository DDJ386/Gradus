//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "benchmark/tpcc/Context.h"
#include "benchmark/tpcc/Random.h"
#include "benchmark/tpcc/Schema.h"
#include "common/FixedString.h"
#include <algorithm>
#include <glog/logging.h>
#include <string>
#include <type_traits>

namespace star {

namespace tpcc {

struct NewOrderQuery {
    bool isRemote() {
        return std::find_if(
                   INFO, INFO + O_OL_CNT, [this](const NewOrderQueryInfo& info) { return info.OL_SUPPLY_W_ID != W_ID; })
               != INFO + O_OL_CNT;
    }

    int32_t W_ID;
    int32_t D_ID;
    int32_t C_ID;
    int8_t O_OL_CNT;

    struct NewOrderQueryInfo {
        int32_t OL_I_ID;
        int32_t OL_SUPPLY_W_ID;
        int8_t OL_QUANTITY;
    };

    NewOrderQueryInfo INFO[MAX_ORDER_LINE_PER_ORDER];

    int32_t get_part(int i) {
        CHECK(0) << "Not supported";
        return 0;
    }

    int32_t get_part_granule_count(int i) {
        CHECK(0) << "Not supported";
        return 0;
    }

    int32_t get_part_granule(int i, int j) {
        CHECK(0) << "Not supported";
        return 0;
    }

    int number_of_parts() {
        CHECK(0) << "Not supported";
        return 0;
    }

    NewOrderQuery() = default;
    NewOrderQuery(const Context& context, int32_t W_ID, Random& random) {
        // W_ID is constant over the whole measurement interval
        this->W_ID = W_ID;

        // The district number (D_ID) is randomly selected within [1 .. 10] from
        // the home warehouse (D_W_ID = W_ID).
        this->D_ID = random.uniform_dist(1, 10);

        // The non-uniform random customer number (C_ID) is selected using the
        // NURand(1023,1,3000) function from the selected district number
        // (C_D_ID = D_ID) and the home warehouse number (C_W_ID = W_ID).
        this->C_ID = random.non_uniform_distribution(1023, 1, 3000);

        // The number of items in the order (ol_cnt) is randomly selected within
        // [5 .. 15] (an average of 10).
        this->O_OL_CNT = random.uniform_dist(5, 15);

        int rbk = random.uniform_dist(1, 100);

        for (auto i = 0; i < this->O_OL_CNT; i++) {
            // A non-uniform random item number (OL_I_ID) is selected using the
            // NURand(8191,1,100000) function. If this is the last item on the
            // order and rbk = 1 (see Clause 2.4.1.4), then the item number is
            // set to an unused value.

            // Generate OL_I_ID that is unique within this order
            while (true) {
                this->INFO[i].OL_I_ID = random.non_uniform_distribution(8191, 1, 100000);
                if (std::find_if(
                        this->INFO,
                        this->INFO + i,
                        [this, i](const NewOrderQueryInfo& info) { return info.OL_I_ID == this->INFO[i].OL_I_ID; })
                    == this->INFO + i) {
                    break;
                }
            }

            if (i == this->O_OL_CNT - 1 && rbk == 1) {
                this->INFO[i].OL_I_ID = 0;
            }

            // TODO: The method for generating cross-partition here does not comply
            // with the TPCC specification, need to be fixed.

            // The first supplying warehouse number (OL_SUPPLY_W_ID) is selected
            // as the home warehouse 90% of the time and as a remote warehouse
            // 10% of the time.
            if (i == 0 && random.uniform_dist(1, 100) <= context.newOrderCrossPartitionProbability
                && context.partition_num > 1) {
                // Select a remote warehouse that is different from the home warehouse
                int32_t OL_SUPPLY_W_ID = random.uniform_dist(1, context.partition_num - 1);
                if (OL_SUPPLY_W_ID >= W_ID) {
                    OL_SUPPLY_W_ID += 1;
                }

                this->INFO[i].OL_SUPPLY_W_ID = OL_SUPPLY_W_ID;
            } else {
                this->INFO[i].OL_SUPPLY_W_ID = W_ID;
            }

            this->INFO[i].OL_QUANTITY = random.uniform_dist(1, 10);
        }
    }
};

struct PaymentQuery {
    bool isRemote() { return W_ID != C_W_ID; }

    int32_t W_ID;
    int32_t D_ID;
    int32_t C_ID;
    FixedString<16> C_LAST;
    int32_t C_D_ID;
    int32_t C_W_ID;

    float H_AMOUNT;

    int32_t get_part(int i) {
        CHECK(0) << "Not supported";
        return 0;
    }

    int32_t get_part_granule_count(int i) {
        CHECK(0) << "Not supported";
        return 0;
    }

    int32_t get_part_granule(int i, int j) {
        CHECK(0) << "Not supported";
        return 0;
    }

    int number_of_parts() {
        CHECK(0) << "Not supported";
        return 0;
    }

    PaymentQuery() = default;
    PaymentQuery(const Context& context, int32_t W_ID, Random& random) {
        // W_ID is constant over the whole measurement interval
        this->W_ID = W_ID;

        // The district number (D_ID) is randomly selected within [1 ..10] from
        // the home warehouse (D_W_ID) = W_ID).
        this->D_ID = random.uniform_dist(1, 10);

        // the customer resident warehouse is the home warehouse 85% of the time
        // and is a randomly selected remote warehouse 15% of the time.
        // If the system is configured for a single warehouse,
        // then all customers are selected from that single home warehouse.
        if (random.uniform_dist(1, 100) <= context.paymentCrossPartitionProbability && context.partition_num > 1) {
            // If x <= 15 a customer is selected from a random district number
            // (C_D_ID is randomly selected within [1 .. 10]), and a random
            // remote warehouse number (C_W_ID is randomly selected within the
            // range of active warehouses (see Clause 4.2.2), and C_W_ID ≠
            // W_ID).

            // Generate C_W_ID that is different from W_ID
            this->C_W_ID = random.uniform_dist(1, context.partition_num - 1);
            if (this->C_W_ID >= W_ID) {
                this->C_W_ID += 1;
            }

            this->C_D_ID = random.uniform_dist(1, 10);

            // always use C_ID for remote transactions
            this->C_ID = random.non_uniform_distribution(1023, 1, 3000);
        } else {
            // If x > 15 a customer is selected from the selected district
            // number (C_D_ID = D_ID) and the home warehouse number (C_W_ID =
            // W_ID).

            this->C_W_ID = W_ID;
            this->C_D_ID = this->D_ID;

            // The customer is randomly selected 60% of the time by last name
            // (C_W_ID, C_D_ID, C_LAST) and 40% of the time by number (C_W_ID ,
            // C_D_ID , C_ID).

            if (random.uniform_dist(1, 100) <= 60) {
                // If y <= 60 a customer last name (C_LAST) is generated
                // according to Clause 4.3.2.3 from a non-uniform random value
                // using the NURand(255,0,999) function.
                this->C_LAST.assign(random.rand_last_name(random.non_uniform_distribution(255, 0, 999)));
                this->C_ID = 0;
            } else {
                // If y > 60 a non-uniform random customer number (C_ID) is
                // selected using the NURand(1023,1,3000) function.
                this->C_ID = random.non_uniform_distribution(1023, 1, 3000);
            }
        }

        // The payment amount (H_AMOUNT) is randomly selected within [1.00 ..
        // 5,000.00].
        // However, float cannot precisely represent integers, which causes the
        // failure of the consistency test so we just use 1 here.
        this->H_AMOUNT = 1;
    }
};

struct OrderStatusQuery {
    bool isRemote() { return false; }

    int32_t W_ID;
    int32_t D_ID;
    int32_t C_ID;
    FixedString<16> C_LAST;
    int32_t C_D_ID;
    int32_t C_W_ID;

    int32_t get_part(int i) {
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule_count(int i) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule(int i, int j) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int number_of_parts() {
        CHECK(0);
        return -1;
    }

    OrderStatusQuery() = default;
    OrderStatusQuery(const Context& context, int32_t W_ID, Random& random) {
        // W_ID is constant over the whole measurement interval
        this->W_ID = W_ID;

        // The district number (D_ID) is randomly selected within [1 ..10] from
        // the home warehouse (D_W_ID) = W_ID).
        this->D_ID = random.uniform_dist(1, 10);

        // the customer warehouse is always the home warehouse

        // If the system is configured for a single warehouse,
        // then all customers are selected from that single home warehouse.

        // a customer is selected from the selected district number
        // (C_D_ID = D_ID) and the home warehouse number (C_W_ID = W_ID).
        this->C_D_ID = this->D_ID;
        this->C_W_ID = W_ID;

        // The customer is randomly selected 60% of the time by last name
        // (C_W_ID, C_D_ID, C_LAST) and 40% of the time by number (C_W_ID ,
        // C_D_ID , C_ID).

        if (random.uniform_dist(1, 100) <= 60) {
            // If y <= 60 a customer last name (C_LAST) is generated according
            // to Clause 4.3.2.3 from a non-uniform random value using the
            // NURand(255,0,999) function.
            this->C_LAST.assign(random.rand_last_name(random.non_uniform_distribution(255, 0, 999)));
            this->C_ID = 0;
        } else {
            // If y > 60 a non-uniform random customer number (C_ID) is selected
            // using the NURand(1023,1,3000) function.
            this->C_ID = random.non_uniform_distribution(1023, 1, 3000);
        }
    }
};

struct DeliveryQuery {
    bool isRemote() { return false; }

    int32_t W_ID;
    int32_t O_CARRIER_ID;
    uint64_t OL_DELIVERY_D;

    uint64_t sub_query_id;

    int32_t get_part(int i) {
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule_count(int i) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule(int i, int j) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int number_of_parts() {
        CHECK(0);
        return -1;
    }

    DeliveryQuery() = default;
    DeliveryQuery(const Context& context, int32_t W_ID, Random& random, uint64_t sub_query_id) {
        // W_ID is constant over the whole measurement interval

        this->W_ID = W_ID;

        // The carrier number (O_CARRIER_ID) is randomly selected within [1 ..
        // 10]

        this->O_CARRIER_ID = random.uniform_dist(1, 10);

        // The delivery date (OL_DELIVERY_D) is generated within the SUT by
        // using the current system date and time

        this->OL_DELIVERY_D = 2024;

        this->sub_query_id = sub_query_id; // support split execution mode
    }
};

struct StockLevelQuery {
    bool isRemote() { return false; }

    int32_t W_ID;
    int32_t D_ID;
    uint64_t threshold;

    int32_t get_part(int i) {
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule_count(int i) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule(int i, int j) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int number_of_parts() {
        CHECK(0);
        return -1;
    }

    StockLevelQuery() = default;
    StockLevelQuery(const Context& context, int32_t W_ID, Random& random) {
        // Each terminal must use a unique value of (W_ID, D_ID) that is
        // constant over the whole measurement, i.e., D_IDs cannot be re-used
        // within a warehouse.

        this->W_ID = W_ID;

        this->D_ID = random.uniform_dist(1, 10);

        // The threshold of minimum quantity in stock (threshold) is selected at
        // random within [10 .. 20].

        this->threshold = random.uniform_dist(10, 20);
    }
};

struct TestQuery {
    bool isRemote() { return false; }

    int32_t W_ID;
    int32_t D_ID;
    int32_t C_ID;

    int32_t get_part(int i) {
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule_count(int i) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int32_t get_part_granule(int i, int j) {
        // does not support HStore for now
        CHECK(0);
        return -1;
    }

    int number_of_parts() {
        CHECK(0);
        return -1;
    }

    TestQuery() = default;
    TestQuery(const Context& context, int32_t W_ID, Random& random) {
        this->W_ID = W_ID;

        this->D_ID = 1;
        this->C_ID = 1;
    }
};

} // namespace tpcc
} // namespace star
