//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "benchmark/tpcc/Context.h"
#include "benchmark/tpcc/Random.h"
#include "benchmark/tpcc/Schema.h"
#include "common/FixedString.h"
#include <string>
#include <type_traits>

namespace star {

namespace tpcc {

inline int32_t wid_to_granule_id(int32_t W_ID, const Context& context) {
    if (context.granules_per_partition == 1) {
        return 0;
    }
    auto W_NUM = context.partition_num;
    auto D_NUM = 10;
    return W_ID + context.granules_per_partition - (W_NUM + 1);
}

inline int32_t did_to_granule_id(int32_t D_ID, const Context& context) {
    if (context.granules_per_partition == 1) {
        return 0;
    }
    auto W_NUM = context.partition_num;
    auto D_NUM = 10;
    return D_ID + context.granules_per_partition - (W_NUM + 1) - (D_NUM + 1);
}

inline int32_t id_to_granule_id(int32_t ID, const Context& context) {
    if (context.granules_per_partition == 1) {
        return 0;
    }
    auto W_NUM = context.partition_num;
    auto D_NUM = 10;
    return ID % (context.granules_per_partition - (W_NUM + 1) - (D_NUM + 1));
}

struct NewOrderQuery {
    bool isRemote() { return num_parts == 2; }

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

    int32_t parts[2];
    int32_t granules[2][17];
    int32_t part_granule_count[2];
    int num_parts = 0;

    int32_t get_part(int i) {
        DCHECK(i < num_parts);
        return parts[i];
    }

    int32_t get_part_granule_count(int i) {
        DCHECK(i < num_parts);
        return part_granule_count[i];
    }

    int32_t get_part_granule(int i, int j) {
        DCHECK(i < num_parts);
        return granules[i][j];
    }

    int number_of_parts() { return num_parts; }

    NewOrderQuery() = default;
    NewOrderQuery(const Context& context, int32_t W_ID, Random& random) {
        // W_ID is constant over the whole measurement interval
        this->W_ID = W_ID;

        this->num_parts = 1;

        this->parts[0] = W_ID - 1;
        this->part_granule_count[0] = this->part_granule_count[1] = 0;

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
            bool retry;
            do {
                retry = false;
                this->INFO[i].OL_I_ID = random.non_uniform_distribution(8191, 1, 100000);
                for (int k = 0; k < i; k++) {
                    if (this->INFO[k].OL_I_ID == this->INFO[i].OL_I_ID) {
                        retry = true;
                        break;
                    }
                }
            } while (retry);

            if (i == this->O_OL_CNT - 1 && rbk == 1) {
                this->INFO[i].OL_I_ID = 0;
            }

            // TODO: The method for generating cross-partition here does not comply
            // with the TPCC specification, need to be fixed.

            // The first supplying warehouse number (OL_SUPPLY_W_ID) is selected
            // as the home warehouse 90% of the time and as a remote warehouse
            // 10% of the time.
            int part_idx = -1;
            if (i == 0) {
                int x = random.uniform_dist(1, 100);

                // during warm up, we always do remote transactions to quickily saturate CXL memory
                if (x <= context.newOrderCrossPartitionProbability && context.partition_num > 1) {
                    int32_t OL_SUPPLY_W_ID = random.uniform_dist(1, context.partition_num);
                    while (OL_SUPPLY_W_ID == W_ID) {
                        OL_SUPPLY_W_ID = random.uniform_dist(1, context.partition_num);
                    }
                    this->INFO[i].OL_SUPPLY_W_ID = OL_SUPPLY_W_ID;
                    this->num_parts = 2;
                    this->parts[0] = OL_SUPPLY_W_ID - 1;
                    this->parts[1] = W_ID - 1;
                    DCHECK(this->part_granule_count[1] == 0);
                    this->granules[1][this->part_granule_count[1]++] =
                        wid_to_granule_id(W_ID, context);
                    part_idx = 0;
                } else {
                    this->INFO[i].OL_SUPPLY_W_ID = W_ID;
                    this->granules[0][this->part_granule_count[0]++] =
                        wid_to_granule_id(W_ID, context);
                    part_idx = 0;
                }
            } else {
                this->INFO[i].OL_SUPPLY_W_ID = W_ID;
                part_idx = this->num_parts == 2 ? 1 : 0;
            }

            this->INFO[i].OL_QUANTITY = random.uniform_dist(1, 10);

            auto g = id_to_granule_id(this->INFO[i].OL_I_ID, context);
            bool exist = false;

            for (auto k = 0; k < this->part_granule_count[part_idx]; ++k) {
                if ((int)g == this->granules[part_idx][k]) {
                    exist = true;
                    break;
                }
            }
            if (exist == false) {
                this->granules[part_idx][this->part_granule_count[part_idx]++] = g;
            }
        }

        int part_idx = this->num_parts == 2 ? 1 : 0;
        auto g = did_to_granule_id(this->D_ID, context);
        bool exist = false;

        for (auto k = 0; k < this->part_granule_count[part_idx]; ++k) {
            if ((int)g == this->granules[part_idx][k]) {
                exist = true;
                break;
            }
        }
        if (exist == false) {
            this->granules[part_idx][this->part_granule_count[part_idx]++] = g;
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
    int parts[2];
    int num_parts = 0;
    int32_t granules[2][10];
    int32_t part_granule_count[2];

    int32_t get_part(int i) {
        DCHECK(i < num_parts);
        return parts[i];
    }

    int32_t get_part_granule_count(int i) {
        DCHECK(i < num_parts);
        return part_granule_count[i];
    }

    int32_t get_part_granule(int i, int j) {
        DCHECK(i < num_parts);
        return granules[i][j];
    }

    int number_of_parts() { return num_parts; }

    PaymentQuery() = default;
    PaymentQuery(const Context& context, int32_t W_ID, Random& random) {
        // W_ID is constant over the whole measurement interval

        this->W_ID = W_ID;

        this->parts[0] = W_ID - 1;
        this->part_granule_count[0] = this->part_granule_count[1] = 0;
        this->num_parts = 1;

        // The district number (D_ID) is randomly selected within [1 ..10] from
        // the home warehouse (D_W_ID) = W_ID).

        this->D_ID = random.uniform_dist(1, 10);

        this->granules[0][this->part_granule_count[0]++] = did_to_granule_id(this->D_ID, context);
        if (this->granules[0][this->part_granule_count[0] - 1]
            != wid_to_granule_id(this->W_ID, context))
            this->granules[0][this->part_granule_count[0]++] =
                wid_to_granule_id(this->W_ID, context);

        // the customer resident warehouse is the home warehouse 85% of the time
        // and is a randomly selected remote warehouse 15% of the time.

        // If the system is configured for a single warehouse,
        // then all customers are selected from that single home warehouse.

        int x = random.uniform_dist(1, 100);

        // during warm up, we always do remote transactions to quickily saturate
        // CXL memory
        if (x <= context.paymentCrossPartitionProbability && context.partition_num > 1) {
            // If x <= 15 a customer is selected from a random district number
            // (C_D_ID is randomly selected within [1 .. 10]), and a random
            // remote warehouse number (C_W_ID is randomly selected within the
            // range of active warehouses (see Clause 4.2.2), and C_W_ID ≠
            // W_ID).

            int32_t C_W_ID = W_ID;

            while (C_W_ID == W_ID) {
                C_W_ID = random.uniform_dist(1, context.partition_num);
            }

            this->parts[1] = C_W_ID - 1;
            this->num_parts = 2;
            this->C_W_ID = C_W_ID;
            this->C_D_ID = random.uniform_dist(1, 10);
            this->granules[1][this->part_granule_count[1]++] =
                did_to_granule_id(this->C_D_ID, context);

            // always use C_ID for remote transactions
            this->C_ID = random.non_uniform_distribution(1023, 1, 3000);
        } else {
            // If x > 15 a customer is selected from the selected district
            // number (C_D_ID = D_ID) and the home warehouse number (C_W_ID =
            // W_ID).

            this->C_D_ID = this->D_ID;
            this->C_W_ID = W_ID;

            int y = random.uniform_dist(1, 100);

            // The customer is randomly selected 60% of the time by last name
            // (C_W_ID, C_D_ID, C_LAST) and 40% of the time by number (C_W_ID ,
            // C_D_ID , C_ID).

            if (y <= 60) {
                // If y <= 60 a customer last name (C_LAST) is generated
                // according to Clause 4.3.2.3 from a non-uniform random value
                // using the NURand(255,0,999) function.

                std::string last_name =
                    random.rand_last_name(random.non_uniform_distribution(255, 0, 999));
                this->C_LAST.assign(last_name);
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

    int parts[2];
    int num_parts = 0;

    int32_t get_part(int i) {
        DCHECK(i < num_parts);
        return parts[i];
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

    int number_of_parts() { return num_parts; }

    OrderStatusQuery() = default;
    OrderStatusQuery(const Context& context, int32_t W_ID, Random& random) {
        // W_ID is constant over the whole measurement interval

        this->W_ID = W_ID;

        this->parts[0] = W_ID - 1;
        this->num_parts = 1;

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

        int y = random.uniform_dist(1, 100);

        // The customer is randomly selected 60% of the time by last name
        // (C_W_ID, C_D_ID, C_LAST) and 40% of the time by number (C_W_ID ,
        // C_D_ID , C_ID).

        if (y <= 60) {
            // If y <= 60 a customer last name (C_LAST) is generated according
            // to Clause 4.3.2.3 from a non-uniform random value using the
            // NURand(255,0,999) function.

            std::string last_name =
                random.rand_last_name(random.non_uniform_distribution(255, 0, 999));
            this->C_LAST.assign(last_name);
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

    int parts[2];
    int num_parts = 0;

    uint64_t sub_query_id;

    int32_t get_part(int i) {
        DCHECK(i < num_parts);
        return parts[i];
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

    int number_of_parts() { return num_parts; }

    DeliveryQuery() = default;
    DeliveryQuery(const Context& context, int32_t W_ID, Random& random, uint64_t sub_query_id) {
        // W_ID is constant over the whole measurement interval

        this->W_ID = W_ID;

        this->parts[0] = W_ID - 1;
        this->num_parts = 1;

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

    int parts[2];
    int num_parts = 0;

    int32_t get_part(int i) {
        DCHECK(i < num_parts);
        return parts[i];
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

    int number_of_parts() { return num_parts; }

    StockLevelQuery() = default;
    StockLevelQuery(const Context& context, int32_t W_ID, Random& random) {
        // Each terminal must use a unique value of (W_ID, D_ID) that is
        // constant over the whole measurement, i.e., D_IDs cannot be re-used
        // within a warehouse.

        this->W_ID = W_ID;

        this->parts[0] = W_ID - 1;
        this->num_parts = 1;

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

    int parts[2];
    int num_parts = 0;

    int32_t get_part(int i) {
        DCHECK(i < num_parts);
        return parts[i];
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

    int number_of_parts() { return num_parts; }

    TestQuery() = default;
    TestQuery(const Context& context, int32_t W_ID, Random& random) {
        this->W_ID = W_ID;

        this->parts[0] = W_ID - 1;
        this->num_parts = 1;

        this->D_ID = 1;
        this->C_ID = 1;
    }
};

} // namespace tpcc
} // namespace star
