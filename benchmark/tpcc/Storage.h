//
// Created by Yi Lu on 9/12/18.
//

#pragma once

#include "benchmark/tpcc/Schema.h"
#include "core/Table.h"

namespace star {
namespace tpcc {
struct Storage {
    warehouse::key warehouse_key;
    warehouse::value* warehouse_value{nullptr};

    district::key district_key;
    district::value* district_value{nullptr};

    customer_name_idx::key customer_name_idx_key;
    customer_name_idx::value* customer_name_idx_value{nullptr};

    customer::key customer_key[DISTRICT_PER_WAREHOUSE];
    customer::value* customer_value[DISTRICT_PER_WAREHOUSE]{};

    item::key item_keys[MAX_ORDER_LINE_PER_ORDER];
    item::value* item_values[MAX_ORDER_LINE_PER_ORDER]{};

    stock::key stock_keys[MAX_ORDER_LINE_PER_ORDER * 20];
    stock::value* stock_values[MAX_ORDER_LINE_PER_ORDER * 20]{};

    new_order::key oldest_undelivered_order_key;
    new_order::value* oldest_undelivered_order_value{nullptr}; // never used though
    new_order::key new_order_key;
    new_order::value* new_order_value{nullptr};
    new_order::key min_new_order_key[DISTRICT_PER_WAREHOUSE];
    new_order::key max_new_order_key[DISTRICT_PER_WAREHOUSE];
    // std::vector<ITable::row_entity> new_order_scan_results[DISTRICT_PER_WAREHOUSE];
    std::vector<RowRef> new_order_scan_results[DISTRICT_PER_WAREHOUSE];

    order::key order_key[DISTRICT_PER_WAREHOUSE];
    order::value* order_value[DISTRICT_PER_WAREHOUSE]{};

    order_customer::key min_order_customer_key;
    order_customer::key max_order_customer_key;
    // std::vector<ITable::row_entity> order_customer_scan_results;
    std::vector<RowRef> order_customer_scan_results;
    
    order_line::key order_line_keys[DISTRICT_PER_WAREHOUSE][MAX_ORDER_LINE_PER_ORDER];
    order_line::value* order_line_values[DISTRICT_PER_WAREHOUSE][MAX_ORDER_LINE_PER_ORDER]{};
    order_line::key min_order_line_key[DISTRICT_PER_WAREHOUSE];
    order_line::key max_order_line_key[DISTRICT_PER_WAREHOUSE];
    // std::vector<ITable::row_entity> order_line_scan_results[DISTRICT_PER_WAREHOUSE];
    std::vector<RowRef> order_line_scan_results[DISTRICT_PER_WAREHOUSE];

    history::key history_key;
    history::value* history_value{nullptr};

    void cleanup() {
        warehouse_value = nullptr;
        district_value = nullptr;
        customer_name_idx_value = nullptr;
        oldest_undelivered_order_value = nullptr;
        new_order_value = nullptr;
        history_value = nullptr;
        order_customer_scan_results.clear();
        for (int i = 0; i < DISTRICT_PER_WAREHOUSE; i++) {
            customer_value[i] = nullptr;
            order_value[i] = nullptr;
            new_order_scan_results[i].clear();
            order_line_scan_results[i].clear();
            for (int j = 0; j < MAX_ORDER_LINE_PER_ORDER; j++) {
                order_line_values[i][j] = nullptr;
            }
        }
        for (int i = 0; i < MAX_ORDER_LINE_PER_ORDER; i++) {
            item_values[i] = nullptr;
        }
        for (int i = 0; i < MAX_ORDER_LINE_PER_ORDER * 20; i++) {
            stock_values[i] = nullptr;
        }
    }
};
} // namespace tpcc
} // namespace star
