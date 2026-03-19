//
// Created by Yi Lu on 7/18/18.
//

#pragma once

#include "benchmark/tpcc/Context.h"
#include "benchmark/tpcc/Random.h"
#include "benchmark/tpcc/Schema.h"
#include "common/CXLMemory.h"
#include "common/Operation.h"
#include "common/ThreadPool.h"
#include "common/Time.h"
#include "common/WALLogger.h"
#include "core/CXLTable.h"
#include "core/Partitioner.h"
#include "core/Table.h"
#include "protocol/Gradus/GradusMetadata.h"
#include "protocol/TwoPLPasha/TwoPLPashaMetadata.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <glog/logging.h>
#include <memory>
#include <random>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <vector>

namespace star {
namespace tpcc {

class Database {
  public:
    using MetaDataType = std::atomic<uint64_t>;
    using ContextType = Context;
    using RandomType = Random;

    explicit Database() noexcept = default;

    explicit Database(const ContextType& context) noexcept {
        std::size_t coordinator_id = context.coordinator_id;
        std::size_t partition_num = context.partition_num;
        std::size_t threads_num = context.worker_num;
        std::size_t hosts_num = context.coordinator_num;

        auto partitioner =
            PartitionerFactory::create_partitioner(context.partitioner, coordinator_id, context.coordinator_num);

        init_cxlalloc_for_given_thread(threads_num, 0, hosts_num, coordinator_id);

        auto start_time = std::chrono::steady_clock::now();

        LOG(INFO) << "creating tables for database...";

        if (context.protocol == "Gradus") {
            for (auto partitionID = 0u; partitionID < partition_num; partitionID++) {
                if (partitioner->has_master_partition(partitionID)) {
                    LOG(INFO) << "Creating Gradus local tables for partition " << partitionID;
                    auto warehouseTableID = warehouse::tableID;
                    tbl_warehouse_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<warehouse::key, warehouse::value, warehouse::KeyComparator,
                                                             warehouse::ValueComparator, GradusMetadataLocal>>(
                            warehouseTableID, partitionID));

                    auto districtTableID = district::tableID;
                    tbl_district_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<district::key, district::value, district::KeyComparator,
                                                             district::ValueComparator, GradusMetadataLocal>>(
                            districtTableID, partitionID));

                    auto customerTableID = customer::tableID;
                    tbl_customer_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<customer::key, customer::value, customer::KeyComparator,
                                                             customer::ValueComparator, GradusMetadataLocal>>(
                            customerTableID, partitionID));

                    auto customerNameIdxTableID = customer_name_idx::tableID;
                    tbl_customer_name_idx_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<customer_name_idx::key, customer_name_idx::value,
                                                             customer_name_idx::KeyComparator,
                                                             customer_name_idx::ValueComparator, GradusMetadataLocal>>(
                            customerNameIdxTableID, partitionID));

                    auto historyTableID = history::tableID;
                    tbl_history_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<history::key, history::value, history::KeyComparator,
                                                             history::ValueComparator, GradusMetadataLocal>>(
                            historyTableID, partitionID));

                    auto newOrderTableID = new_order::tableID;
                    tbl_new_order_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<new_order::key, new_order::value, new_order::KeyComparator,
                                                             new_order::ValueComparator, GradusMetadataLocal>>(
                            newOrderTableID, partitionID));

                    auto orderTableID = order::tableID;
                    tbl_order_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<order::key, order::value, order::KeyComparator,
                                                             order::ValueComparator, GradusMetadataLocal>>(
                            orderTableID, partitionID));

                    auto orderCustTableID = order_customer::tableID;
                    tbl_order_cust_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<order_customer::key, order_customer::value,
                                                             order_customer::KeyComparator,
                                                             order_customer::ValueComparator, GradusMetadataLocal>>(
                            orderCustTableID, partitionID));

                    auto orderLineTableID = order_line::tableID;
                    tbl_order_line_vec.push_back(
                        std::make_unique<
                            GradusBTreeOLCTable<order_line::key, order_line::value, order_line::KeyComparator,
                                                order_line::ValueComparator, GradusMetadataLocal>>(orderLineTableID,
                                                                                                   partitionID));

                    auto stockTableID = stock::tableID;
                    tbl_stock_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<stock::key, stock::value, stock::KeyComparator,
                                                             stock::ValueComparator, GradusMetadataLocal>>(
                            stockTableID, partitionID));
                } else {
                    LOG(INFO) << "Creating Gradus remote tables for partition " << partitionID;
                    auto warehouseTableID = warehouse::tableID;
                    tbl_warehouse_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<warehouse::key, warehouse::value, warehouse::KeyComparator,
                                                             warehouse::ValueComparator, GradusMetadataRemote>>(
                            warehouseTableID, partitionID));

                    auto districtTableID = district::tableID;
                    tbl_district_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<district::key, district::value, district::KeyComparator,
                                                             district::ValueComparator, GradusMetadataRemote>>(
                            districtTableID, partitionID));

                    auto customerTableID = customer::tableID;
                    tbl_customer_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<customer::key, customer::value, customer::KeyComparator,
                                                             customer::ValueComparator, GradusMetadataRemote>>(
                            customerTableID, partitionID));

                    auto customerNameIdxTableID = customer_name_idx::tableID;
                    tbl_customer_name_idx_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<customer_name_idx::key, customer_name_idx::value,
                                                             customer_name_idx::KeyComparator,
                                                             customer_name_idx::ValueComparator, GradusMetadataRemote>>(
                            customerNameIdxTableID, partitionID));

                    auto historyTableID = history::tableID;
                    tbl_history_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<history::key, history::value, history::KeyComparator,
                                                             history::ValueComparator, GradusMetadataRemote>>(
                            historyTableID, partitionID));

                    auto newOrderTableID = new_order::tableID;
                    tbl_new_order_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<new_order::key, new_order::value, new_order::KeyComparator,
                                                             new_order::ValueComparator, GradusMetadataRemote>>(
                            newOrderTableID, partitionID));

                    auto orderTableID = order::tableID;
                    tbl_order_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<order::key, order::value, order::KeyComparator,
                                                             order::ValueComparator, GradusMetadataRemote>>(
                            orderTableID, partitionID));

                    auto orderCustTableID = order_customer::tableID;
                    tbl_order_cust_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<order_customer::key, order_customer::value,
                                                             order_customer::KeyComparator,
                                                             order_customer::ValueComparator, GradusMetadataRemote>>(
                            orderCustTableID, partitionID));

                    auto orderLineTableID = order_line::tableID;
                    tbl_order_line_vec.push_back(
                        std::make_unique<
                            GradusBTreeOLCTable<order_line::key, order_line::value, order_line::KeyComparator,
                                                order_line::ValueComparator, GradusMetadataRemote>>(orderLineTableID,
                                                                                                    partitionID));

                    auto stockTableID = stock::tableID;
                    tbl_stock_vec.push_back(
                        std::make_unique<GradusBTreeOLCTable<stock::key, stock::value, stock::KeyComparator,
                                                             stock::ValueComparator, GradusMetadataRemote>>(
                            stockTableID, partitionID));
                }
                auto itemTableID = item::tableID;
                tbl_item_vec.push_back(
                    std::make_unique<GradusBTreeOLCTable<item::key, item::key, item::KeyComparator,
                                                         item::ValueComparator, GradusMetadataLocal>>(itemTableID, 0));
            }
        } else if (context.protocol == "TwoPLPasha") {
            for (auto partitionID = 0u; partitionID < partition_num; partitionID++) {
                auto warehouseTableID = warehouse::tableID;
                tbl_warehouse_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<warehouse::key, warehouse::value, warehouse::KeyComparator,
                                      warehouse::ValueComparator, std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        warehouseTableID, partitionID));

                auto districtTableID = district::tableID;
                tbl_district_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<district::key, district::value, district::KeyComparator,
                                      district::ValueComparator, std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        districtTableID, partitionID));

                auto customerTableID = customer::tableID;
                tbl_customer_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<customer::key, customer::value, customer::KeyComparator,
                                      customer::ValueComparator, std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        customerTableID, partitionID));

                auto customerNameIdxTableID = customer_name_idx::tableID;
                tbl_customer_name_idx_vec.push_back(
                    std::make_unique<TableBTreeOLC<customer_name_idx::key, customer_name_idx::value,
                                                   customer_name_idx::KeyComparator, customer_name_idx::ValueComparator,
                                                   std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        customerNameIdxTableID, partitionID));

                auto historyTableID = history::tableID;
                tbl_history_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<history::key, history::value, history::KeyComparator, history::ValueComparator,
                                      std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(historyTableID, partitionID));

                auto newOrderTableID = new_order::tableID;
                tbl_new_order_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<new_order::key, new_order::value, new_order::KeyComparator,
                                      new_order::ValueComparator, std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        newOrderTableID, partitionID));

                auto orderTableID = order::tableID;
                tbl_order_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<order::key, order::value, order::KeyComparator, order::ValueComparator,
                                      std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(orderTableID, partitionID));

                auto orderCustTableID = order_customer::tableID;
                tbl_order_cust_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<order_customer::key, order_customer::value, order_customer::KeyComparator,
                                      order_customer::ValueComparator, std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        orderCustTableID, partitionID));

                auto orderLineTableID = order_line::tableID;
                tbl_order_line_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<order_line::key, order_line::value, order_line::KeyComparator,
                                      order_line::ValueComparator, std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(
                        orderLineTableID, partitionID));

                auto stockTableID = stock::tableID;
                tbl_stock_vec.push_back(
                    std::make_unique<
                        TableBTreeOLC<stock::key, stock::value, stock::KeyComparator, stock::ValueComparator,
                                      std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(stockTableID, partitionID));
            }
            auto itemTableID = item::tableID;
            tbl_item_vec.push_back(
                std::make_unique<TableBTreeOLC<item::key, item::value, item::KeyComparator, item::ValueComparator,
                                               std::atomic<uint64_t>, MetaInitFuncTwoPLPasha>>(itemTableID, 0));
        } else {
            CHECK(false) << "protocol " << context.protocol << " not supported in tpcc benchmark.";
        }

        // there are 11 tables in tpcc
        tbl_vecs.resize(TPCC_TABLE_NUM);

        auto tFunc = [](std::unique_ptr<ITable>& table) { return table.get(); };

        std::transform(tbl_warehouse_vec.begin(), tbl_warehouse_vec.end(), std::back_inserter(tbl_vecs[0]), tFunc);
        std::transform(tbl_district_vec.begin(), tbl_district_vec.end(), std::back_inserter(tbl_vecs[1]), tFunc);
        std::transform(tbl_customer_vec.begin(), tbl_customer_vec.end(), std::back_inserter(tbl_vecs[2]), tFunc);
        std::transform(tbl_customer_name_idx_vec.begin(), tbl_customer_name_idx_vec.end(),
                       std::back_inserter(tbl_vecs[3]), tFunc);
        std::transform(tbl_history_vec.begin(), tbl_history_vec.end(), std::back_inserter(tbl_vecs[4]), tFunc);
        std::transform(tbl_new_order_vec.begin(), tbl_new_order_vec.end(), std::back_inserter(tbl_vecs[5]), tFunc);
        std::transform(tbl_order_vec.begin(), tbl_order_vec.end(), std::back_inserter(tbl_vecs[6]), tFunc);
        std::transform(tbl_order_cust_vec.begin(), tbl_order_cust_vec.end(), std::back_inserter(tbl_vecs[7]), tFunc);
        std::transform(tbl_order_line_vec.begin(), tbl_order_line_vec.end(), std::back_inserter(tbl_vecs[8]), tFunc);
        std::transform(tbl_item_vec.begin(), tbl_item_vec.end(), std::back_inserter(tbl_vecs[9]), tFunc);
        std::transform(tbl_stock_vec.begin(), tbl_stock_vec.end(), std::back_inserter(tbl_vecs[10]), tFunc);

        using std::placeholders::_1;
        initTables(
            "warehouse", [this, &context](std::size_t partitionID) { warehouseInit(context, partitionID); },
            partition_num, threads_num, partitioner.get());
        initTables(
            "district", [this, &context](std::size_t partitionID) { districtInit(context, partitionID); },
            partition_num, threads_num, partitioner.get());
        initTables(
            "customer", [this, &context](std::size_t partitionID) { customerInit(context, partitionID); },
            partition_num, threads_num, partitioner.get());
        initTables(
            "customer_name_idx",
            [this, &context](std::size_t partitionID) { customerNameIdxInit(context, partitionID); }, partition_num,
            threads_num, partitioner.get());
        initTables(
            "history", [this, &context](std::size_t partitionID) { historyInit(context, partitionID); }, partition_num,
            threads_num, partitioner.get());
        initTables(
            "new_order", [this, &context](std::size_t partitionID) { newOrderInit(context, partitionID); },
            partition_num, threads_num, partitioner.get());
        initTables(
            "order", [this, &context](std::size_t partitionID) { orderInit(context, partitionID); }, partition_num,
            threads_num, partitioner.get());
        initTables(
            "order_cust", [this, &context](std::size_t partitionID) { orderCustInit(context, partitionID); },
            partition_num, threads_num, partitioner.get());
        initTables(
            "order_line", [this, &context](std::size_t partitionID) { orderLineInit(context, partitionID); },
            partition_num, threads_num, partitioner.get());
        initTables(
            "item", [this, &context](std::size_t partitionID) { itemInit(context, partitionID); }, 1, 1, nullptr);
        initTables(
            "stock", [this, &context](std::size_t partitionID) { stockInit(context, partitionID); }, partition_num,
            threads_num, partitioner.get());

        LOG(INFO) << "Database initialized in "
                  << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now()
                                                                           - start_time)
                         .count()
                  << " milliseconds.";
    }

    void check_consistency(const ContextType& context) {
        DLOG(INFO) << "Checking database consistency...";
        auto partitioner = PartitionerFactory::create_partitioner(context.partitioner, context.coordinator_id,
                                                                  context.coordinator_num);

        // Consistency Condition 1
        // Entries in the WAREHOUSE and DISTRICT tables must satisfy the
        // relationship:
        //      W_YTD = sum(D_YTD)
        for (auto partitionID = 0u; partitionID < context.partition_num; partitionID++) {
            if (partitioner->is_partition_replicated_on_me(partitionID) == false) {
                continue;
            }

            // scan the warehouse table and get W_YTD
            ITable* warehouse_table = tbl_warehouse_vec[partitionID].get();
            warehouse::key wh_min_key = warehouse::key(0);
            warehouse::key wh_max_key = warehouse::key(INT32_MAX);
            std::vector<ITable::row_entity> warehouse_scan_results;

            auto warehouse_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                                bool is_last_tuple) -> bool {
                if (warehouse_table->compare_key(key, &wh_max_key) > 0)
                    return true;

                // testing is single-threaded, so it is fine to make this
                // assertion
                CHECK(warehouse_table->compare_key(key, &wh_min_key) >= 0);

                ITable::row_entity cur_row(key, warehouse_table->key_size(), meta_ptr, data_ptr,
                                           warehouse_table->value_size());
                warehouse_scan_results.push_back(cur_row);

                return false;
            };

            warehouse_table->scan(&wh_min_key, warehouse_scan_processor);

            // scan the district table and get sum(D_YTD)
            ITable* district_table = tbl_district_vec[partitionID].get();
            district::key district_min_key = district::key(0, 0);
            district::key district_max_key = district::key(INT32_MAX, INT32_MAX);
            std::vector<ITable::row_entity> district_scan_results;

            auto district_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                               bool is_last_tuple) -> bool {
                if (district_table->compare_key(key, &district_max_key) > 0)
                    return true;

                // testing is single-threaded, so it is fine to make this
                // assertion
                CHECK(district_table->compare_key(key, &district_min_key) >= 0);

                ITable::row_entity cur_row(key, district_table->key_size(), meta_ptr, data_ptr,
                                           district_table->value_size());
                district_scan_results.push_back(cur_row);

                return false;
            };

            district_table->scan(&district_min_key, district_scan_processor);

            // check consistency
            const auto warehouse_row = *reinterpret_cast<warehouse::value*>(warehouse_scan_results[0].data);
            float W_YTD = warehouse_row.W_YTD;

            float D_YTD_SUM = 0;
            for (auto i = 0u; i < district_scan_results.size(); i++) {
                const auto district_row = *reinterpret_cast<district::value*>(district_scan_results[i].data);
                D_YTD_SUM += district_row.D_YTD;
            }

            CHECK(W_YTD == D_YTD_SUM) << ": W_YTD = " << W_YTD << ", sum(D_YTD) = " << D_YTD_SUM;
        }

        // Consistency Condition 2 & 3 & 4
        // Entries in the DISTRICT, ORDER, and NEW-ORDER tables must satisfy the
        // relationship:
        //      D_NEXT_O_ID - 1 = max(O_ID) = max(NO_O_ID)
        // Entries in the NEW-ORDER table must satisfy the relationship:
        //      max(NO_O_ID) - min(NO_O_ID) + 1 = [number of rows in the
        //      NEW-ORDER table for this district]
        // Entries in the ORDER and ORDER-LINE tables must satisfy the
        // relationship:
        //      sum(O_OL_CNT) = [number of rows in the ORDER-LINE table for this
        //      district]
        for (auto partitionID = 0u; partitionID < context.partition_num; partitionID++) {
            if (partitioner->is_partition_replicated_on_me(partitionID) == false) {
                continue;
            }

            // scan the district table and get D_NEXT_O_ID
            ITable* district_table = tbl_district_vec[partitionID].get();
            district::key district_min_key = district::key(0, 0);
            district::key district_max_key = district::key(INT32_MAX, INT32_MAX);
            std::vector<ITable::row_entity> district_scan_results;

            auto district_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                               bool is_last_tuple) -> bool {
                if (district_table->compare_key(key, &district_max_key) > 0)
                    return true;

                // testing is single-threaded, so it is fine to make this
                // assertion
                CHECK(district_table->compare_key(key, &district_min_key) >= 0);

                ITable::row_entity cur_row(key, district_table->key_size(), meta_ptr, data_ptr,
                                           district_table->value_size());
                district_scan_results.push_back(cur_row);

                return false;
            };

            district_table->scan(&district_min_key, district_scan_processor);

            // scan the order table and get O_ID
            ITable* order_table = tbl_order_vec[partitionID].get();
            order::key order_min_key = order::key(0, 0, 0);
            order::key order_max_key = order::key(INT32_MAX, INT32_MAX, INT32_MAX);
            std::vector<ITable::row_entity> order_scan_results;

            auto order_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                            bool is_last_tuple) -> bool {
                if (order_table->compare_key(key, &order_max_key) > 0)
                    return true;

                // testing is single-threaded, so it is fine to make this
                // assertion
                CHECK(order_table->compare_key(key, &order_min_key) >= 0);

                ITable::row_entity cur_row(key, order_table->key_size(), meta_ptr, data_ptr, order_table->value_size());
                order_scan_results.push_back(cur_row);

                return false;
            };

            order_table->scan(&order_min_key, order_scan_processor);

            // scan the new_order table and get NO_O_ID
            ITable* new_order_table = tbl_new_order_vec[partitionID].get();
            new_order::key new_order_min_key = new_order::key(0, 0, 0);
            new_order::key new_order_max_key = new_order::key(INT32_MAX, INT32_MAX, INT32_MAX);
            std::vector<ITable::row_entity> new_order_scan_results;

            auto new_order_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                                bool is_last_tuple) -> bool {
                if (new_order_table->compare_key(key, &new_order_max_key) > 0)
                    return true;

                // testing is single-threaded, so it is fine to make this
                // assertion
                CHECK(new_order_table->compare_key(key, &new_order_min_key) >= 0);

                ITable::row_entity cur_row(key, new_order_table->key_size(), meta_ptr, data_ptr,
                                           new_order_table->value_size());
                new_order_scan_results.push_back(cur_row);

                return false;
            };

            new_order_table->scan(&new_order_min_key, new_order_scan_processor);

            // scan the order_line table and get NO_O_ID
            ITable* order_line_table = tbl_order_line_vec[partitionID].get();
            order_line::key order_line_min_key = order_line::key(0, 0, 0, 0);
            order_line::key order_line_max_key = order_line::key(INT32_MAX, INT32_MAX, INT32_MAX, INT8_MAX);
            std::vector<ITable::row_entity> order_line_scan_results;

            auto order_line_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                                 bool is_last_tuple) -> bool {
                if (order_line_table->compare_key(key, &order_line_max_key) > 0)
                    return true;

                // testing is single-threaded, so it is fine to make this
                // assertion
                CHECK(order_line_table->compare_key(key, &order_line_min_key) >= 0);

                ITable::row_entity cur_row(key, order_line_table->key_size(), meta_ptr, data_ptr,
                                           order_line_table->value_size());
                order_line_scan_results.push_back(cur_row);

                return false;
            };

            order_line_table->scan(&order_line_min_key, order_line_scan_processor);

            // check consistency
            uint64_t D_NEXT_O_ID_vec[DISTRICT_PER_WAREHOUSE] = {0};
            uint64_t max_O_ID_vec[DISTRICT_PER_WAREHOUSE] = {0};
            uint64_t max_NO_O_ID_vec[DISTRICT_PER_WAREHOUSE] = {0};
            uint64_t min_NO_O_ID_vec[DISTRICT_PER_WAREHOUSE] = {0};
            uint64_t sum_OL_CNT_vec[DISTRICT_PER_WAREHOUSE] = {0};
            uint64_t new_order_len_vec[DISTRICT_PER_WAREHOUSE] = {0};
            uint64_t order_line_len_vec[DISTRICT_PER_WAREHOUSE] = {0};

            for (int i = 0; i < DISTRICT_PER_WAREHOUSE; i++) {
                min_NO_O_ID_vec[i] = INT32_MAX;
            }

            for (int i = 0; i < district_scan_results.size(); i++) {
                const auto district_row = *reinterpret_cast<district::value*>(district_scan_results[i].data);
                D_NEXT_O_ID_vec[i] = district_row.D_NEXT_O_ID;
            }

            for (int i = 0; i < order_scan_results.size(); i++) {
                const auto order_key = *reinterpret_cast<order::key*>(order_scan_results[i].key);
                const auto order_value = *reinterpret_cast<order::value*>(order_scan_results[i].data);
                if (order_key.O_D_ID == 0 || order_key.O_D_ID == INT32_MAX) {
                    continue;
                }
                CHECK(order_key.O_D_ID >= 1 && order_key.O_D_ID <= 10);
                const uint64_t cur_district_index = order_key.O_D_ID - 1;
                if (order_key.O_ID > max_O_ID_vec[cur_district_index]) {
                    max_O_ID_vec[cur_district_index] = order_key.O_ID;
                }
                sum_OL_CNT_vec[cur_district_index] += order_value.O_OL_CNT;
            }

            for (int i = 0; i < new_order_scan_results.size(); i++) {
                const auto new_order_key = *reinterpret_cast<new_order::key*>(new_order_scan_results[i].key);
                if (new_order_key.NO_D_ID == 0 || new_order_key.NO_D_ID == INT32_MAX) {
                    continue;
                }
                CHECK(new_order_key.NO_D_ID >= 1 && new_order_key.NO_D_ID <= 10);
                const uint64_t cur_district_index = new_order_key.NO_D_ID - 1;
                if (new_order_key.NO_O_ID > max_NO_O_ID_vec[cur_district_index]) {
                    max_NO_O_ID_vec[cur_district_index] = new_order_key.NO_O_ID;
                }
                if (new_order_key.NO_O_ID < min_NO_O_ID_vec[cur_district_index]) {
                    min_NO_O_ID_vec[cur_district_index] = new_order_key.NO_O_ID;
                }
                new_order_len_vec[cur_district_index]++;
            }

            for (int i = 0; i < order_line_scan_results.size(); i++) {
                const auto order_line_key = *reinterpret_cast<order_line::key*>(order_line_scan_results[i].key);
                if (order_line_key.OL_D_ID == 0 || order_line_key.OL_D_ID == INT32_MAX) {
                    continue;
                }
                CHECK(order_line_key.OL_D_ID >= 1 && order_line_key.OL_D_ID <= 10);
                const uint64_t cur_district_index = order_line_key.OL_D_ID - 1;
                order_line_len_vec[cur_district_index]++;
            }

            for (int i = 0; i < DISTRICT_PER_WAREHOUSE; i++) {
                CHECK(D_NEXT_O_ID_vec[i] == max_O_ID_vec[i] + 1)
                    << "D_NEXT_O_ID_vec[" << i << "] = " << D_NEXT_O_ID_vec[i] << ", max_O_ID_vec[" << i
                    << "] = " << max_O_ID_vec[i] << ", max_NO_O_ID_vec[" << i << "] = " << max_NO_O_ID_vec[i];
                CHECK(D_NEXT_O_ID_vec[i] == max_NO_O_ID_vec[i] + 1)
                    << "D_NEXT_O_ID_vec[" << i << "] = " << D_NEXT_O_ID_vec[i] << ", max_O_ID_vec[" << i
                    << "] = " << max_O_ID_vec[i] << ", max_NO_O_ID_vec[" << i << "] = " << max_NO_O_ID_vec[i];
                CHECK((max_NO_O_ID_vec[i] - min_NO_O_ID_vec[i] + 1) == new_order_len_vec[i])
                    << "max_NO_O_ID_vec[" << i << "] = " << max_NO_O_ID_vec[i] << ", min_NO_O_ID_vec[" << i
                    << "] = " << min_NO_O_ID_vec[i] << ", new_order_len_vec[" << i << "] = " << new_order_len_vec[i];
                CHECK(sum_OL_CNT_vec[i] == order_line_len_vec[i])
                    << "sum_OL_CNT_vec[" << i << "] = " << sum_OL_CNT_vec[i] << ", order_line_len_vec[" << i
                    << "] = " << order_line_len_vec[i];
            }
        }

        LOG(INFO) << "TPC-C consistency check passed!";
    }

    template <class InitFunc>
    void initTables(const std::string& name, InitFunc initFunc, std::size_t partitionNum, std::size_t threadsNum,
                    Partitioner* partitioner) {
        LOG(INFO) << "Initializing " << name;
        std::vector<int> all_parts;

        for (auto i = 0u; i < partitionNum; i++) {
            if (partitioner == nullptr || partitioner->is_partition_replicated_on_me(i)) {
                all_parts.push_back(i);
            }
        }

        auto now = std::chrono::steady_clock::now();

        for (auto threadID = 0u; threadID < threadsNum; threadID++) {
            for (auto i = threadID; i < all_parts.size(); i += threadsNum) {
                auto partitionID = all_parts[i];
                initFunc(partitionID);
            }
        }

        LOG(INFO)
            << name << " initialization finished in "
            << std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - now).count()
            << " milliseconds.";
    }

    void apply_operation(const Operation& operation) {
        Decoder dec(operation.data);
        bool is_neworder;
        dec >> is_neworder;

        if (is_neworder) {
            // district
            auto districtTableID = district::tableID;
            district::key district_key;
            dec >> district_key.D_W_ID >> district_key.D_ID;

            auto row = tbl_district_vec[district_key.D_W_ID - 1]->search(&district_key);
            MetaDataType& tid = *static_cast<MetaDataType*>(std::get<0>(row));
            tid.store(operation.tid);
            district::value& district_value = *static_cast<district::value*>(std::get<1>(row));
            dec >> district_value.D_NEXT_O_ID;

            // stock
            auto stockTableID = stock::tableID;
            while (dec.size() > 0) {
                stock::key stock_key;
                dec >> stock_key.S_W_ID >> stock_key.S_I_ID;

                auto row = tbl_stock_vec[stock_key.S_W_ID - 1]->search(&stock_key);
                MetaDataType& tid = *static_cast<MetaDataType*>(std::get<0>(row));
                tid.store(operation.tid);
                stock::value& stock_value = *static_cast<stock::value*>(std::get<1>(row));

                dec >> stock_value.S_QUANTITY >> stock_value.S_YTD >> stock_value.S_ORDER_CNT
                    >> stock_value.S_REMOTE_CNT;
            }
        } else {
            {
                // warehouse
                auto warehouseTableID = warehouse::tableID;
                warehouse::key warehouse_key;
                dec >> warehouse_key.W_ID;

                auto row = tbl_warehouse_vec[warehouse_key.W_ID - 1]->search(&warehouse_key);
                MetaDataType& tid = *static_cast<MetaDataType*>(std::get<0>(row));
                tid.store(operation.tid);

                warehouse::value& warehouse_value = *static_cast<warehouse::value*>(std::get<1>(row));

                dec >> warehouse_value.W_YTD;
            }

            {
                // district
                auto districtTableID = district::tableID;
                district::key district_key;
                dec >> district_key.D_W_ID >> district_key.D_ID;

                auto row = tbl_district_vec[district_key.D_W_ID - 1]->search(&district_key);
                MetaDataType& tid = *static_cast<MetaDataType*>(std::get<0>(row));
                tid.store(operation.tid);

                district::value& district_value = *static_cast<district::value*>(std::get<1>(row));

                dec >> district_value.D_YTD;
            }

            {
                // custoemer
                auto customerTableID = customer::tableID;
                customer::key customer_key;
                dec >> customer_key.C_W_ID >> customer_key.C_D_ID >> customer_key.C_ID;

                auto row = tbl_customer_vec[customer_key.C_W_ID - 1]->search(&customer_key);
                MetaDataType& tid = *static_cast<MetaDataType*>(std::get<0>(row));
                tid.store(operation.tid);

                customer::value& customer_value = *static_cast<customer::value*>(std::get<1>(row));

                char C_DATA[501];
                const char* old_C_DATA = customer_value.C_DATA.c_str();
                uint32_t total_written;
                dec >> total_written;
                dec.read_n_bytes(C_DATA, total_written);
                std::memcpy(C_DATA + total_written, old_C_DATA, 500 - total_written);
                C_DATA[500] = 0;
                customer_value.C_DATA.assign(C_DATA);

                dec >> customer_value.C_BALANCE >> customer_value.C_YTD_PAYMENT >> customer_value.C_PAYMENT_CNT;
            }
        }
    }

    void start_checkpoint_process(const std::vector<int>& partitions) {
        static thread_local std::vector<char> checkpoint_buffer;
        checkpoint_buffer.reserve(8 * 1024 * 1024);
        const std::size_t write_buffer_threshold = 128 * 1024;
        for (auto partitionID : partitions) {
            for (std::size_t i = 0; i < tbl_vecs.size(); ++i) {
                if (i == 3 || i == 8)
                    continue; // No need to checkpoint readonly
                              // customer_name_idx / item_table
                ITable* table = find_table(i, partitionID);
                table->turn_on_cow();
                threadpools[partitionID % 6]->enqueue([this, write_buffer_threshold, table]() {
                    table->dump_copy(
                        [&, this, table](const void* k, const void* v) {
                            std::size_t size_needed = table->key_size();
                            auto write_idx = checkpoint_buffer.size();
                            checkpoint_buffer.resize(size_needed + checkpoint_buffer.size());
                            memcpy(&checkpoint_buffer[write_idx], (const char*)k, table->key_size());

                            size_needed = table->value_size();
                            write_idx = checkpoint_buffer.size();
                            checkpoint_buffer.resize(size_needed + checkpoint_buffer.size());
                            memcpy(&checkpoint_buffer[write_idx], (const char*)v, table->value_size());
                        },
                        [&, this, write_buffer_threshold,
                         table]() { // Called when the table is unlocked
                            if (checkpoint_buffer.size() >= write_buffer_threshold) {
                                this->checkpoint_file_writer->write(&checkpoint_buffer[0], checkpoint_buffer.size(),
                                                                    false, std::chrono::steady_clock::now());
                                checkpoint_buffer.clear();
                            }
                            // checkpoint_buffer.clear();
                        });
                });
            }
        }
    }

    bool checkpoint_work_finished(const std::vector<int>& partitions) {
        for (auto partitionID : partitions) {
            for (std::size_t i = 0; i < tbl_vecs.size(); ++i) {
                if (i == 3 || i == 8)
                    continue; // No need to checkpoint readonly
                              // customer_name_idx / item_table
                ITable* table = find_table(i, partitionID);
                if (table->cow_dump_finished() == false)
                    return false;
            }
        }
        return true;
    }

    void stop_checkpoint_process(const std::vector<int>& partitions) {
        for (auto partitionID : partitions) {
            for (std::size_t i = 0; i < tbl_vecs.size(); ++i) {
                if (i == 3 || i == 8)
                    continue; // No need to checkpoint readonly
                              // customer_name_idx / item_table
                ITable* table = find_table(i, partitionID);
                auto cleanup_work = table->turn_off_cow();
                threadpools[partitionID % 6]->enqueue(cleanup_work);
            }
        }
    }

    ~Database() {
        for (size_t i = 0; i < threadpools.size(); ++i) {
            delete threadpools[i];
        }
    }

    std::vector<std::vector<CXLTableBase*>>& create_or_retrieve_cxl_tables(const ContextType& context) {
        std::size_t coordinator_id = context.coordinator_id;
        std::size_t partitionNum = context.partition_num;
        std::size_t table_num_per_partition = get_table_num_per_partition();
        std::size_t total_table_num = table_num_per_partition * partitionNum;

        cxl_tbl_vecs.resize(table_num_per_partition);

        if (coordinator_id == 0) {
            // host 0 is responsible for creating the CXL tables
            boost::interprocess::offset_ptr<void>* cxl_table_ptrs =
                reinterpret_cast<boost::interprocess::offset_ptr<void>*>(cxl_memory.cxlalloc_malloc_wrapper(
                    sizeof(boost::interprocess::offset_ptr<void>) * total_table_num, CXLMemory::INDEX_ALLOCATION));

            auto customerTableID = customer::tableID;
            cxl_tbl_vecs[customerTableID].resize(partitionNum);
            auto customer_cxl_btreetables =
                reinterpret_cast<CXLTableBTreeOLC<customer::key, customer::KeyComparator>::CXLBTree*>(
                    cxl_memory.cxlalloc_malloc_wrapper(
                        sizeof(CXLTableBTreeOLC<customer::key, customer::KeyComparator>::CXLBTree) * partitionNum,
                        CXLMemory::INDEX_ALLOCATION));
            for (int i = 0; i < partitionNum; i++) {
                auto cxl_table = &customer_cxl_btreetables[i];
                new (cxl_table) CXLTableBTreeOLC<customer::key, customer::KeyComparator>::CXLBTree();
                cxl_table_ptrs[customerTableID * partitionNum + i] = reinterpret_cast<void*>(cxl_table);
                cxl_tbl_vecs[customerTableID][i] = new CXLTableBTreeOLC<customer::key, customer::KeyComparator>(
                    cxl_table, customerTableID, i, context);
            }

            auto stockTableID = stock::tableID;
            cxl_tbl_vecs[stockTableID].resize(partitionNum);
            auto stock_cxl_btreetables =
                reinterpret_cast<CXLTableBTreeOLC<stock::key, stock::KeyComparator>::CXLBTree*>(
                    cxl_memory.cxlalloc_malloc_wrapper(
                        sizeof(CXLTableBTreeOLC<stock::key, stock::KeyComparator>::CXLBTree) * partitionNum,
                        CXLMemory::INDEX_ALLOCATION));
            for (int i = 0; i < partitionNum; i++) {
                auto cxl_table = &stock_cxl_btreetables[i];
                new (cxl_table) CXLTableBTreeOLC<stock::key, stock::KeyComparator>::CXLBTree();
                cxl_table_ptrs[stockTableID * partitionNum + i] = reinterpret_cast<void*>(cxl_table);
                cxl_tbl_vecs[stockTableID][i] =
                    new CXLTableBTreeOLC<stock::key, stock::KeyComparator>(cxl_table, stockTableID, i, context);
            }

            CXLMemory::commit_shared_data_initialization(CXLMemory::cxl_data_migration_root_index, cxl_table_ptrs);
            LOG(INFO) << "TPCC initializes data migration metadata";
        } else {
            // other hosts wait and retrieve the CXL tables
            void* tmp = nullptr;
            CXLMemory::wait_and_retrieve_cxl_shared_data(CXLMemory::cxl_data_migration_root_index, tmp);
            boost::interprocess::offset_ptr<void>* cxl_table_ptrs =
                reinterpret_cast<boost::interprocess::offset_ptr<void>*>(tmp);

            auto customerTableID = customer::tableID;
            cxl_tbl_vecs[customerTableID].resize(partitionNum);
            for (int i = 0; i < partitionNum; i++) {
                auto cxl_table = reinterpret_cast<CXLTableBTreeOLC<customer::key, customer::KeyComparator>::CXLBTree*>(
                    cxl_table_ptrs[customerTableID * partitionNum + i].get());
                cxl_tbl_vecs[customerTableID][i] = new CXLTableBTreeOLC<customer::key, customer::KeyComparator>(
                    cxl_table, customerTableID, i, context);
            }

            auto stockTableID = stock::tableID;
            cxl_tbl_vecs[stockTableID].resize(partitionNum);
            for (int i = 0; i < partitionNum; i++) {
                auto cxl_table = reinterpret_cast<CXLTableBTreeOLC<stock::key, stock::KeyComparator>::CXLBTree*>(
                    cxl_table_ptrs[stockTableID * partitionNum + i].get());
                cxl_tbl_vecs[stockTableID][i] =
                    new CXLTableBTreeOLC<stock::key, stock::KeyComparator>(cxl_table, stockTableID, i, context);
            }

            LOG(INFO) << "TPCC retrieves data migration metadata";
        }

        return cxl_tbl_vecs;
    }

    void move_all_tables_into_cxl(
        std::function<migration_result(ITable*, const void*, std::tuple<void*, void*>&, bool)> move_in_func) {
        // disabled for now
        CHECK(0);
    }

    void move_non_part_tables_into_cxl(
        std::function<migration_result(ITable*, const void*, std::tuple<void*, void*>&, bool)> move_in_func) {
        // customer ID
        for (int i = 0; i < tbl_customer_vec.size(); i++) {
            tbl_customer_vec[i]->move_all_into_cxl(move_in_func);
        }

        // stock
        for (int i = 0; i < tbl_stock_vec.size(); i++) {
            tbl_stock_vec[i]->move_all_into_cxl(move_in_func);
        }
    }

    std::size_t get_total_table_num() {
        std::size_t table_num = 0;
        for (int i = 0; i < tbl_vecs.size(); i++) {
            LOG(INFO) << "table " << i << " = " << tbl_vecs[i].size();
            table_num += tbl_vecs[i].size();
        }
        return table_num;
    }

    std::size_t get_table_num_per_partition() { return TPCC_TABLE_NUM; }

    ITable* find_table(std::size_t table_id, std::size_t partition_id) const {
        DCHECK(table_id < tbl_vecs.size());
        DCHECK(partition_id < tbl_vecs[table_id].size());
        return tbl_vecs[table_id][partition_id];
    }

    ITable* tbl_warehouse(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_warehouse_vec.size());
        return tbl_warehouse_vec[partition_id].get();
    }

    ITable* tbl_district(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_district_vec.size());
        return tbl_district_vec[partition_id].get();
    }

    ITable* tbl_customer(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_customer_vec.size());
        return tbl_customer_vec[partition_id].get();
    }

    ITable* tbl_customer_name_idx(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_customer_name_idx_vec.size());
        return tbl_customer_name_idx_vec[partition_id].get();
    }

    ITable* tbl_history(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_history_vec.size());
        return tbl_history_vec[partition_id].get();
    }

    ITable* tbl_new_order(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_new_order_vec.size());
        return tbl_new_order_vec[partition_id].get();
    }

    ITable* tbl_order(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_order_vec.size());
        return tbl_order_vec[partition_id].get();
    }

    ITable* tbl_order_line(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_order_line_vec.size());
        return tbl_order_line_vec[partition_id].get();
    }

    ITable* tbl_item(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_item_vec.size());
        return tbl_item_vec[partition_id].get();
    }

    ITable* tbl_stock(std::size_t partition_id) const {
        DCHECK(partition_id < tbl_stock_vec.size());
        return tbl_stock_vec[partition_id].get();
    }

  private:
    void warehouseInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_warehouse_vec[partitionID].get();

        int32_t W_ID = context.get_key_by_partition_id(partitionID);
        warehouse::key key(W_ID); // partitionID is from 0, W_ID is from 1

        warehouse::value value(random.a_string(6, 10), random.a_string(10, 20), random.a_string(10, 20),
                               random.a_string(10, 20), random.a_string(2, 2), random.rand_zip(),
                               static_cast<float>(random.uniform_dist(0, 2000)) / 10000, 30000);

        bool success = table->insert(&key, &value);
        CHECK(success == true);
    }

    void districtInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_district_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        int32_t D_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            district::key key(D_W_ID, i);

            district::value value(random.a_string(6, 10), random.a_string(10, 20), random.a_string(10, 20),
                                  random.a_string(10, 20), random.a_string(2, 2), random.rand_zip(),
                                  static_cast<float>(random.uniform_dist(0, 2000)) / 10000, 3000, 3001);

            bool success = table->insert(&key, &value);
            CHECK(success == true);
        }
    }

    void customerInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_customer_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the CUSTOMER table
        int32_t C_W_ID = context.get_key_by_partition_id(partitionID);

        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 1; j <= CUSTOMER_PER_DISTRICT; j++) {
                customer::key key(C_W_ID, i, j);

                customer::value value(
                    random.a_string(8, 16), "OE",
                    random.rand_last_name(j <= 1000 ? j - 1 : random.non_uniform_distribution(255, 0, 999)),
                    random.a_string(10, 20), random.a_string(10, 20), random.a_string(10, 20), random.a_string(2, 2),
                    random.rand_zip(), random.n_string(16, 16), Time::now(),
                    random.uniform_dist(1, 10) == 1 ? "BC" : "GC", 50000,
                    static_cast<float>(random.uniform_dist(0, 5000)) / 10000, -10, 10, 1, 1, random.a_string(300, 500));

                bool success = table->insert(&key, &value);
                CHECK(success == true);
            }
        }
    }

    void customerNameIdxInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_customer_name_idx_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the CUSTOMER table

        ITable* customer_table = find_table(customer::tableID, partitionID);

        std::unordered_map<FixedString<16>, std::vector<std::pair<FixedString<16>, int32_t>>>
            last_name_to_first_names_and_c_ids;

        int32_t C_W_ID = context.get_key_by_partition_id(partitionID);

        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 1; j <= CUSTOMER_PER_DISTRICT; j++) {
                customer::key customer_key(C_W_ID, i, j);

                // no concurrent write, it is ok to read without validation on
                // MetaDataType
                const customer::value& customer_value =
                    *static_cast<customer::value*>(customer_table->search_value(&customer_key));
                last_name_to_first_names_and_c_ids[customer_value.C_LAST].push_back(
                    std::make_pair(customer_value.C_FIRST, customer_key.C_ID));
            }

            for (auto it = last_name_to_first_names_and_c_ids.begin(); it != last_name_to_first_names_and_c_ids.end();
                 it++) {
                auto& v = it->second;
                std::sort(v.begin(), v.end());

                // insert ceiling(n/2) to customer_last_name_idx, n starts from
                // 1
                customer_name_idx::key cni_key(partitionID + 1, i, it->first);
                customer_name_idx::value cni_value(v[(v.size() - 1) / 2].second);
                bool success = table->insert(&cni_key, &cni_value);
                CHECK(success == true);
            }
        }
    }

    void historyInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_history_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the CUSTOMER table
        // For each row in the CUSTOMER table, 1 row in the HISTORY table
        int32_t H_W_ID = context.get_key_by_partition_id(partitionID);

        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 1; j <= CUSTOMER_PER_DISTRICT; j++) {
                history::key key(H_W_ID, i, H_W_ID, i, j, Time::now());

                history::value value(10, random.a_string(12, 24));

                bool success = table->insert(&key, &value);
                CHECK(success == true);
            }
        }

        // insert a max key that represents the upper bound (for next-key
        // locking)
        history::key max_key(INT32_MAX, INT32_MAX, INT32_MAX, INT32_MAX, INT32_MAX, INT64_MAX);
        history::value dummy_value;
        bool success = table->insert(&max_key, &dummy_value);
        CHECK(success == true);
    }

    void newOrderInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_new_order_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the ORDER table
        // For each row in the ORDER table from 2101 to 3000, 1 row in the
        // NEW_ORDER table
        int32_t NO_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 2101; j <= 3000; j++) {
                new_order::key key(NO_W_ID, i, j);

                new_order::value value;

                bool success = table->insert(&key, &value);
                CHECK(success == true);
            }
        }

        // test correctness
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 2101; j <= 3000; j++) {
                new_order::key min_key(NO_W_ID, i, 0);
                new_order::key max_key(NO_W_ID, i, MAX_ORDER_ID);
                std::vector<ITable::row_entity> new_order_scan_results;

                auto local_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                                bool is_last_tuple) -> bool {
                    if (table->compare_key(key, &max_key) > 0)
                        return true;

                    // testing is single-threaded, so it is fine to make this
                    // assertion
                    CHECK(table->compare_key(key, &min_key) >= 0);

                    ITable::row_entity cur_row(key, table->key_size(), meta_ptr, data_ptr, table->value_size());
                    new_order_scan_results.push_back(cur_row);

                    return false;
                };

                table->scan(&min_key, local_scan_processor);
                CHECK(new_order_scan_results.size() == 900);

                const auto oldest_undelivered_order_key =
                    *reinterpret_cast<new_order::key*>(new_order_scan_results[0].key);
                CHECK(oldest_undelivered_order_key.NO_O_ID == 2101);
            }
        }
        DLOG(INFO) << "new_order table initialization correctness check passed!";

        // insert a max key that represents the upper bound (for next-key
        // locking)
        new_order::key max_key(INT32_MAX, INT32_MAX, INT32_MAX);
        new_order::value dummy_value;
        bool success = table->insert(&max_key, &dummy_value);
        CHECK(success == true);
    }

    void orderInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_order_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the ORDER table

        std::vector<int> perm;

        for (int i = 1; i <= CUSTOMER_PER_DISTRICT; i++) {
            perm.push_back(i);
        }
        int32_t O_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            std::shuffle(perm.begin(), perm.end(), std::default_random_engine());

            for (int j = 1; j <= ORDER_PER_DISTRICT; j++) {
                order::key key(O_W_ID, i, j);

                order::value value(perm[j - 1], Time::now(), key.O_ID < 2101 ? random.uniform_dist(1, 10) : 0,
                                   random.uniform_dist(MIN_ORDER_LINE_PER_ORDER, MAX_ORDER_LINE_PER_ORDER), true);

                bool success = table->insert(&key, &value);
                CHECK(success == true);
            }
        }

        // insert a max key that represents the upper bound (for next-key
        // locking)
        order::key max_key(INT32_MAX, INT32_MAX, INT32_MAX);
        order::value dummy_value;
        bool success = table->insert(&max_key, &dummy_value);
        CHECK(success == true);
    }

    void orderCustInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_order_cust_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the ORDER table

        ITable* order_table = find_table(order::tableID, partitionID);
        int32_t O_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 1; j <= ORDER_PER_DISTRICT; j++) {
                order::key order_key(O_W_ID, i, j);

                // no concurrent write, it is ok to read without validation on
                // MetaDataType
                const order::value& order_value = *static_cast<order::value*>(order_table->search_value(&order_key));

                order_customer::key order_cust_key(O_W_ID, i, order_value.O_C_ID, j);

                bool success = table->insert(&order_cust_key, &order_value);
                CHECK(success == true);
            }
        }

        // insert a max key that represents the upper bound (for next-key
        // locking)
        order_customer::key max_key(INT32_MAX, INT32_MAX, INT32_MAX, INT32_MAX);
        order::value dummy_value;
        bool success = table->insert(&max_key, &dummy_value);
        CHECK(success == true);

        // test correctness
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 1; j <= CUSTOMER_PER_DISTRICT; j++) {
                order_customer::key min_order_customer_key(O_W_ID, i, j, 0);
                order_customer::key max_order_customer_key(O_W_ID, i, j, MAX_ORDER_ID);
                std::vector<ITable::row_entity> order_customer_scan_results;

                auto local_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                                bool is_last_tuple) -> bool {
                    if (table->compare_key(key, &max_order_customer_key) > 0)
                        return true;

                    // testing is single-threaded, so it is fine to make this
                    // assertion
                    CHECK(table->compare_key(key, &min_order_customer_key) >= 0);

                    ITable::row_entity cur_row(key, table->key_size(), meta_ptr, data_ptr, table->value_size());
                    order_customer_scan_results.push_back(cur_row);

                    return false;
                };

                table->scan(&min_order_customer_key, local_scan_processor);
                CHECK(order_customer_scan_results.size() == 1) << "Actual size: " << order_customer_scan_results.size() << ", D_W_ID: " << O_W_ID << ", D_ID: " << i << ", C_ID: " << j;
            }
        }
        DLOG(INFO) << "order_customer table initialization correctness check passed!";
    }

    void orderLineInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_order_line_vec[partitionID].get();

        // For each row in the WAREHOUSE table, 10 rows in the DISTRICT table
        // For each row in the DISTRICT table, 3,000 rows in the ORDER table
        // For each row in the ORDER table, O_OL_CNT rows in the ORDER_LINE
        // table

        ITable* order_table = find_table(order::tableID, partitionID);

        int32_t O_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            order::key order_key(O_W_ID, i, 0);

            for (int j = 1; j <= ORDER_PER_DISTRICT; j++) {
                order_key.O_ID = j;

                // no concurrent write, it is ok to read without validation on
                // MetaDataType
                const order::value& order_value = *static_cast<order::value*>(order_table->search_value(&order_key));

                for (int k = 1; k <= order_value.O_OL_CNT; k++) {
                    order_line::key key(O_W_ID, i, j, k);
                    order_line::value value(
                        random.uniform_dist(1, 100000), O_W_ID, key.OL_O_ID < 2101 ? order_value.O_ENTRY_D : 0, 5,
                        key.OL_O_ID < 2101 ? 0 : static_cast<float>(random.uniform_dist(1, 999999)) / 100,
                        random.a_string(24, 24));
                    bool success = table->insert(&key, &value);
                    CHECK(success == true);
                }
            }
        }

        // insert a max key that represents the upper bound (for next-key
        // locking)
        order_line::key max_key(INT32_MAX, INT32_MAX, INT32_MAX, INT8_MAX);
        order_line::value dummy_value;
        bool success = table->insert(&max_key, &dummy_value);
        CHECK(success == true);

        // test correctness
        int32_t OL_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= DISTRICT_PER_WAREHOUSE; i++) {
            for (int j = 1; j <= ORDER_PER_DISTRICT; j++) {
                order_line::key min_order_line_key(OL_W_ID, i, j, 1);
                order_line::key max_order_line_key = order_line::key(OL_W_ID, i, j, MAX_ORDER_LINE_PER_ORDER);
                std::vector<ITable::row_entity> order_line_scan_results;

                auto local_scan_processor = [&](const void* key, void* meta_ptr, void* data_ptr,
                                                bool is_last_tuple) -> bool {
                    if (table->compare_key(key, &max_order_line_key) > 0)
                        return true;

                    // testing is single-threaded, so it is fine to make this
                    // assertion
                    CHECK(table->compare_key(key, &min_order_line_key) >= 0);

                    ITable::row_entity cur_row(key, table->key_size(), meta_ptr, data_ptr, table->value_size());
                    order_line_scan_results.push_back(cur_row);

                    return false;
                };

                table->scan(&min_order_line_key, local_scan_processor);
                CHECK(order_line_scan_results.size() >= MIN_ORDER_LINE_PER_ORDER
                      && order_line_scan_results.size() <= MAX_ORDER_LINE_PER_ORDER);
            }
        }
        DLOG(INFO) << "order_line table initialization correctness check passed!";
    }

    void itemInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_item_vec[partitionID].get();

        std::string i_original = "ORIGINAL";

        // 100,000 rows in the ITEM table

        for (int i = 1; i <= ITEM_NUM; i++) {
            item::key key(i);
            std::string i_data = random.a_string(26, 50);
            /*
                For 10% of the rows, selected at random,
                the string "ORIGINAL" must be held by 8 consecutive characters
               starting at a random position within I_DATA
            */
            if (random.uniform_dist(1, 10) == 1) {
                int pos = random.uniform_dist(0, i_data.length() - i_original.length());
                std::copy(i_original.begin(), i_original.end(), i_data.begin() + pos);
            }
            item::value value(random.uniform_dist(1, 10000), random.a_string(14, 24), random.uniform_dist(1, 100),
                              i_data);

            bool success = table->insert(&key, &value);
            CHECK(success == true);
        }

        // insert a max key that represents the upper bound (for next-key
        // locking)
        item::key max_key;
        item::value dummy_value;
        max_key.I_ID = INT32_MAX;
        bool success = table->insert(&max_key, &dummy_value);
        CHECK(success == true);
    }

    void stockInit(const Context& context, std::size_t partitionID) {
        Random random;
        ITable* table = tbl_stock_vec[partitionID].get();

        std::string s_original = "ORIGINAL";

        // For each row in the WAREHOUSE table, 100,000 rows in the STOCK table
        int32_t S_W_ID = context.get_key_by_partition_id(partitionID);
        for (int i = 1; i <= STOCK_PER_WAREHOUSE; i++) {
            stock::key key(S_W_ID, i);
            /*
             For 10% of the rows, selected at random,
             the string "ORIGINAL" must be held by 8 consecutive characters
             starting at a random position within S_DATA
             */

            std::string s_data = random.a_string(26, 40);

            if (random.uniform_dist(1, 10) == 1) {
                int pos = random.uniform_dist(0, s_data.length() - s_original.length());
                std::copy(s_original.begin(), s_original.end(), s_data.begin() + pos);
            }
            stock::value value(random.uniform_dist(10, 100), random.a_string(24, 24), random.a_string(24, 24),
                               random.a_string(24, 24), random.a_string(24, 24), random.a_string(24, 24),
                               random.a_string(24, 24), random.a_string(24, 24), random.a_string(24, 24),
                               random.a_string(24, 24), random.a_string(24, 24), 0, 0, 0, s_data);

            bool success = table->insert(&key, &value);
            CHECK(success == true);
        }
    }

  public:
    // for correctness test
    std::atomic<uint64_t> global_total_commit{0};

  private:
    static constexpr uint64_t cxl_hashtable_bkt_cnt = 50000;

    std::vector<ThreadPool*> threadpools;
    WALLogger* checkpoint_file_writer = nullptr;

    std::vector<std::vector<ITable*>> tbl_vecs;

    std::vector<std::unique_ptr<ITable>> tbl_warehouse_vec;
    std::vector<std::unique_ptr<ITable>> tbl_district_vec;
    std::vector<std::unique_ptr<ITable>> tbl_customer_vec;
    std::vector<std::unique_ptr<ITable>> tbl_customer_name_idx_vec;
    std::vector<std::unique_ptr<ITable>> tbl_history_vec;
    std::vector<std::unique_ptr<ITable>> tbl_new_order_vec;
    std::vector<std::unique_ptr<ITable>> tbl_order_vec;
    std::vector<std::unique_ptr<ITable>> tbl_order_cust_vec;
    std::vector<std::unique_ptr<ITable>> tbl_order_line_vec;
    std::vector<std::unique_ptr<ITable>> tbl_item_vec;
    std::vector<std::unique_ptr<ITable>> tbl_stock_vec;

    std::vector<std::vector<CXLTableBase*>> cxl_tbl_vecs;

    static constexpr int TPCC_TABLE_NUM = 11;
};
} // namespace tpcc
} // namespace star
