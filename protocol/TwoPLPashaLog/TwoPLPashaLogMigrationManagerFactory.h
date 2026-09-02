//
// Created by Yi Lu on 9/7/18.
//

#pragma once

#include <string>

#include "protocol/Pasha/MigrationManager.h"
#include "protocol/Pasha/PolicyClock.h"
#include "protocol/Pasha/PolicyEagerly.h"
#include "protocol/Pasha/PolicyFIFO.h"
#include "protocol/Pasha/PolicyLRU.h"
#include "protocol/Pasha/PolicyNoMoveOut.h"

#include "protocol/TwoPLPashaLog/TwoPLPashaLogHelper.h"

namespace star {

class TwoPLPashaLogMigrationManagerFactory {
  public:
    static MigrationManager* create_migration_manager(const std::string& protocol,
                                                      const std::string& migration_policy,
                                                      uint64_t coordinator_id,
                                                      uint64_t partition_num,
                                                      const std::string& when_to_move_out,
                                                      const std::string& move_out_budget_mode,
                                                      uint64_t hw_cc_budget,
                                                      uint64_t per_host_record_budget) {
        MigrationManager* migration_manager = nullptr;

        if (protocol == "PashaLog") {
            if (migration_policy == "FIFO") {
                migration_manager = new PolicyFIFO(
                    std::bind(&TwoPLPashaLogHelper::move_from_partition_to_shared_region,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    std::bind(&TwoPLPashaLogHelper::move_from_shared_region_to_partition,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3),
                    std::bind(&TwoPLPashaLogHelper::delete_and_update_next_key_info,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    when_to_move_out,
                    move_out_budget_mode,
                    hw_cc_budget,
                    per_host_record_budget);
            } else if (migration_policy == "Eagerly") {
                migration_manager = new PolicyEagerly(
                    std::bind(&TwoPLPashaLogHelper::move_from_partition_to_shared_region,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    std::bind(&TwoPLPashaLogHelper::move_from_shared_region_to_partition,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3),
                    std::bind(&TwoPLPashaLogHelper::delete_and_update_next_key_info,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    when_to_move_out);
            } else if (migration_policy == "NoMoveOut") {
                migration_manager = new PolicyNoMoveOut(
                    std::bind(&TwoPLPashaLogHelper::move_from_partition_to_shared_region,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    std::bind(&TwoPLPashaLogHelper::move_from_shared_region_to_partition,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3),
                    std::bind(&TwoPLPashaLogHelper::delete_and_update_next_key_info,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    when_to_move_out);
            } else if (migration_policy == "LRU") {
                migration_manager =
                    new PolicyLRU(std::bind(&TwoPLPashaLogHelper::move_from_partition_to_shared_region,
                                            twopl_pasha_log_global_helper,
                                            std::placeholders::_1,
                                            std::placeholders::_2,
                                            std::placeholders::_3,
                                            std::placeholders::_4,
                                            std::placeholders::_5),
                                  std::bind(&TwoPLPashaLogHelper::move_from_shared_region_to_partition,
                                            twopl_pasha_log_global_helper,
                                            std::placeholders::_1,
                                            std::placeholders::_2,
                                            std::placeholders::_3),
                                  std::bind(&TwoPLPashaLogHelper::delete_and_update_next_key_info,
                                            twopl_pasha_log_global_helper,
                                            std::placeholders::_1,
                                            std::placeholders::_2,
                                            std::placeholders::_3,
                                            std::placeholders::_4,
                                            std::placeholders::_5),
                                  coordinator_id,
                                  partition_num,
                                  when_to_move_out,
                                  move_out_budget_mode,
                                  hw_cc_budget,
                                  per_host_record_budget);
            } else if (migration_policy == "Clock") {
                migration_manager = new PolicyClock(
                    std::bind(&TwoPLPashaLogHelper::move_from_partition_to_shared_region,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    std::bind(&TwoPLPashaLogHelper::move_from_shared_region_to_partition,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3),
                    std::bind(&TwoPLPashaLogHelper::delete_and_update_next_key_info,
                              twopl_pasha_log_global_helper,
                              std::placeholders::_1,
                              std::placeholders::_2,
                              std::placeholders::_3,
                              std::placeholders::_4,
                              std::placeholders::_5),
                    coordinator_id,
                    partition_num,
                    when_to_move_out,
                    move_out_budget_mode,
                    hw_cc_budget,
                    per_host_record_budget);
            } else {
                CHECK(0);
            }
        } else {
            CHECK(0);
        }

        return migration_manager;
    }
};

} // namespace star
