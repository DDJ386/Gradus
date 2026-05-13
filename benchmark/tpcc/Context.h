//
// Created by Yi Lu on 7/19/18.
//

#pragma once

#include "core/Context.h"

namespace star {
namespace tpcc {

enum class TPCCWorkloadType { TEST, NEW_ORDER_ONLY, PAYMENT_ONLY, MIXED, FIRST_TWO };

class Context : public star::Context {
  public:
    TPCCWorkloadType workloadType = TPCCWorkloadType::NEW_ORDER_ONLY;

    Context get_single_partition_context() const {
        Context c = *this;
        c.newOrderCrossPartitionProbability = 0;
        c.paymentCrossPartitionProbability = 0;
        c.operation_replication = this->operation_replication;
        c.star_sync_in_single_master_phase = false;
        return c;
    }

    Context get_cross_partition_context() const {
        Context c = *this;
        c.newOrderCrossPartitionProbability = 100;
        c.paymentCrossPartitionProbability = 100;
        c.operation_replication = false;
        c.star_sync_in_single_master_phase = this->star_sync_in_single_master_phase;
        return c;
    }

    //   std::size_t getGranule(std::size_t key) { return key;}

    int newOrderCrossPartitionProbability = 10; // out of 100
    int paymentCrossPartitionProbability = 15;  // out of 100

    int32_t get_partition_id(int32_t W_ID) const { return W_ID - 1; }

    int32_t get_key_by_partition_id(int32_t partition_id) const { return partition_id + 1; }

    int32_t wid_to_granule_id(int32_t W_ID) const {
        if (granules_per_partition == 1) {
            return 0;
        }
        auto W_NUM = partition_num;
        auto D_NUM = 10;
        return W_ID + granules_per_partition - (W_NUM + 1);
    }

    int32_t did_to_granule_id(int32_t D_ID) const {
        if (granules_per_partition == 1) {
            return 0;
        }
        auto W_NUM = partition_num;
        auto D_NUM = 10;
        return D_ID + granules_per_partition - (W_NUM + 1) - (D_NUM + 1);
    }

    int32_t id_to_granule_id(int32_t ID) const {
        if (granules_per_partition == 1) {
            return 0;
        }
        auto W_NUM = partition_num;
        auto D_NUM = 10;
        return ID % (granules_per_partition - (W_NUM + 1) - (D_NUM + 1));
    }

    bool check_consistency = false;
};
} // namespace tpcc
} // namespace star
