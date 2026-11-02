//
// Created by Yibo Huang on 09/02/24 (Labor Day)!
//

#pragma once

#include "core/Table.h"
#include "protocol/Pasha/PashaMoveOutBudget.h"
#include <cstdint>
#include <limits>

namespace star {

enum migration_result { SUCCESS, FAIL_ALREADY_IN_CXL, FAIL_OOM };

class MigrationManager {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    static constexpr uint64_t migration_policy_meta_size = 24; // in bytes

    enum { OnDemand, Reactive };

    MigrationManager(
        std::function<migration_result(
            ITable*, const void*, const std::tuple<void*, void*>&, bool, void*&)>
            move_from_partition_to_shared_region,
        std::function<bool(ITable*, const void*, const std::tuple<void*, void*>&)>
            move_from_shared_region_to_partition,
        std::function<bool(ITable*, const void*, bool, bool&, void*&)>
            delete_and_update_next_key_info,
        const std::string when_to_move_out_str,
        const std::string move_out_budget_mode = "bytes",
        uint64_t hw_cc_budget = std::numeric_limits<uint64_t>::max(),
        uint64_t per_host_record_budget = 0)
        : move_from_partition_to_shared_region(move_from_partition_to_shared_region),
          move_from_shared_region_to_partition(move_from_shared_region_to_partition),
          delete_and_update_next_key_info(delete_and_update_next_key_info),
          move_out_budget(move_out_budget_mode, hw_cc_budget, per_host_record_budget) {
        if (when_to_move_out_str == "OnDemand") {
            when_to_move_out = OnDemand;
        } else if (when_to_move_out_str == "Reactive") {
            when_to_move_out = Reactive;
        } else {
            CHECK(0);
        }
    }

    class migrated_row_entity {
      public:
        migrated_row_entity() = default;
        migrated_row_entity(ITable* table,
                            const void* key,
                            const std::tuple<void*, void*> row,
                            uint64_t metadata_size)
            : table(table), metadata_size(metadata_size), local_row(row) {
            memcpy(this->key, key, table->key_size());
        }

        static constexpr uint64_t max_key_size = 64;
        ITable* table{nullptr};
        char key[max_key_size];
        uint64_t metadata_size{0};
        std::tuple<void*, void*> local_row;
        void* migration_manager_meta{nullptr};
    };

    virtual void init_migration_policy_metadata(void* migration_policy_meta,
                                                ITable* table,
                                                const void* key,
                                                const std::tuple<void*, void*>& row,
                                                uint64_t metadata_size) {}

    virtual void access_row(void* migration_policy_meta, uint64_t partition_id) {}

    virtual migration_result move_row_in(ITable* table,
                                         const void* key,
                                         const std::tuple<void*, void*>& row,
                                         bool inc_ref_cnt) = 0;
    virtual bool move_row_out(uint64_t partition_id) = 0;
    virtual bool
    delete_specific_row_and_move_out(ITable* table, const void* key, bool is_delete_local) = 0;

    bool is_move_out_budget_satisfied() const { return move_out_budget.is_satisfied(); }

    PashaMoveOutBudgetMode move_out_budget_mode() const { return move_out_budget.mode(); }

    uint64_t per_host_record_budget() const { return move_out_budget.record_budget(); }

    uint64_t resident_record_count() const { return move_out_budget.resident_record_count(); }

    // user-provided functions
    std::function<migration_result(ITable*,
                                   const void*,
                                   const std::tuple<void*, void*>&,
                                   bool inc_ref_cnt,
                                   void*&)>
        move_from_partition_to_shared_region;
    std::function<bool(ITable*, const void*, const std::tuple<void*, void*>&)>
        move_from_shared_region_to_partition;
    std::function<bool(ITable*, const void*, bool, bool&, void*&)> delete_and_update_next_key_info;

    // when to move out
    int when_to_move_out;

    std::atomic<uint64_t> n_data_move_in{0}, n_data_move_out{0};

  protected:
    migration_result migrate_row_in(ITable* table,
                                    const void* key,
                                    const std::tuple<void*, void*>& row,
                                    bool inc_ref_cnt,
                                    void*& migration_policy_meta) {
        migration_result result =
            move_from_partition_to_shared_region(table, key, row, inc_ref_cnt, migration_policy_meta);
        if (result == migration_result::SUCCESS) {
            move_out_budget.record_move_in();
        }
        return result;
    }

    bool migrate_row_out(ITable* table, const void* key, const std::tuple<void*, void*>& row) {
        bool result = move_from_shared_region_to_partition(table, key, row);
        if (result) {
            move_out_budget.record_move_out();
        }
        return result;
    }

    bool delete_migrated_row(ITable* table,
                             const void* key,
                             bool is_delete_local,
                             bool& need_move_out,
                             void*& migration_policy_meta) {
        bool result =
            delete_and_update_next_key_info(table, key, is_delete_local, need_move_out, migration_policy_meta);
        if (result && need_move_out) {
            move_out_budget.record_move_out();
        }
        return result;
    }

    PashaMoveOutBudget move_out_budget;
};

inline MigrationManager* migration_manager;

inline std::atomic<uint64_t> num_data_move_in{0};
inline std::atomic<uint64_t> num_data_move_out{0};

} // namespace star
