#include "common/CXLMemory.h"
#include "core/Context.h"
#include "protocol/Pasha/MigrationManager.h"
#include "protocol/Pasha/PashaMoveOutBudget.h"

#include <gflags/gflags.h>

#include <cstdint>
#include <functional>
#include <tuple>

DECLARE_int32(host_num);
DECLARE_string(protocol);
DECLARE_string(pasha_move_out_budget_mode);
DECLARE_uint64(pasha_record_budget);

namespace {

using star::ITable;
using star::MigrationManager;
using star::migration_result;

class TestMigrationManager : public MigrationManager {
  public:
    TestMigrationManager(migration_result& move_in_result,
                         bool& move_out_result,
                         bool& delete_need_move_out)
        : MigrationManager(
              [&move_in_result](ITable*, const void*, const std::tuple<void*, void*>&, bool, void*&) {
                  return move_in_result;
              },
              [&move_out_result](ITable*, const void*, const std::tuple<void*, void*>&) {
                  return move_out_result;
              },
              [&delete_need_move_out](ITable*, const void*, bool, bool& need_move_out, void*&) {
                  need_move_out = delete_need_move_out;
                  return true;
              },
              "OnDemand",
              "records",
              0,
              2) {}

    migration_result invoke_move_in() {
        void* migration_policy_meta = nullptr;
        return migrate_row_in(
            nullptr, nullptr, std::tuple<void*, void*>{nullptr, nullptr}, false, migration_policy_meta);
    }

    bool invoke_move_out() {
        return migrate_row_out(nullptr, nullptr, std::tuple<void*, void*>{nullptr, nullptr});
    }

    bool invoke_delete() {
        bool need_move_out = false;
        void* migration_policy_meta = nullptr;
        return delete_migrated_row(nullptr, nullptr, false, need_move_out, migration_policy_meta);
    }

    migration_result move_row_in(ITable*,
                                 const void*,
                                 const std::tuple<void*, void*>&,
                                 bool) override {
        return migration_result::FAIL_OOM;
    }

    bool move_row_out(uint64_t) override { return false; }

    bool delete_specific_row_and_move_out(ITable*, const void*, bool) override { return false; }
};

void test_byte_budget_preserves_existing_strict_threshold() {
    star::MemoryUsage usage;
    star::MemoryUsage* old_hwcc = star::HWcc;
    star::HWcc = &usage;

    star::PashaMoveOutBudget budget("bytes", 100, 0);
    CHECK(budget.is_satisfied());
    usage.add_usage(99);
    CHECK(budget.is_satisfied());
    usage.add_usage(1);
    CHECK(!budget.is_satisfied());

    star::HWcc = old_hwcc;
}

void test_record_budget_allows_exact_quota() {
    star::PashaMoveOutBudget budget("records", 0, 2);
    CHECK(budget.is_satisfied());

    budget.record_move_in();
    budget.record_move_in();
    CHECK(budget.resident_record_count() == 2);
    CHECK(budget.is_satisfied());

    budget.record_move_in();
    CHECK(budget.resident_record_count() == 3);
    CHECK(!budget.is_satisfied());

    budget.record_move_out();
    CHECK(budget.resident_record_count() == 2);
    CHECK(budget.is_satisfied());
}

void test_migration_lifecycle_counts_only_residency_transitions() {
    migration_result move_in_result = migration_result::SUCCESS;
    bool move_out_result = true;
    bool delete_need_move_out = true;
    TestMigrationManager manager(move_in_result, move_out_result, delete_need_move_out);

    CHECK(manager.invoke_move_in() == migration_result::SUCCESS);
    CHECK(manager.resident_record_count() == 1);

    move_in_result = migration_result::FAIL_ALREADY_IN_CXL;
    CHECK(manager.invoke_move_in() == migration_result::FAIL_ALREADY_IN_CXL);
    CHECK(manager.resident_record_count() == 1);

    move_in_result = migration_result::FAIL_OOM;
    CHECK(manager.invoke_move_in() == migration_result::FAIL_OOM);
    CHECK(manager.resident_record_count() == 1);

    move_out_result = false;
    CHECK(!manager.invoke_move_out());
    CHECK(manager.resident_record_count() == 1);

    move_out_result = true;
    CHECK(manager.invoke_move_out());
    CHECK(manager.resident_record_count() == 0);

    move_in_result = migration_result::SUCCESS;
    CHECK(manager.invoke_move_in() == migration_result::SUCCESS);
    delete_need_move_out = false;
    CHECK(manager.invoke_delete());
    CHECK(manager.resident_record_count() == 1);

    delete_need_move_out = true;
    CHECK(manager.invoke_delete());
    CHECK(manager.resident_record_count() == 0);
}

void test_context_divides_global_record_budget_across_hosts() {
    const int32_t old_host_num = FLAGS_host_num;
    const std::string old_protocol = FLAGS_protocol;
    const std::string old_mode = FLAGS_pasha_move_out_budget_mode;
    const uint64_t old_record_budget = FLAGS_pasha_record_budget;

    FLAGS_host_num = 4;
    FLAGS_protocol = "TwoPLPasha";
    FLAGS_pasha_move_out_budget_mode = "records";
    FLAGS_pasha_record_budget = 20;

    star::Context context;
    star::setup_context(context);
    CHECK(context.pasha_move_out_budget_mode == "records");
    CHECK(context.pasha_record_budget == 20);
    CHECK(context.pasha_per_host_record_budget == 5);

    FLAGS_host_num = old_host_num;
    FLAGS_protocol = old_protocol;
    FLAGS_pasha_move_out_budget_mode = old_mode;
    FLAGS_pasha_record_budget = old_record_budget;
}

void test_byte_mode_does_not_apply_record_quota() {
    const int32_t old_host_num = FLAGS_host_num;
    const std::string old_protocol = FLAGS_protocol;
    const std::string old_mode = FLAGS_pasha_move_out_budget_mode;
    const uint64_t old_record_budget = FLAGS_pasha_record_budget;

    FLAGS_host_num = 4;
    FLAGS_protocol = "TwoPLPasha";
    FLAGS_pasha_move_out_budget_mode = "bytes";
    FLAGS_pasha_record_budget = 19;

    star::Context context;
    star::setup_context(context);
    CHECK(context.pasha_move_out_budget_mode == "bytes");
    CHECK(context.pasha_record_budget == 19);
    CHECK(context.pasha_per_host_record_budget == 0);

    FLAGS_host_num = old_host_num;
    FLAGS_protocol = old_protocol;
    FLAGS_pasha_move_out_budget_mode = old_mode;
    FLAGS_pasha_record_budget = old_record_budget;
}

} // namespace

int main() {
    test_byte_budget_preserves_existing_strict_threshold();
    test_record_budget_allows_exact_quota();
    test_migration_lifecycle_counts_only_residency_transitions();
    test_context_divides_global_record_budget_across_hosts();
    test_byte_mode_does_not_apply_record_quota();
    return 0;
}
