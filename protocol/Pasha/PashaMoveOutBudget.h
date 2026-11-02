#pragma once

#include "common/CXLMemory.h"

#include <atomic>
#include <cstdint>
#include <string>

namespace star {

enum class PashaMoveOutBudgetMode { BYTES, RECORDS };

class PashaMoveOutBudget {
  public:
    PashaMoveOutBudget(const std::string& mode, uint64_t hw_cc_budget, uint64_t record_budget)
        : budget_mode(parse_mode(mode)), hw_cc_budget(hw_cc_budget), per_host_record_budget(record_budget) {}

    bool is_satisfied() const {
        if (budget_mode == PashaMoveOutBudgetMode::BYTES) {
            return HWcc->effective_usage() < hw_cc_budget;
        }
        return resident_records.load(std::memory_order_relaxed) <= per_host_record_budget;
    }

    void record_move_in() {
        if (budget_mode == PashaMoveOutBudgetMode::RECORDS) {
            resident_records.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void record_move_out() {
        if (budget_mode == PashaMoveOutBudgetMode::RECORDS) {
            uint64_t previous = resident_records.fetch_sub(1, std::memory_order_relaxed);
            CHECK_GT(previous, 0) << "Pasha resident-record accounting underflow";
        }
    }

    PashaMoveOutBudgetMode mode() const { return budget_mode; }

    uint64_t record_budget() const { return per_host_record_budget; }

    uint64_t resident_record_count() const { return resident_records.load(std::memory_order_relaxed); }

  private:
    static PashaMoveOutBudgetMode parse_mode(const std::string& mode) {
        if (mode == "bytes") {
            return PashaMoveOutBudgetMode::BYTES;
        }
        CHECK_EQ(mode, "records") << "Pasha move-out budget mode must be bytes or records";
        return PashaMoveOutBudgetMode::RECORDS;
    }

    PashaMoveOutBudgetMode budget_mode;
    uint64_t hw_cc_budget;
    uint64_t per_host_record_budget;
    std::atomic<uint64_t> resident_records{0};
};

} // namespace star
