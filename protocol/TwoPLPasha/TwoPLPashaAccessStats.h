#pragma once

#include <cstdlib>
#include <cstdint>
#include <fstream>
#include <mutex>
#include <string>
#include <unordered_map>

namespace star {

// Optional experiment-only accounting. It is inactive unless
// TWO_PL_PASHA_ACCESS_STATS is set to a CSV path.
class TwoPLPashaAccessStats {
  public:
    struct Record {
        uint64_t accesses{0};
        uint64_t move_in{0};
        uint64_t move_out{0};
        uint64_t table{0};
        uint64_t partition{0};
        uint64_t key{0};
    };

    static TwoPLPashaAccessStats& instance() {
        static TwoPLPashaAccessStats stats;
        return stats;
    }

    void moved_in(void* row, uint64_t table, uint64_t partition, uint64_t key) {
        if (!enabled_) return;
        std::lock_guard<std::mutex> lock(mu_);
        records_[row] = Record{0, 1, 0, table, partition, key};
    }

    void access(void* row) {
        if (!enabled_ || row == nullptr) return;
        std::lock_guard<std::mutex> lock(mu_);
        auto it = records_.find(row);
        if (it != records_.end()) ++it->second.accesses;
    }

    void moved_out(void* row) {
        finish(row, 1);
    }

    ~TwoPLPashaAccessStats() {
        if (!enabled_) return;
        std::lock_guard<std::mutex> lock(mu_);
        for (auto& [row, record] : records_) write_record(record, "still_in_cxl_at_end");
        records_.clear();
    }

  private:
    TwoPLPashaAccessStats() {
        const char* path = std::getenv("TWO_PL_PASHA_ACCESS_STATS");
        if (path != nullptr && *path != '\0') {
            enabled_ = true;
            output_path_ = path;
            out_.open(output_path_, std::ios::out | std::ios::trunc);
            if (out_) out_ << "table,partition,key,access_count,migration_status\n";
        }
    }

    void finish(void* row, int) {
        if (!enabled_ || row == nullptr) return;
        std::lock_guard<std::mutex> lock(mu_);
        auto it = records_.find(row);
        if (it == records_.end()) return;
        write_record(it->second, "moved_out");
        records_.erase(it);
    }

    void write_record(const Record& record, const char* status) {
        if (out_) out_ << record.table << ',' << record.partition << ',' << record.key << ','
                       << record.accesses << ',' << status << '\n';
    }

    bool enabled_{false};
    std::string output_path_;
    std::ofstream out_;
    std::mutex mu_;
    std::unordered_map<void*, Record> records_;
};

}  // namespace star
