#include "common/CXLMemory.h"
#include "core/Partitioner.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLTransaction.h"

#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wkeyword-macro"
#endif
#define private public
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLHot.h"
#undef private
#if defined(__clang__)
#pragma clang diagnostic pop
#endif

#include <glog/logging.h>

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>

namespace {

class TestTransaction : public star::GradusHotWaitDie2PLCold2PLTransaction {
  public:
    explicit TestTransaction(star::Partitioner& partitioner)
        : star::GradusHotWaitDie2PLCold2PLTransaction(0, 0, partitioner, 0) {}

    size_t get_txn_type() override { return 0; }
    int32_t get_partition_count() override { return 1; }
    int32_t get_partition(int) override { return 0; }
    int32_t get_partition_granule_count(int) override { return 1; }
    int32_t get_granule(int, int) override { return 0; }
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    void reset_query() override {}
    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

void ensure_cxlalloc_initialized() {
    static std::once_flag once;
    std::call_once(once, [] { star::init_cxlalloc_for_given_thread(1, 0, 1, 0); });
}

void check_waiting_request_dies_when_older_conflict_is_granted_after_enqueue() {
    ensure_cxlalloc_initialized();

    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    txn.commit_tid = 200;

    star::GradusHotWaitDie2PLCold2PLHotMetadata metadata{true, 1};
    auto* older_waiter = star::GradusHotWaitDie2PLCold2PLHotMetadata::allocate_wait_node(
        100, star::GradusHotWaitDie2PLCold2PLHotLockMode::WRITE);
    const auto older_waiter_offset = star::GradusHotWaitDie2PLCold2PLHotMetadata::wait_node_offset(older_waiter);

    {
        std::unique_lock latch(metadata);
        metadata.append_wait_node(older_waiter_offset);
    }

    std::size_t handler_calls = 0;
    txn.remote_request_handler = [&](std::size_t) {
        ++handler_calls;
        CHECK(handler_calls == 1) << "wait-die requester kept waiting after an older conflict was granted";

        std::unique_lock handler_latch(metadata);
        older_waiter->grant();
        metadata.atomic_word.fetch_or(
            star::GradusHotWaitDie2PLCold2PLHotMetadata::ROW_WRITTER_BIT
                << star::GradusHotWaitDie2PLCold2PLHotMetadata::ROW_LOCK_OFFSET,
            std::memory_order_release);
        return std::size_t{0};
    };

    std::unique_lock latch(metadata);
    CHECK(!metadata.try_lock_row(txn, latch));
    CHECK(handler_calls == 1);
    CHECK(metadata.load_wait_list_head_offset() == older_waiter_offset);
    CHECK(older_waiter->next_offset == 0);
    latch.unlock();

    metadata.unlock_row();
}

} // namespace

int main() {
    check_waiting_request_dies_when_older_conflict_is_granted_after_enqueue();
    return 0;
}
