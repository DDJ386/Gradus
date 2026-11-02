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
#include <cstring>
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
    bool is_single_partition() override { return true; }
    const std::string serialize(std::size_t = 0) override { return {}; }
    void reset_query() override {}
    star::TransactionResult execute(std::size_t) override { return star::TransactionResult::READY_TO_COMMIT; }
};

void ensure_cxlalloc_initialized() {
    static std::once_flag once;
    std::call_once(once, [] { star::init_cxlalloc_for_given_thread(1, 0, 1, 0); });
}

void check_younger_request_fails_against_prior_waiting_conflict() {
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
        return std::size_t{0};
    };

    std::unique_lock latch(metadata);
    CHECK(!metadata.try_lock_row(txn, latch));
    CHECK(handler_calls == 0);
    CHECK(metadata.load_wait_list_head_offset() == older_waiter_offset);
    CHECK(older_waiter->next_offset == 0);
    latch.unlock();
}

void check_granted_node_fails_younger_conflicting_successor() {
    ensure_cxlalloc_initialized();

    star::GradusHotWaitDie2PLCold2PLHotMetadata metadata{true, 1};
    auto* older_reader = star::GradusHotWaitDie2PLCold2PLHotMetadata::allocate_wait_node(
        100, star::GradusHotWaitDie2PLCold2PLHotLockMode::READ);
    auto* younger_writer = star::GradusHotWaitDie2PLCold2PLHotMetadata::allocate_wait_node(
        200, star::GradusHotWaitDie2PLCold2PLHotLockMode::WRITE);
    const auto older_reader_offset = star::GradusHotWaitDie2PLCold2PLHotMetadata::wait_node_offset(older_reader);
    const auto younger_writer_offset = star::GradusHotWaitDie2PLCold2PLHotMetadata::wait_node_offset(younger_writer);

    {
        std::unique_lock latch(metadata);
        metadata.append_wait_node(older_reader_offset);
        metadata.append_wait_node(younger_writer_offset);
        metadata.grant_waiters();
    }

    CHECK(older_reader->is_granted());
    CHECK_EQ(younger_writer->status.load(std::memory_order_acquire),
             static_cast<uint8_t>(star::GradusHotWaitDie2PLCold2PLHotLockStatus::FAILED));

    std::unique_lock latch(metadata);
    metadata.unlock_row_read();
}

void check_write_intent_read_uses_shared_value_with_undo() {
    star::HashPartitioner partitioner(0, 1);
    TestTransaction txn(partitioner);
    star::ValueBufferPool pool;
    txn.set_value_buffer_pool(&pool);
    std::uint64_t key = 7;
    std::uint64_t* value = nullptr;
    std::uint64_t shared_value = 42;

    txn.search_for_update(0, 0, key, value);
    txn.bind_read_value(txn.readSet[0], &shared_value, sizeof(shared_value));

    CHECK(value == &shared_value);
    CHECK(txn.readSet[0].get_undo_value() != nullptr);
    CHECK_EQ(*value, shared_value);
    *value = 99;
    CHECK_EQ(shared_value, 99);
    std::memcpy(value, txn.readSet[0].get_undo_value(), sizeof(shared_value));
    CHECK_EQ(shared_value, 42);
}

} // namespace

int main() {
    check_granted_node_fails_younger_conflicting_successor();
    check_younger_request_fails_against_prior_waiting_conflict();
    check_write_intent_read_uses_shared_value_with_undo();
    return 0;
}
