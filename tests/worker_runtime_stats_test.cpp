#include "core/Worker.h"

#include <cstdint>

using namespace star;

namespace {

class TestWorker : public Worker {
  public:
    TestWorker() : Worker(0, 0) {}

    void start() override {}

    void push_message(Message*) override {}

    void push_replica_message(Message*) override {}

    Message* pop_message() override { return nullptr; }
};

class TestTransaction {
  public:
    std::size_t get_local_work_time() const { return 17; }

    std::size_t get_remote_work_time() const { return 29; }
};

void check(bool condition, const char* message) {
    if (!condition) {
        LOG(FATAL) << message;
    }
}

} // namespace

int main() {
    TestWorker worker;
    TestTransaction txn;

    worker.record_transaction_runtime_stats(txn);
    worker.record_transaction_runtime_stats(txn);

    check(worker.last_window_local_work_time.load() == 34, "local work time should be accumulated");
    check(worker.last_window_remote_work_time.load() == 58, "remote work time should be accumulated");
}
