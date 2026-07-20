#include "core/RetryBackoff.h"

#include <cstdint>
#include <glog/logging.h>

int main() {
    std::uint64_t progress_calls = 0;

    star::sleep_while_processing_requests(2'000, [&]() { ++progress_calls; });

    CHECK_GT(progress_calls, 0);
    return 0;
}
