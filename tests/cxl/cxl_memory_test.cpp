#include "common/CXLMemory.h"
#include "common/SpinLock.h"
#include "cxlalloc.h"
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string_view>
#include <vector>
#include <x86intrin.h>

constexpr uint64_t default_cxl_mem_size = (((1024 * 1024) + 64 * 1024) * (uint64_t)10); // 10MB
constexpr uint8_t threads_num_per_host = 1;
constexpr uint8_t hosts_num = 2;

void producer_main() {
    using namespace star;
    std::cout << "Producer started" << std::endl;
    uint8_t thread_id = 0;
    uint8_t process_id = 0;
    init_cxlalloc_for_given_thread(threads_num_per_host, thread_id, hosts_num, process_id);

    auto pvec = CXLAllocator<cxl_vector<int, CXLCCType::HWcc>, CXLCCType::HWcc>().create();
    for (int i = 0; i < 1024; ++i) {
        (*pvec).push_back(i);
    }
    CXLOffsetPtr<bool> terminate_flag_ptr = CXLAllocator<bool, CXLCCType::HWcc>().create(false);
    commit_shared_data_initialization(0, pvec.get());
    commit_shared_data_initialization(1, terminate_flag_ptr.get());

    while (!*terminate_flag_ptr) {
        _mm_pause();
    }
    std::cout << "HWcc usage after production: " << HWcc->current_usage << std::endl;
    std::cout << "SWcc usage after production: " << SWcc->current_usage << std::endl;
    std::cout << "HWcc peak usage after production: " << HWcc->peak_usage << std::endl;
    std::cout << "SWcc peak usage after production: " << SWcc->peak_usage << std::endl;
    std::cout << "Producer terminating" << std::endl;
}

void consumer_main() {
    using namespace star;
    std::cout << "Consumer started" << std::endl;
    uint8_t thread_id = 0;
    uint8_t process_id = 1;
    init_cxlalloc_for_given_thread(threads_num_per_host, thread_id, hosts_num, process_id);
    CXLOffsetPtr<cxl_vector<int, CXLCCType::HWcc>> vec = static_cast<cxl_vector<int, CXLCCType::HWcc>*>(wait_and_retrieve_cxl_shared_data(0));
    CXLOffsetPtr<bool> terminate_flag = static_cast<bool*>(wait_and_retrieve_cxl_shared_data(1));
    std::cout << "Consumer retrieved vector of size " << vec->size() << std::endl;
    for (size_t i = 0; i < vec->size(); ++i) {
        if((*vec)[i] != i) {
            *terminate_flag = true;
            exit(1);
        }
    }
    *terminate_flag = true;
    std::cout << "HWcc usage after production: " << HWcc->current_usage << std::endl;
    std::cout << "SWcc usage after production: " << SWcc->current_usage << std::endl;
    std::cout << "HWcc peak usage after production: " << HWcc->peak_usage << std::endl;
    std::cout << "SWcc peak usage after production: " << SWcc->peak_usage << std::endl;
    std::cout << "Consumer terminating" << std::endl;
}

// Usage: After compilation, transfer it to two machines, one running the Producer and the other
// running the Consumer.
int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <Producer|Consumer>" << std::endl;
        return 1;
    }
    if (std::string_view(argv[1]) == "Producer") {
        producer_main();
    } else if (std::string_view(argv[1]) == "Consumer") {
        consumer_main();
    } else {
        std::cerr << "Unknown role: " << argv[1] << std::endl;
    }
    return 0;
}
