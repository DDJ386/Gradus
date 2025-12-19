#include "common/CXLMemory.h"
#include "common/MPSCRingBuffer.h"
#include "cxlalloc.h"

#include <atomic>
#include <cstdint>
#include <iostream>
#include <string_view>
using namespace star;

constexpr uint64_t default_cxl_mem_size = (((1024 * 1024) + 64 * 1024) * (uint64_t)10); // 10MB
constexpr uint8_t threads_num_per_host = 1;
constexpr uint8_t hosts_num = 3;
constexpr int message_num = 10;
constexpr int producer_num = 2;
constexpr int ring_buffer_root = ((__TIME__[7] * 31 + __TIME__[6]) ^ (__TIME__[4] * 17)) % 100 + 1;
constexpr int start_flag_root = ring_buffer_root + 10;

CXLOffsetPtr<MPSCRingBuffer> create_buffer() {
    std::cout << "Creating ring buffer..." << std::endl;
    CXLOffsetPtr<MPSCRingBuffer> ring_buffer = CXLHWccAllocator<MPSCRingBuffer>().create(128, 5);

    uint64_t offset = 0;
    cxlalloc_pointer_to_offset(ring_buffer.get(), &offset);
    std::cout << "Ring buffer created at " << ring_buffer.get() << " offset: " << offset << std::endl;
    CXLMemory::commit_shared_data_initialization(ring_buffer_root, ring_buffer.get());

    return ring_buffer;
}

CXLOffsetPtr<MPSCRingBuffer> retrieve_buffer() {
    void* raw = nullptr;
    CXLMemory::wait_and_retrieve_cxl_shared_data(ring_buffer_root, raw);
    CXLOffsetPtr<MPSCRingBuffer> ring_buffer = static_cast<MPSCRingBuffer*>(raw);

    uint64_t offset = 0;
    cxlalloc_pointer_to_offset(ring_buffer.get(), &offset);
    std::cout << "Retrieved ring buffer at " << ring_buffer.get() << " offset: " << offset << std::endl;

    return ring_buffer;
}

CXLOffsetPtr<std::atomic<bool>> create_start_flag() {
    CXLOffsetPtr<std::atomic<bool>> start_flag = CXLHWccAllocator<std::atomic<bool>>().create(false);
    CXLMemory::commit_shared_data_initialization(start_flag_root, start_flag.get());
    return start_flag;
}

CXLOffsetPtr<std::atomic<bool>> retrieve_start_flag() {
    void* raw = nullptr;
    CXLMemory::wait_and_retrieve_cxl_shared_data(start_flag_root, raw);
    CXLOffsetPtr<std::atomic<bool>> start_flag = static_cast<std::atomic<bool>*>(raw);
    return start_flag;
}

void producer_main(int process_id) {
    using namespace star;
    uint8_t thread_id = 0;
    init_cxlalloc_for_given_thread(threads_num_per_host, thread_id, hosts_num, process_id);
    std::cout << "Producer " << process_id << " initialized cxlalloc." << std::endl;

    CXLOffsetPtr<MPSCRingBuffer> ring_buffer = (process_id == 0 ? create_buffer() : retrieve_buffer());
    CXLOffsetPtr<std::atomic<bool>> start_flag = (process_id == 0 ? create_start_flag() : retrieve_start_flag());
    
    while (!start_flag) {
        _mm_pause();
    }

    for (int i = 0; i < message_num; ++i) {
        std::string msg = "Message " + std::to_string(i) + " from producer " + std::to_string(process_id);
        ring_buffer->send(msg.data(), msg.size() + 1);
        std::cout << "Producer " << process_id << " sent: " << msg << std::endl;
    }
    std::cout << "Producer finished sending messages." << std::endl;
}

void consumer_main(int process_id) {
    using namespace star;
    uint8_t thread_id = 0;
    init_cxlalloc_for_given_thread(threads_num_per_host, thread_id, hosts_num, process_id);
    std::cout << "Producer " << process_id << " initialized cxlalloc." << std::endl;

    CXLOffsetPtr<MPSCRingBuffer> ring_buffer = (process_id == 0 ? create_buffer() : retrieve_buffer());
    CXLOffsetPtr<std::atomic<bool>> start_flag = (process_id == 0 ? create_start_flag() : retrieve_start_flag());

    *start_flag = true;
    
    for (int i = 0; i < message_num * producer_num; ++i) {
        constexpr int buffer_size = 128;
        char buffer[buffer_size];
        ring_buffer->recv(buffer, buffer_size);
        std::string_view buffer_sv(buffer);
        std::cout << buffer_sv << std::endl;
    }
    std::cout << "Consumer finished receiving messages." << std::endl;
}

int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);
    if (argc != 3) {
        std::cerr << "Usage: " << argv[0] << " <Producer|Consumer> <Process ID>" << std::endl;
        return 1;
    }
    auto duty = std::string_view(argv[1]);
    auto process_id = std::stoi(argv[2]);
    if (duty == "Producer") {
        producer_main(process_id);
    } else if (duty == "Consumer") {
        consumer_main(process_id);
    } else {
        std::cerr << "Unknown role: " << argv[1] << std::endl;
    }
    std::cout << "HWcc usage: " << HWcc->peak_usage << " Bytes" << std::endl;
    std::cout << "SWcc usage: " << SWcc->peak_usage << " Bytes" << std::endl;
    cxlalloc_close();
    return 0;
}