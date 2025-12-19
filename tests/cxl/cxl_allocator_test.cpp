// Comprehensive unit tests for CXLAllocator, CXLDeleter, make_cxl_unique
#include "common/CXLMemory.h"
#include "cxlalloc.h"
#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <new>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// Simple test helpers (no external test framework needed)
#define ASSERT_TRUE(cond)                                                                          \
    do {                                                                                           \
        if (!(cond)) {                                                                             \
            std::cerr << "ASSERT_TRUE failed at " << __FILE__ << ":" << __LINE__ << ": " #cond     \
                      << std::endl;                                                                \
            return false;                                                                          \
        }                                                                                          \
    } while (0)

#define ASSERT_EQ(a, b)                                                                            \
    do {                                                                                           \
        auto _va = (a);                                                                            \
        auto _vb = (b);                                                                            \
        if (!((_va) == (_vb))) {                                                                   \
            std::cerr << "ASSERT_EQ failed at " << __FILE__ << ":" << __LINE__ << ": (" << #a      \
                      << " = " << _va << ") vs (" << #b << " = " << _vb << ")" << std::endl;       \
            return false;                                                                          \
        }                                                                                          \
    } while (0)

namespace star::test {

struct Tracker {
    static std::atomic<int> ctor_count;
    static std::atomic<int> dtor_count;
    int value;
    explicit Tracker(int v) noexcept : value(v) { ++ctor_count; }
    ~Tracker() { ++dtor_count; }
};

std::atomic<int> Tracker::ctor_count{0};
std::atomic<int> Tracker::dtor_count{0};

static void reset_tracker() {
    Tracker::ctor_count.store(0);
    Tracker::dtor_count.store(0);
}

static bool test_make_cxl_unique_basic() {
    {
        auto p = make_cxl_unique<int,CXLCCType::HWcc>(123);
        ASSERT_TRUE(static_cast<bool>(p));
        ASSERT_EQ(*p, 123);
    }
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_make_cxl_unique_tracker() {
    reset_tracker();
    {
        auto p = make_cxl_unique<Tracker,CXLCCType::HWcc>(7);
        ASSERT_TRUE(static_cast<bool>(p));
        ASSERT_EQ(p->value, 7);
        ASSERT_EQ(Tracker::ctor_count.load(), 1);
        ASSERT_EQ(Tracker::dtor_count.load(), 0);
    }
    ASSERT_EQ(Tracker::dtor_count.load(), 1);
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_cxlallocator_direct_allocate_deallocate() {
    // Allocate raw storage for 3 ints
    CXLAllocator<int, CXLCCType::HWcc> allocator = CXLAllocator<int, CXLCCType::HWcc>{};
    int* buf = allocator.allocate(3).get();
    ASSERT_TRUE(buf != nullptr);
    // Construct values
    new (buf + 0) int(1);
    new (buf + 1) int(2);
    new (buf + 2) int(3);
    ASSERT_EQ(buf[0], 1);
    ASSERT_EQ(buf[1], 2);
    ASSERT_EQ(buf[2], 3);
    // Deallocate (no destructors for trivial types)
    allocator.deallocate(buf, 3);
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_cxldeleter_unique_ptr() {
    reset_tracker();
    {
        CXLAllocator<Tracker, CXLCCType::HWcc> allocator = CXLAllocator<Tracker, CXLCCType::HWcc>{};
        Tracker* raw = allocator.allocate(1).get();
        ASSERT_TRUE(raw != nullptr);
        new (raw) Tracker(42);
        ASSERT_EQ(Tracker::ctor_count.load(), 1);
        std::unique_ptr<Tracker, CXLDeleter<Tracker, CXLCCType::HWcc>> up(raw);
        ASSERT_TRUE(static_cast<bool>(up));
        ASSERT_EQ(up->value, 42);
        ASSERT_EQ(Tracker::dtor_count.load(), 0);
    }
    // After scope exit, deleter must have run exactly once
    ASSERT_EQ(Tracker::dtor_count.load(), 1);
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_vector_with_cxlallocator() {
    {
        std::vector<int, CXLAllocator<int, CXLCCType::HWcc>> v;
        constexpr int N = 1000;
        for (int i = 0; i < N; ++i)
            v.push_back(i);
        ASSERT_EQ(static_cast<int>(v.size()), N);
        for (int i = 0; i < N; ++i)
            ASSERT_EQ(v[i], i);
        // Shrink and mutate to exercise reallocations/frees
        v.erase(v.begin() + 10, v.begin() + 990);
        ASSERT_EQ(static_cast<int>(v.size()), 20);
        for (int i = 0; i < 20; ++i)
            ASSERT_EQ(v[i], (i < 10 ? i : i + 980));
    }
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_move_semantics_unique_ptr() {
    reset_tracker();
    {
        cxl_unique_ptr<Tracker, CXLCCType::HWcc> p1 = make_cxl_unique<Tracker, CXLCCType::HWcc>(5);
        ASSERT_TRUE(static_cast<bool>(p1));
        ASSERT_EQ(Tracker::ctor_count.load(), 1);
        cxl_unique_ptr<Tracker, CXLCCType::HWcc> p2 = std::move(p1);
        ASSERT_TRUE(!p1);
        ASSERT_TRUE(static_cast<bool>(p2));
        ASSERT_EQ(p2->value, 5);
    }
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    // On exit, should destroy once
    return true;
}

// Leak detection and cleanliness tests
static bool test_heap_clean_initial_state() {
    ASSERT_TRUE(cxlalloc_is_clean());
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_no_leak_after_make_cxl_unique() {
    reset_tracker();
    {
        auto p = make_cxl_unique<Tracker, CXLCCType::HWcc>(11);
        ASSERT_TRUE(static_cast<bool>(p));
        ASSERT_EQ(p->value, 11);
    }
    ASSERT_TRUE(cxlalloc_is_clean());
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_no_leak_vector_allocator() {
    {
        std::vector<int, CXLAllocator<int, CXLCCType::HWcc>> v;
        for (int i = 0; i < 256; ++i)
            v.push_back(i);
        ASSERT_EQ(static_cast<int>(v.size()), 256);
    }
    ASSERT_TRUE(cxlalloc_is_clean());
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

static bool test_no_leak_nested_vector_allocator() {
    {
        std::vector<std::vector<int, CXLAllocator<int, CXLCCType::HWcc>>,
                    CXLAllocator<std::vector<int, CXLAllocator<int, CXLCCType::HWcc>>, CXLCCType::HWcc>>
            v;
        constexpr int InnerSize = 31;
        constexpr int OuterSize = 15;
        v.reserve(OuterSize);
        for (int i = 0; i < OuterSize; ++i) {
            v.emplace_back(InnerSize);
            for (int j = 0; j < InnerSize; ++j) {
                v[i].emplace_back();
            }
        }
    }
    ASSERT_TRUE(cxlalloc_is_clean());
    ASSERT_EQ(HWcc->current_usage, 0);
    ASSERT_EQ(SWcc->current_usage, 0);
    return true;
}

} // namespace star::test

bool pre_check() {
    using namespace star;
    ASSERT_EQ(HWcc->current_usage, 0);
    return true;
}

int main(int argc, char* argv[]) {
    // Initialize cxlalloc for tests to avoid panic
    google::InitGoogleLogging(argv[0]);
    constexpr uint64_t default_cxl_mem_size = (((1024 * 1024) + 64 * 1024) * (uint64_t)10); // 10MB
    constexpr int thread_id = 0;
    constexpr int threads_num_per_host = 1;
    constexpr int hosts_num = 1;
    constexpr int host_id = 0;
    using namespace star::test;
    star::init_cxlalloc_for_given_thread(threads_num_per_host, thread_id, hosts_num, host_id);
    std::cout << "CXLAllocator tests initialized cxlalloc." << std::endl;
    int failed = 0;
    pre_check();
    auto run = [&](const char* name, bool (*fn)()) {
        std::cout << "[ RUN      ] " << name << std::endl;
        bool ok = false;
        try {
            ok = fn();
        } catch (const std::exception& e) {
            std::cerr << "Exception in test '" << name << "': " << e.what() << std::endl;
            ok = false;
        } catch (...) {
            std::cerr << "Unknown exception in test '" << name << "'" << std::endl;
            ok = false;
        }
        if (ok) {
            std::cout << "[       OK ] " << name << std::endl;
        } else {
            std::cout << "[  FAILED  ] " << name << std::endl;
            ++failed;
        }
    };

    run("heap_clean_initial_state", test_heap_clean_initial_state);
    run("make_cxl_unique_basic", test_make_cxl_unique_basic);
    run("make_cxl_unique_tracker", test_make_cxl_unique_tracker);
    run("cxlallocator_direct_allocate_deallocate", test_cxlallocator_direct_allocate_deallocate);
    run("cxldeleter_unique_ptr", test_cxldeleter_unique_ptr);
    run("vector_with_cxlallocator", test_vector_with_cxlallocator);
    run("move_semantics_unique_ptr", test_move_semantics_unique_ptr);
    run("no_leak_after_make_cxl_unique", test_no_leak_after_make_cxl_unique);
    run("no_leak_vector_allocator", test_no_leak_vector_allocator);
    run("no_leak_nested_vector_allocator", test_no_leak_nested_vector_allocator);

    if (failed == 0) {
        std::cout << "ALL TESTS PASSED" << std::endl;
        cxlalloc_close();
        return 0;
    }
    std::cerr << failed << " test(s) failed" << std::endl;
    cxlalloc_close();
    return 1;
}