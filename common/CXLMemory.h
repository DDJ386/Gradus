//
// Created by Yibo Huang on 8/8/24.
//

#pragma once

#include "common/SpinLock.h"
#include "common/SwccRegion.h"
#include "cxlalloc.h"

#include <boost/interprocess/offset_ptr.hpp>
#include <glog/logging.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <thread>
#include <type_traits>
#include <utility>

namespace star {

class [[deprecated]] CXLMemory {
  public:
    // statistics
    enum {
        TOTAL_USAGE,
        TOTAL_HW_CC_USAGE,
        INDEX_USAGE,
        METADATA_USAGE,
        DATA_USAGE,
        TRANSPORT_USAGE,
        MISC_USAGE,
        INDEX_ALLOCATION,
        METADATA_ALLOCATION,
        DATA_ALLOCATION,
        TRANSPORT_ALLOCATION,
        MISC_ALLOCATION,
        INDEX_FREE,
        METADATA_FREE,
        DATA_FREE,
        TRANSPORT_FREE,
        MISC_FREE
    };

    static constexpr uint64_t default_cxl_mem_size = (((1024 * 1024 * 1024) + 64 * 1024) * (uint64_t)16);

    static constexpr uint64_t cxl_message_buffers_root_index = 0;
    static constexpr uint64_t cxl_data_migration_root_index = 1;
    static constexpr uint64_t cxl_lru_trackers_root_index = 2;
    static constexpr uint64_t cxl_global_epoch_root_index = 3;
    static constexpr uint64_t cxl_global_ebr_meta_root_index = 4;

    void init_cxlalloc_for_given_thread(uint64_t threads_num_per_host, uint64_t thread_id, uint64_t hosts_num,
                                        uint64_t host_id) {
        uint16_t thread_count = threads_num_per_host * hosts_num;
        uint16_t thread_id_global = thread_id + threads_num_per_host * host_id;
        cxlalloc_init_process("cxl_pod", 2, "shm", default_cxl_mem_size, thread_count, thread_id_global);
        LOG(INFO) << "cxlalloc initialized for thread " << thread_id << " (global ID = " << thread_id_global
                  << ") on host " << host_id;
    }

    // backward compatibility
    void* cxlalloc_malloc_wrapper(uint64_t size, int category, uint64_t metadata_size, uint64_t data_size) {
        // collect statistics
        switch (category) {
        case INDEX_ALLOCATION:
            size_total_hw_cc_usage.fetch_add(size);
            size_index_usage.fetch_add(size);
            break;
        case DATA_ALLOCATION:
            size_total_hw_cc_usage.fetch_add(metadata_size);
            size_metadata_usage.fetch_add(metadata_size);
            size_data_usage.fetch_add(data_size);
            break;
        case TRANSPORT_ALLOCATION:
            size_transport_usage.fetch_add(size);
            break;
        case MISC_ALLOCATION:
            size_total_hw_cc_usage.fetch_add(size);
            size_misc_usage.fetch_add(size);
            break;
        default:
            CHECK(0);
        }

        return cxlalloc_malloc(size);
    }

    void cxlalloc_free_wrapper(void* ptr, uint64_t size, int category, uint64_t metadata_size, uint64_t data_size) {
        // collect statistics
        switch (category) {
        case INDEX_FREE:
            size_total_hw_cc_usage.fetch_sub(size);
            size_index_usage.fetch_sub(size);
            break;
        case DATA_FREE:
            size_total_hw_cc_usage.fetch_sub(metadata_size);
            size_metadata_usage.fetch_sub(metadata_size);
            size_data_usage.fetch_sub(data_size);
            break;
        case TRANSPORT_FREE:
            size_transport_usage.fetch_sub(size);
            break;
        case MISC_FREE:
            size_total_hw_cc_usage.fetch_sub(size);
            size_misc_usage.fetch_sub(size);
            break;
        default:
            CHECK(0);
        }
    }

    // new APIs
    void* cxlalloc_malloc_wrapper(uint64_t size, int category) {
        // collect statistics
        switch (category) {
        case INDEX_ALLOCATION:
            size_total_hw_cc_usage.fetch_add(size);
            size_index_usage.fetch_add(size);
            break;
        case METADATA_ALLOCATION:
            size_total_hw_cc_usage.fetch_add(size);
            size_metadata_usage.fetch_add(size);
            break;
        case DATA_ALLOCATION:
            size_data_usage.fetch_add(size);
            break;
        case TRANSPORT_ALLOCATION:
            size_transport_usage.fetch_add(size);
            break;
        case MISC_ALLOCATION:
            size_total_hw_cc_usage.fetch_add(size);
            size_misc_usage.fetch_add(size);
            break;
        default:
            CHECK(0);
        }

        return cxlalloc_malloc(size);
    }

    void cxlalloc_free_wrapper(void* ptr, uint64_t size, int category) {
        // collect statistics
        switch (category) {
        case INDEX_FREE:
            size_total_hw_cc_usage.fetch_sub(size);
            size_index_usage.fetch_sub(size);
            break;
        case METADATA_FREE:
            size_total_hw_cc_usage.fetch_sub(size);
            size_metadata_usage.fetch_sub(size);
            break;
        case DATA_FREE:
            size_data_usage.fetch_sub(size);
            break;
        case TRANSPORT_FREE:
            size_transport_usage.fetch_sub(size);
            break;
        case MISC_FREE:
            size_total_hw_cc_usage.fetch_sub(size);
            size_misc_usage.fetch_sub(size);
            break;
        default:
            CHECK(0);
        }
    }

    static void commit_shared_data_initialization(uint64_t root_index, const void* shared_data) {
        cxlalloc_set_root(root_index, shared_data);
    }

    static void wait_and_retrieve_cxl_shared_data(uint64_t root_index, void*& shared_data) {
        while (true) {
            shared_data = cxlalloc_get_root(root_index);
            if (shared_data != nullptr)
                break;
        }
    }

    uint64_t get_stats(int category) {
        switch (category) {
        case INDEX_USAGE:
            return size_index_usage;
        case METADATA_USAGE:
            return size_metadata_usage;
        case DATA_USAGE:
            return size_data_usage;
        case TRANSPORT_USAGE:
            return size_transport_usage;
        case MISC_USAGE:
            return size_misc_usage;
        case TOTAL_HW_CC_USAGE:
            return size_total_hw_cc_usage;
        case TOTAL_USAGE:
            return size_index_usage + size_metadata_usage + size_data_usage + size_transport_usage
                   + size_misc_usage; // does not need to be consistent
        default:
            CHECK(0);
        }
    }

    void print_stats() {
        LOG(INFO) << "local CXL memory usage:"
                  << " size_index_usage: " << get_stats(INDEX_USAGE)
                  << " size_metadata_usage: " << get_stats(METADATA_USAGE)
                  << " size_data_usage: " << get_stats(DATA_USAGE)
                  << " size_transport_usage: " << get_stats(TRANSPORT_USAGE)
                  << " size_misc_usage: " << get_stats(MISC_USAGE)
                  << " total_size_hw_cc_usage: " << get_stats(TOTAL_HW_CC_USAGE)
                  << " total_usage: " << get_stats(TOTAL_USAGE);
    }

  private:
    std::atomic<uint64_t> size_index_usage{0};
    std::atomic<uint64_t> size_metadata_usage{0};
    std::atomic<uint64_t> size_data_usage{0};
    std::atomic<uint64_t> size_transport_usage{0};
    std::atomic<uint64_t> size_misc_usage{0};

    std::atomic<uint64_t> size_total_hw_cc_usage{0};
};

[[deprecated]] inline CXLMemory cxl_memory;

// -----------------------------------------------------------------------------------------------
// New CXL Memory Design
// -----------------------------------------------------------------------------------------------

constexpr uint64_t cxl_message_buffers_root_index = 0;
constexpr uint64_t cxl_data_migration_root_index = 1;
constexpr uint64_t cxl_lru_trackers_root_index = 2;
constexpr uint64_t cxl_global_epoch_root_index = 3;
constexpr uint64_t cxl_global_ebr_meta_root_index = 4;
constexpr uint64_t cxl_gradus_hot_state_root_index = 7;
constexpr uint64_t cxl_global_hotset_offset_root_index = 8;

// Reserve the same byte range in cxlalloc for allocation/reclamation only.
// Payload bytes live on a physically separate device, never a WB alias.
inline void free_cxl_allocation(void* ptr) {
    if (SwccRegion::contains(ptr)) {
        ptr = cxlalloc_offset_to_pointer(static_cast<std::byte*>(ptr) - SwccRegion::base);
    }
    cxlalloc_free(ptr);
}

inline uint64_t cxl_pointer_to_offset(const void* ptr) {
    if (SwccRegion::contains(ptr)) {
        return SwccRegion::tag | (static_cast<const std::byte*>(ptr) - SwccRegion::base);
    }
    uint64_t offset = 0;
    bool success = cxlalloc_pointer_to_offset(ptr, &offset);
    if (!success) {
        LOG(DFATAL) << "Failed to get cxl offset from pointer.";
    }
    return offset;
}

inline void* cxl_offset_to_pointer(const uint64_t offset) {
    if (SwccRegion::base && (offset & SwccRegion::tag)) {
        CHECK_LT(offset & ~SwccRegion::tag, SwccRegion::length);
        return SwccRegion::base + (offset & ~SwccRegion::tag);
    }
    return cxlalloc_offset_to_pointer(offset);
}

// Local objects use the same epoch mechanism as CXL objects, but must be
// reclaimed with the process allocator instead of cxlalloc_free.
enum class CXLCCType { HWcc, SWcc, Local };

/**
 * @brief Offset pointer type in CXL memory.
 *
 * @tparam T Object type.
 */
template <typename T> using CXLOffsetPtr = boost::interprocess::offset_ptr<T>;

/**
 * @brief Memory usage tracker.
 */
struct MemoryUsage {
    void add_usage(uint64_t usage) {
        uint64_t current = current_usage.fetch_add(usage);
        current += usage;
        uint64_t peak = peak_usage.load();
        while (true) {
            if (current <= peak) {
                break;
            }
            if (peak_usage.compare_exchange_weak(peak, current)) {
                break;
            }
        }
    }

    void sub_usage(uint64_t usage) { current_usage.fetch_sub(usage); }

    void retire_usage(uint64_t usage) { retired_usage.fetch_add(usage); }

    void reclaim_usage(uint64_t usage) {
        current_usage.fetch_sub(usage);
        retired_usage.fetch_sub(usage);
    }

    uint64_t effective_usage() const {
        uint64_t current = current_usage.load(std::memory_order_relaxed);
        uint64_t retired = retired_usage.load(std::memory_order_relaxed);
        return current > retired ? current - retired : 0;
    }

    std::atomic<uint64_t> current_usage{0};
    std::atomic<uint64_t> retired_usage{0};
    std::atomic<uint64_t> peak_usage{0};
};

/// Hardware CC usage tracker
inline MemoryUsage* HWcc;
/// Software CC usage tracker
inline MemoryUsage* SWcc;

constexpr std::size_t hwcc_usage_root = 5;
constexpr std::size_t swcc_usage_root = 6;

inline void commit_shared_data_initialization(const uint64_t root_index, const void* shared_data) {
    cxlalloc_set_root(root_index, shared_data);
}

inline void* wait_and_retrieve_cxl_shared_data(const uint64_t root_index) {
    void* shared_data = nullptr;
    while (!shared_data) {
        shared_data = cxlalloc_get_root(root_index);
    }
    return shared_data;
}

inline void init_cxlalloc_for_given_thread(const uint64_t threads_num_per_host, const uint64_t thread_id,
                                           const uint64_t hosts_num, const uint64_t host_id) {
    constexpr std::size_t default_cxl_mem_size = (((1024 * 1024 * 1024) + 64 * 1024) * 16ull);
    uint16_t thread_count = threads_num_per_host * hosts_num;
    uint16_t thread_id_global = thread_id + threads_num_per_host * host_id;
    
    static std::atomic_flag process_init_flag = ATOMIC_FLAG_INIT;
    static std::atomic<bool> is_cxlalloc_initialized{false};
    if (!process_init_flag.test_and_set()) {
        cxlalloc_init_process("cxl_pod", 2, "shm", default_cxl_mem_size, thread_count, thread_id_global);
        if (host_id == 0 && HWcc == nullptr && SWcc == nullptr) {
            // HWcc tracker and Swcc tracker should be allocated in HWcc memory
            HWcc = reinterpret_cast<MemoryUsage*>(cxlalloc_malloc(sizeof(MemoryUsage)));
            new (HWcc) MemoryUsage();
            SWcc = reinterpret_cast<MemoryUsage*>(cxlalloc_malloc(sizeof(MemoryUsage)));
            new (SWcc) MemoryUsage();
            commit_shared_data_initialization(hwcc_usage_root, HWcc);
            commit_shared_data_initialization(swcc_usage_root, SWcc);
        } else {
            HWcc = reinterpret_cast<MemoryUsage*>(wait_and_retrieve_cxl_shared_data(hwcc_usage_root));
            SWcc = reinterpret_cast<MemoryUsage*>(wait_and_retrieve_cxl_shared_data(swcc_usage_root));
        }
        is_cxlalloc_initialized.store(true);
    } else {
        // wait for the first thread to initialize cxlalloc and the shared data, then initialize cxlalloc for this thread
        while (!is_cxlalloc_initialized.load()) {
            std::this_thread::yield();
        }
        cxlalloc_init_thread(thread_id_global);
    }
    LOG(INFO) << "cxlalloc initialized for thread " << thread_id << " (global ID = " << thread_id_global << ") on host "
              << host_id << ", HWcc tracker at offset " << cxl_pointer_to_offset(HWcc) << ", SWcc tracker at offset "
              << cxl_pointer_to_offset(SWcc);
}

/**
 * @brief  STL-compatible allocator backed by CXL memory.
 *
 * @tparam T Object type.
 * @tparam MT Memory usage tracker type.
 */
template <typename T, CXLCCType MT> class CXLAllocator {

  public:
    using value_type = T;
    using pointer = CXLOffsetPtr<T>;
    using is_always_equal = std::true_type;

    constexpr CXLAllocator() noexcept = default;

    constexpr CXLAllocator(const CXLAllocator&) noexcept = default;

    template <class U> constexpr explicit CXLAllocator(const CXLAllocator<U, MT>& other) noexcept {};

    template <class U> struct rebind { using other = CXLAllocator<U, MT>; };

    template <typename... Args> static constexpr pointer create(Args&&... args) {
        pointer p = allocate(1);
        construct(p, std::forward<Args>(args)...);
        return p;
    }

    static constexpr pointer allocate(const std::size_t n) {
        void* p = cxlalloc_malloc( n * sizeof(T));

        if (!p)
            throw std::bad_alloc();

        auto tracker = MT == CXLCCType::HWcc ? HWcc : SWcc;
        CHECK(tracker != nullptr) << "CXLAllocator: tracker is null";

        if constexpr (MT == CXLCCType::SWcc) {
            if (SwccRegion::base) {
                auto offset = cxl_pointer_to_offset(p);
                CHECK(offset < SwccRegion::length);
                CHECK(n * sizeof(T) <= SwccRegion::length - offset);
                p = SwccRegion::base + offset;
            }
        }
        tracker->add_usage(n * sizeof(T));

        return pointer(reinterpret_cast<T*>(reinterpret_cast<std::byte*>(p)));
    }

    template <typename... Args> static constexpr void construct(pointer p, Args&&... args) {
        std::construct_at(p.get(), std::forward<Args>(args)...);
    }

    static constexpr void deallocate(pointer p, const std::size_t n = 1)  {
        if (!p)
            return;

        free_cxl_allocation(p.get());

        auto tracker = MT == CXLCCType::HWcc ? HWcc : SWcc;
        CHECK(tracker != nullptr) << "CXLAllocator: tracker is null";
        tracker->sub_usage(n * sizeof(T));
    }
};

template <typename T> using CXLHWccAllocator = CXLAllocator<T, CXLCCType::HWcc>;
template <typename T> using CXLSWccAllocator = CXLAllocator<T, CXLCCType::SWcc>;

/**
 * @brief  Deleter for std::unique_ptr using CXLAllocator.
 *
 * @tparam T Object type.
 * @tparam MT MemoryUsage tracker type.
 */
template <typename T, CXLCCType MT> class CXLDeleter {
  public:
    constexpr CXLDeleter() noexcept : allocator() {}
    constexpr CXLDeleter(const CXLAllocator<T, MT>& alloc) noexcept : allocator(alloc) {}
    template <typename U, typename = std::enable_if_t<std::is_convertible_v<U*, T*>>>
    constexpr CXLDeleter(const CXLDeleter<U, MT>& d) noexcept {}

    constexpr void operator()(T* ptr) noexcept {
        if (ptr) {
            std::allocator_traits<CXLAllocator<T, MT>>::destroy(allocator, ptr);
            std::allocator_traits<CXLAllocator<T, MT>>::deallocate(allocator, ptr, 1);
        }
    }

  private:
    CXLAllocator<T, MT> allocator;
};

template <class T, CXLCCType MT> using cxl_unique_ptr = std::unique_ptr<T, CXLDeleter<T, MT>>;
template <class T> using cxl_hwcc_unique_ptr = cxl_unique_ptr<T, CXLCCType::HWcc>;
template <class T> using cxl_swcc_unique_ptr = cxl_unique_ptr<T, CXLCCType::SWcc>;

template <class T, CXLCCType MT> using cxl_vector = std::vector<T, CXLAllocator<T, MT>>;
template <class T> using cxl_hwcc_vector = cxl_vector<T, CXLCCType::HWcc>;
template <class T> using cxl_swcc_vector = cxl_vector<T, CXLCCType::SWcc>;

/**
 * @brief  Construct an object in CXL memory and wrap it in std::unique_ptr with CXLDeleter.
 *
 * @tparam T Object type.
 * @tparam MT MemoryUsage tracker type.
 * @tparam Args Constructor argument types.
 * @param args Constructor arguments.
 * @return cxl_unique_ptr<T, MT>
 */
template <typename T, CXLCCType MT, typename... Args> cxl_unique_ptr<T, MT> make_cxl_unique(Args&&... args) {
    CXLAllocator<T, MT> allocator;
    CXLOffsetPtr<T> raw_ptr = allocator.create(std::forward<Args>(args)...);
    return cxl_unique_ptr<T, MT>(raw_ptr.get(), CXLDeleter<T, MT>(allocator));
}

template <typename T, typename... Args> cxl_hwcc_unique_ptr<T> make_cxl_hwcc_unique(Args&&... args) {
    return make_cxl_unique<T, CXLCCType::HWcc>(std::forward<Args>(args)...);
}

template <typename T, typename... Args> cxl_swcc_unique_ptr<T> make_cxl_swcc_unique(Args&&... args) {
    return make_cxl_unique<T, CXLCCType::SWcc>(std::forward<Args>(args)...);
}

} // namespace star
