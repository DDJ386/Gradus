//
// Created by Yibo Huang on 8/8/24.
//

#pragma once

#include "common/SpinLock.h"
#include "cxlalloc.h"

#include <glog/logging.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <new>
#include <type_traits>
#include <utility>

namespace star {

class CXLMemory {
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

    static constexpr uint64_t default_cxl_mem_size =
        (((1024 * 1024 * 1024) + 64 * 1024) * (uint64_t)16);

    static constexpr uint64_t cxl_transport_root_index = 0;
    static constexpr uint64_t cxl_data_migration_root_index = 1;
    static constexpr uint64_t cxl_lru_trackers_root_index = 2;
    static constexpr uint64_t cxl_global_epoch_root_index = 3;
    static constexpr uint64_t cxl_global_ebr_meta_root_index = 4;

    void init_cxlalloc_for_given_thread(uint64_t threads_num_per_host,
                                        uint64_t thread_id,
                                        uint64_t hosts_num,
                                        uint64_t host_id) {
        cxlalloc_init_backend("ivshmem");
        cxlalloc_init("SS",
                      default_cxl_mem_size,
                      thread_id + threads_num_per_host * host_id,
                      threads_num_per_host * hosts_num,
                      host_id,
                      hosts_num);
        LOG(INFO) << "cxlalloc initialized for thread " << thread_id
                  << " (global ID = " << thread_id + threads_num_per_host * host_id << ") on host "
                  << host_id;
    }

    // backward compatibility
    void* cxlalloc_malloc_wrapper(uint64_t size,
                                  int category,
                                  uint64_t metadata_size,
                                  uint64_t data_size) {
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

    void cxlalloc_free_wrapper(
        void* ptr, uint64_t size, int category, uint64_t metadata_size, uint64_t data_size) {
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

inline CXLMemory cxl_memory;

class cxl_addr_base {
  public:
    template <typename T, typename = std::enable_if_t<std::is_same_v<T, std::ptrdiff_t>>>
    T operator+(const T& offset) const {
        return static_cast<ptrdiff_t>(offset) + static_cast<char*>(get());
    }

    static void* get() {
        static void* addr = cxlalloc_offset_to_pointer(0);
        return addr;
    }
};

template <typename T> class CXLOffsetPtr {
  public:
    using element_type = T;
    using pointer = T*;
    using reference = T&;
    using value_type = std::remove_volatile_t<std::remove_const_t<T>>;
    using difference_type = std::ptrdiff_t;
    using iterator_category = std::random_access_iterator_tag;

    CXLOffsetPtr() : _offset(0) {}

    CXLOffsetPtr(std::nullptr_t) : _offset(0) {}

    template <typename U> CXLOffsetPtr(U* ptr) : _offset(ptr ? difference(ptr, cxl_addr_base::get()) : 0) {}

    CXLOffsetPtr(const CXLOffsetPtr& other) = default;

    template <typename U> CXLOffsetPtr(const CXLOffsetPtr<U>& other) : _offset(other.offset()) {}

    T* get() const { return reinterpret_cast<T*>(reinterpret_cast<char*>(cxl_addr_base::get()) + _offset); }
    T& operator*() const { return *get(); }
    T* operator->() const { return get(); }
    T& operator[](difference_type idx) const { return get()[idx]; }
    explicit operator bool() const { return get() != nullptr; }

    CXLOffsetPtr& operator=(T* ptr) {
        _offset = ptr ? difference(ptr, cxl_addr_base::get()) : 0;
        return *this;
    }
    CXLOffsetPtr& operator=(const CXLOffsetPtr& other) = default;
    CXLOffsetPtr& operator+=(difference_type n) {
        _offset += n * sizeof(T);
        return *this;
    }
    CXLOffsetPtr& operator-=(difference_type n) {
        _offset -= n * sizeof(T);
        return *this;
    }
    CXLOffsetPtr operator+(difference_type n) const {
        CXLOffsetPtr tmp(*this);
        tmp += n;
        return tmp;
    }
    CXLOffsetPtr operator-(difference_type n) const {
        CXLOffsetPtr tmp(*this);
        tmp -= n;
        return tmp;
    }
    difference_type operator-(const CXLOffsetPtr& other) const { return (_offset - other._offset) / sizeof(T); }
    CXLOffsetPtr& operator++() {
        _offset += sizeof(T);
        return *this;
    }
    CXLOffsetPtr operator++(int) {
        CXLOffsetPtr tmp(*this);
        ++(*this);
        return tmp;
    }
    CXLOffsetPtr& operator--() {
        _offset -= sizeof(T);
        return *this;
    }
    CXLOffsetPtr operator--(int) {
        CXLOffsetPtr tmp(*this);
        --(*this);
        return tmp;
    }

    static CXLOffsetPtr pointer_to(T& r) { return CXLOffsetPtr(CXLOffsetPtr<T>(&r)); }

    friend auto operator<=>(const CXLOffsetPtr& a, const CXLOffsetPtr& b) = default;

    template <class U> using rebind = CXLOffsetPtr<U>;

    std::ptrdiff_t offset() const { return _offset; }

  private:
    constexpr std::ptrdiff_t difference(const void* a, const void* b) const {
        return reinterpret_cast<const char*>(a) - reinterpret_cast<const char*>(b);
    }
    std::ptrdiff_t _offset;
};

/**
 * @brief Helper tracking memory usage.
 */
struct MemoryUsage {
    void add_usage(uint64_t usage) {
        std::lock_guard<SpinLock> lock(_l);
        current_usage += usage;
        if (current_usage > peak_usage) {
            peak_usage = current_usage;
        }
    }

    void sub_usage(uint64_t usage) {
        std::lock_guard<SpinLock> lock(_l);
        current_usage -= usage;
    }

    uint64_t current_usage{0};
    uint64_t peak_usage{0};

  private:
    SpinLock _l;
};

inline MemoryUsage HWcc; // Hardware CC usage tracker
inline MemoryUsage SWcc; // Software CC usage tracker

/**
 * @brief STL-compatible allocator backed by CXL memory.
 * @tparam T Object type.
 * @tparam US MemoryUsage tracker instance.
 */
template <typename T, MemoryUsage& US> class CXLAllocator {

  public:
    using value_type = T;
    using pointer = CXLOffsetPtr<T>;
    using is_always_equal = std::true_type;

    constexpr CXLAllocator() noexcept : usage_tracker(US) {}

    constexpr CXLAllocator(const CXLAllocator&) noexcept = default;

    template <class U>
    constexpr CXLAllocator(const CXLAllocator<U, US>& other) noexcept : usage_tracker(US){};

    template <class U> struct rebind { using other = CXLAllocator<U, US>; };

    template <typename... Args> pointer create(Args&&... args) {
        pointer p = allocate(1);
        new (p.get()) T(std::forward<Args>(args)...);
        return p;
    }

    constexpr pointer allocate(std::size_t n) {
        void* p = cxlalloc_malloc(n * sizeof(T));
        if (!p)
            throw std::bad_alloc();
        usage_tracker.add_usage(n * sizeof(T));
        return pointer(p);
    }

    constexpr void deallocate(pointer p, std::size_t n) const {
        if (!p)
            return;
        cxlalloc_free(p.get());
        usage_tracker.sub_usage(n * sizeof(T));
    }

    constexpr const MemoryUsage& get_usage_tracker() const { return usage_tracker; }

  private:
    MemoryUsage& usage_tracker;
};

template<typename T > using HWccAllocator = CXLAllocator<T, HWcc>;
template<typename T > using SWccAllocator = CXLAllocator<T, SWcc>;

/**
 * @brief Deleter for std::unique_ptr using CXLAllocator.
 * @tparam T Object type.
 * @tparam US MemoryUsage tracker.
 */
template <typename T, MemoryUsage& US> class CXLDeleter {
  public:
    constexpr CXLDeleter() noexcept : allocator() {}
    constexpr CXLDeleter(const CXLAllocator<T, US>& alloc) noexcept : allocator(alloc) {}
    template <typename U, typename = std::enable_if_t<std::is_convertible_v<U*, T*>>>
    constexpr CXLDeleter(const CXLDeleter<U, US>& d) noexcept {}

    constexpr void operator()(T* ptr) noexcept {
        if (ptr) {
            std::allocator_traits<CXLAllocator<T, US>>::destroy(allocator, ptr);
            std::allocator_traits<CXLAllocator<T, US>>::deallocate(allocator, ptr, 1);
        }
    }

  private:
    CXLAllocator<T, US> allocator;
};

/**
 * @brief Convenience alias for unique_ptr with CXLDeleter.
 */
template <class T, MemoryUsage& US> using cxl_unique_ptr = std::unique_ptr<T, CXLDeleter<T, US>>;
template <class T, MemoryUsage& US> using cxl_vector = std::vector<T, CXLAllocator<T, US>>;

/**
 * @brief Construct an object in CXL memory and wrap it in std::unique_ptr with CXLDeleter.
 * @tparam T Object type.
 * @tparam M MemoryUsage tracker.
 * @param args Constructor arguments.
 * @return CXLUniquePtr<T, M>
 * @throws std::bad_alloc if allocation fails.
 */
template <typename T, MemoryUsage& M, typename... Args>
cxl_unique_ptr<T, M> make_cxl_unique(Args&&... args) {
    CXLAllocator<T, M> allocator;
    CXLOffsetPtr<T> raw_ptr = allocator.allocate(1);
    if (!raw_ptr)
        throw std::bad_alloc();
    new (raw_ptr.get()) T(std::forward<Args>(args)...);
    return cxl_unique_ptr<T, M>(raw_ptr.get(), CXLDeleter<T, M>(allocator));
}

} // namespace star
