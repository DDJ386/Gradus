//
// Created by Yi Lu on 7/14/18.
//

#pragma once

#include "SpinLock.h"
#include "common/CXLMemory.h"
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <functional>
#include <glog/logging.h>
#include <mutex>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace star {

template <std::size_t N, class KeyType, class ValueType, template <typename> class Allocator = std::allocator>
class HashMap {
  public:
    using hasher = std::hash<KeyType>;
    using allocator_t = Allocator<std::pair<const KeyType, ValueType>>;
    using hashmap_t = std::unordered_map<KeyType, ValueType, std::hash<KeyType>, std::equal_to<KeyType>, allocator_t>;

    bool remove(const KeyType& key) {
        return _applyAt(
            [&key](hashmap_t& map) {
                auto it = map.find(key);
                if (it == map.end()) {
                    return false;
                } else {
                    map.erase(it);
                    return true;
                }
            },
            bucketNo(key));
    }

    bool contains(const KeyType& key) {
        return _applyAt([&key](const hashmap_t& map) { return map.count(key); },
                        bucketNo(key));
    }

    bool insert(const KeyType& key, const ValueType& value)
    requires(std::is_copy_assignable_v<ValueType> && std::is_copy_constructible_v<ValueType>) {
        return _applyAt(
            [&key, &value](hashmap_t& map) {
                if (map.contains(key)) {
                    return false;
                }
                map[key] = value;
                return true;
            },
            bucketNo(key));
    }

    template <class... Args> bool emplace(Args... args) {
        const auto& key = std::get<0>(std::forward_as_tuple(args...));
        return _applyAt(
            [&key, &args...](hashmap_t& map) {
                if (map.contains(key)) {
                    return false;
                }
                map.emplace(std::forward<Args>(args)...);
                return true;
            },
            bucketNo(key));
    }

    template <class... Args>
    bool try_emplace(const KeyType& key, Args&&... args) {
        return _applyAt(
            [&key, &args...](hashmap_t& map) {
                auto [it, inserted] = map.try_emplace(key, std::forward<Args>(args)...);
                return inserted;
            },
            bucketNo(key));
    }

    ValueType& operator[](const KeyType& key) {
        return _applyAtRef([&key](hashmap_t& map) -> ValueType& { return map[key]; },
                           bucketNo(key));
    }

    std::size_t size() {
        return _fold(0, [](std::size_t totalSize, const hashmap_t& map) {
            return totalSize + map.size();
        });
    }

    void clear() {
        _map([](hashmap_t& map) { map.clear(); });
    }

    void iterate_non_const(std::function<void(const KeyType&, ValueType&)> processor,
                           const std::function<void()>& unlock_processor) {
        std::vector<std::size_t> bucket_counts(N);
        std::size_t max_bucket_count = 0;
        for (std::size_t i = 0; i < N; ++i) {
            // locks_[i].lock();
            std::size_t bucket_count = maps_[i].bucket_count();
            // locks_[i].unlock();
            bucket_counts[i] = bucket_count;
            max_bucket_count = std::max(max_bucket_count, bucket_count);
        }

        for (std::size_t j = 0; j < max_bucket_count; ++j) {
            for (std::size_t i = 0; i < N; ++i) {
                if (j >= bucket_counts[i])
                    continue;
                // locks_[i].lock();
                auto bucket_idx = j;
                auto bucket_end = maps_[i].end(bucket_idx);
                for (auto it = maps_[i].begin(bucket_idx); it != bucket_end; ++it) {
                    processor(it->first, it->second);
                }
                // locks_[i].unlock();
                unlock_processor();
            }
            unlock_processor();
        }
    }

    void iterate(std::function<void(const KeyType&, const ValueType&)> processor,
                 const std::function<void()>& unlock_processor) {
        std::vector<std::size_t> bucket_counts(N);
        std::size_t max_bucket_count = 0;
        for (std::size_t i = 0; i < N; ++i) {
            // locks_[i].lock();
            std::size_t bucket_count = maps_[i].bucket_count();
            // locks_[i].unlock();
            bucket_counts[i] = bucket_count;
            max_bucket_count = std::max(max_bucket_count, bucket_count);
        }

        for (std::size_t j = 0; j < max_bucket_count; ++j) {
            for (std::size_t i = 0; i < N; ++i) {
                if (j >= bucket_counts[i])
                    continue;
                // locks_[i].lock();
                auto bucket_idx = j;
                auto bucket_end = maps_[i].cend(bucket_idx);
                for (auto it = maps_[i].cbegin(bucket_idx); it != bucket_end; ++it) {
                    processor(it->first, it->second);
                }
                // locks_[i].unlock();
                unlock_processor();
            }
            unlock_processor();
        }
    }

  private:
    template <class ApplyFunc> auto& _applyAtRef(ApplyFunc applyFunc, std::size_t i) {
        DCHECK(i < N) << "index " << i << " is greater than " << N;
        std::lock_guard<SpinLock> lg(locks_[i]);
        auto& result = applyFunc(maps_[i]);
        return result;
    }

    template <class ApplyFunc> auto _applyAt(ApplyFunc applyFunc, std::size_t i) {
        DCHECK(i < N) << "index " << i << " is greater than " << N;
        std::lock_guard<SpinLock> lg(locks_[i]);
        auto result = applyFunc(maps_[i]);
        return result;
    }

    template <class MapFunc> void _map(MapFunc mapFunc) {
        for (auto i = 0u; i < N; i++) {
            std::lock_guard<SpinLock> lg(locks_[i]);
            mapFunc(maps_[i]);
        }
    }

    template <class T, class FoldFunc> auto _fold(const T& firstValue, FoldFunc foldFunc) {
        T finalValue = firstValue;
        for (auto i = 0u; i < N; i++) {
            std::lock_guard<SpinLock> lg(locks_[i]);
            finalValue = foldFunc(finalValue, maps_[i]);
        }
        return finalValue;
    }

    auto bucketNo(const KeyType& key) { return hasher_(key) % N; }

  private:
    hasher hasher_;
    hashmap_t maps_[N];
    SpinLock locks_[N];
};

template <class KeyType, class ValueType, template <typename> class Allocator = std::allocator> class UnsafeHashMap {
  public:
    using allocator_t = Allocator<std::pair<const KeyType, ValueType>>;
    using hashmap_t = std::unordered_map<KeyType, ValueType, std::hash<KeyType>, std::equal_to<KeyType>, allocator_t>;

    bool remove(const KeyType& key) {
        auto it = map.find(key);
        if (it == map.end()) {
            return false;
        } else {
            map.erase(it);
            return true;
        }
    }

    ValueType* search(const KeyType& key) {
        auto it = map.find(key);
        if (it == map.end()) {
            return nullptr;
        }
        return &it->second;
    }

    bool contains(const KeyType& key) { return map.contains(key); }

    bool insert(const KeyType& key, const ValueType& value) {
        if (map.contains(key)) {
            return false;
        }
        map[key] = value;
        return true;
    }

    ValueType& operator[](const KeyType& key) { return map[key]; }

    std::size_t size() { return map.size(); }

    void clear() { map.clear(); }

  private:
    hashmap_t map;
};

template <std::size_t N, class KeyType, class ValueType>
using CXLSWccHashMap = HashMap<N, KeyType, ValueType, CXLSWccAllocator>;

template <std::size_t N, class KeyType, class ValueType>
using CXLHWccHashMap = HashMap<N, KeyType, ValueType, CXLHWccAllocator>;

} // namespace star
