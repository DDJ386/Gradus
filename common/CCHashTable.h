#pragma once

#include "common/AtomicOffsetPtr.h"
#include "common/CXLMemory.h"

#include <boost/interprocess/offset_ptr.hpp>
#include <algorithm>
#include <cstddef>
#include <stdint.h>

namespace star {

class CCHashTable {
  public:
    CCHashTable(uint64_t bucket_cnt) : bucket_cnt(bucket_cnt) {
                buckets = CXLHWccAllocator<CCBucket>::allocate(bucket_cnt);
        for (int i = 0; i < bucket_cnt; i++)
            new (&buckets[i]) CCBucket();
    }

    char* search(uint64_t key) {
        CCBucket* cur_bkt = &buckets[hash(key)];
        return cur_bkt->search(key);
    }

    bool insert(uint64_t key, char* row) {
        CCBucket* cur_bkt = &buckets[hash(key)];
        return cur_bkt->insert(key, row);
    }

    bool remove(uint64_t key, char* row) {
        CCBucket* cur_bkt = &buckets[hash(key)];
        return cur_bkt->remove(key, row);
    }

  private:
    class CCNode {
      public:
        CCNode(uint64_t key) {
            this->key = key;
            next = nullptr;
            row = nullptr;
        }

        uint64_t key;
        boost::interprocess::offset_ptr<char> row;
        boost::interprocess::offset_ptr<CCNode> next;
    };

    class CCBucket {
      public:
        CCBucket() {
            first_node = nullptr;
            pthread_spin_init(&latch, PTHREAD_PROCESS_SHARED);
        }

        char* search(uint64_t key) {
            CCNode* node = nullptr;
            char* ret = nullptr;

            pthread_spin_lock(&latch);
            node = find_node(key);
            // note that we never delete the node
            // so we need to check if it is empty
            if (node != nullptr) {
                ret = node->row.get();
            }
            pthread_spin_unlock(&latch);
            return ret;
        }

        bool insert(uint64_t key, char* row) {
            CCNode* node = nullptr;
            bool ret = false;

            pthread_spin_lock(&latch);
            node = find_node(key);
            if (node == nullptr) {
                node = CXLHWccAllocator<CCNode>::allocate(1).get();
                new (node) CCNode(key);
                node->row = row;
                ret = true;
                node->next = first_node.get(); // insert node into bucket head
                first_node = node;
            } else {
                // Removed keys leave a tombstone node so the bucket chain stays
                // stable; a later migration may reuse that key.
                if (node->row == nullptr) {
                    node->row = row;
                    ret = true;
                } else {
                    ret = false;
                }
            }
            pthread_spin_unlock(&latch);
            return ret;
        }

        bool remove(uint64_t key, char* row) {
            bool ret = false;

            pthread_spin_lock(&latch);
            CCNode* prev = nullptr;
            CCNode* node = first_node.get();
            while (node != nullptr) {
                if (node->key == key) {
                    if (row == nullptr || node->row.get() == row) {
                        // Bucket accesses are serialized by this latch. Search
                        // returns only the row pointer, never a CCNode pointer,
                        // so the index node can be unlinked and reclaimed here.
                        if (prev == nullptr) {
                            first_node = node->next;
                        } else {
                            prev->next = node->next;
                        }
                        CXLHWccAllocator<CCNode>::deallocate(node);
                        ret = true;
                    }
                    break;
                }
                prev = node;
                node = node->next.get();
            }
            pthread_spin_unlock(&latch);
            return ret;
        }

      private:
        CCNode* find_node(uint64_t key) {
            CCNode* cur_node = first_node.get();

            while (cur_node != nullptr) {
                if (cur_node->key == key) {
                    return cur_node;
                }
                cur_node = cur_node->next.get();
            }
            return nullptr;
        }

        boost::interprocess::offset_ptr<CCNode> first_node;
        pthread_spinlock_t latch;
    };

  public:
    // Keep the up-front bucket arrays around half of the HWcc budget, leaving
    // the rest for migrated rows, index nodes, and runtime allocations.
    static uint64_t bucket_count_for_budget(uint64_t hw_cc_budget,
                                            std::size_t table_count,
                                            uint64_t already_used = 0,
                                            uint64_t reserved_bytes = 0) {
        const auto total_bucket_bytes = table_count * sizeof(CCBucket);
        if (total_bucket_bytes == 0)
            return 1;
        const auto target_budget = hw_cc_budget / 2;
        const auto accounted = already_used > target_budget - std::min(target_budget, reserved_bytes)
                                   ? target_budget
                                   : already_used + reserved_bytes;
        const auto available = target_budget > accounted ? target_budget - accounted : 0;
        return std::max<uint64_t>(1, available / total_bucket_bytes);
    }

  private:
    uint64_t hash(uint64_t key) { return (key ^ (key / bucket_cnt)) % bucket_cnt; }

    boost::interprocess::offset_ptr<CCBucket> buckets;
    uint64_t bucket_cnt;
};

} // namespace star
