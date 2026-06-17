#pragma once
// Adapted from
// https://github.com/zxjcarrot/spitfire/blob/main/include/engine/btreeolc.h
// Contributors: Jie Hou, Yilin Chen, Xinjing ZHou
#include "common/btree_olc/EBR.h"

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstring>
#include <deque>
#include <functional>
#include <glog/logging.h>
#include <immintrin.h>
#include <iostream>
#include <memory>
#include <queue>
#include <random>
#include <sched.h>
#include <thread>
#include <tuple>
#include <type_traits> // std::{enable_if,is_trivially_copyable}
#include <utility>
#include <vector>

namespace btreeolc {

class DeferCode {
  public:
    DeferCode(std::function<void()> f_) : f(f_) {}
    ~DeferCode() { f(); }

  private:
    std::function<void()> f;
};

inline uint32_t AllocateRWSpinLatchThreadId() {
    static std::atomic<uint32_t> RWSpinLatchThreadIdAlloc{0};
    return RWSpinLatchThreadIdAlloc.fetch_add(1) + 1;
}

inline thread_local uint32_t RWSpinLatchThreadId = AllocateRWSpinLatchThreadId();

constexpr float kMergeThreshold = 0.4;
constexpr uint64_t kPageSize = 4096;
constexpr uint64_t kLeafPageSize = 4096;
constexpr uint64_t kLockMask = 1 << 10;
constexpr uint64_t kReaderMask = kLockMask - 1;
constexpr uint64_t kVersionMask = ~kReaderMask;

struct LatchBase {
    /** [ version(53) | lock(1) | reader_count(10) ] */
    std::atomic<uint64_t> word{0};
};

enum class RemovePredicateResult { GOOD = 0, VALUE_HAS_OTHER_REFERENCE, VALUE_NOT_SATISFYING_PREDICATE };
enum class RemoveResult { GOOD = 0, KEY_NOT_FOUND, VALUE_HAS_OTHER_REFERENCE, VALUE_NOT_SATISFYING_PREDICATE };

[[maybe_unused]] static inline void prefetch(char* ptr, size_t len) {
    // if (ptr == nullptr) return;
    // for (char *p = ptr; p < ptr + len; p += 64) {
    //     __builtin_prefetch(p);
    // }
}

/**
 * class BPlusTree
 * This implementation assumes that KeyType has properly implemented default
 * constructor, copy-constructor, assignment-constructor, destructor. This class
 * only manages the memory occupied by the KeyType object itself. Therefore,
 * KeyType should also properly implement deep-copying and destructor. It will
 * also use move-constructor if implemented.
 * @param KeyComparator a<b -1, a==b 0, a>b 1
 * @param ValueComparator a==b 0, a!=b 1
 */
template <class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          std::size_t UpdateThreshold = 1024, uint64_t LeafPageSize = kLeafPageSize, uint64_t InnerPageSize = kPageSize,
          template <typename> typename Allocator = std::allocator>
class BPlusTree {
  public:
    template <typename T> using allocator_type = Allocator<T>;
    template <typename T> using allocator_traits = std::allocator_traits<allocator_type<T>>;
    template <typename T> using pointer = typename allocator_traits<T>::pointer;
    template <typename T> using const_pointer = typename allocator_traits<T>::const_pointer;
    /**
     * this is the element type of the leaf node
     */
    using KeyValuePair = std::pair<KeyType, ValueType>;

    /**
     * enum class NodeType - B+ Tree node type
     */
    enum class NodeType : uint8_t { BTreeInner = 1, BTreeLeaf = 2 };

    /**
     * @brief NodeLock could either be a optimistc lock or a read-read spin
     * lock. Its functionality is determined by the @RWLock parameter at
     * construction.
     */
    struct NodeLock : public LatchBase {
      public:
        NodeLock(bool isRWLock = false) {
            word = kLockMask * 2; // Optimistic Lock Initialzation
        }

        bool isLocked(uint64_t version) { return (version & kLockMask) != 0; }

        void iteratorEnter(bool& needRestart) {
            uint64_t version;
            version = word.load(std::memory_order_relaxed);
            if (isLocked(version)) {
                // acquire read lock fail
                needRestart = true;
                _mm_pause();
                return;
            }
            word.fetch_add(1);
        }

        void iteratorLeave() { word.fetch_sub(1); }

        /**
         * acquire success and increase counter
         */
        uint64_t readLockOrRestart(bool& needRestart) {
            uint64_t version;
            version = word.load(std::memory_order_relaxed);
            if (isLocked(version)) {
                // acquire read lock fail
                needRestart = true;
                _mm_pause();
            }
            return version;
        }

        void writeLockOrRestart(bool& needRestart) {
            uint64_t version;
            version = readLockOrRestart(needRestart);
            if (needRestart)
                return;

            upgradeToWriteLockOrRestart(version, needRestart);
            if (needRestart)
                return;
        }

        void upgradeToWriteLockOrRestart(uint64_t& version, bool& needRestart) {
            if ((word & kReaderMask) != 0) {
                needRestart = true;
                return;
            }
            if (word.compare_exchange_strong(version, version + kLockMask)) {
                version = version + kLockMask;
            } else {
                //_mm_pause();
                needRestart = true;
            }
        }

        void downgradeToReadLock(uint64_t& version) {
            version = word.fetch_add(kLockMask);
            version += kLockMask;
        }

        void writeUnlock() { word.fetch_add(kLockMask); }

        void checkOrRestart(uint64_t startRead, bool& needRestart) {
            readUnlockOrRestart(startRead, needRestart, false);
        }

        void readUnlockOrRestart(uint64_t startRead, bool& needRestart, bool ebr = true) {
            needRestart = needRestart || (((startRead ^ word.load()) & kVersionMask) != 0);
        }
    };

    /**
     * class NodeMetaData - Holds node metadata
     */
    class NodeMetaData {
      public:
        /** node type */
        NodeType type_;

        /** child count */
        uint16_t count_;

        NodeMetaData(NodeType nodeType) : type_(nodeType), count_(0) {}
    };

    /**
     * class BaseNode - Generic node class; inherited by leaf, inner node
     */
    class alignas(8) NodeBase : public NodeLock {
      private:
        NodeMetaData meta_;

      public:
        NodeBase(NodeType nodeType) : NodeLock(false), meta_{nodeType} {}
        NodeType getType() const { return meta_.type_; }
        uint16_t getCount() const { return meta_.count_; }
        void setCount(uint16_t count) { meta_.count_ = count; }
    };

    /**
     * We use `new[]` to allocate a block of memory, then use `placement new` to
     * construct `BTreeLeaf/BTreeInner`. So when want to free the memory
     * occupied by `BTreeLeaf/BTreeInner`, should use `delete[]`.
     */
    struct Deallocator {
        void operator()(void* n) const {
            DCHECK(((uint64_t)n) != 0xffffffffffffffffull);
            /*
             * `n` maybe `NodeType *` or `char *`. If it's `NodeType *`, NO need
             * to call its dtor manually beause there are no valid keys in that
             * page.
             */
            memset(n, 0xff, LeafPageSize);
            delete[] reinterpret_cast<char *>(n);  // free memory
        }
    };

    /**
     * class StackNodeElement - used when delete nodes recursively
     */
    struct StackNodeElement {
        NodeBase* node;
        int pos;
        uint64_t version;
    };

    /**
     * class BTreeLeaf - leaf node
     */
    class alignas(LeafPageSize) BTreeLeaf : public NodeBase {
      public:
        static constexpr uint64_t maxEntries =
            (LeafPageSize - sizeof(NodeBase) - sizeof(void* /* BTreeLeaf* */) * 2) / (sizeof(KeyValuePair));
        static_assert(maxEntries >= 3, "maxEntries of BTreeLeaf must >= 3");

        BTreeLeaf* pre_;
        BTreeLeaf* next_;

        /** This is the array that we perform search on */
        union {
            KeyType keys_[maxEntries];
        };
        union {
            ValueType values_[maxEntries];
        };

        BTreeLeaf() : NodeBase(NodeType::BTreeLeaf), pre_(nullptr), next_(nullptr) {}

        KeyType& keyAt(int i) {
            DCHECK(i >= 0 && i < maxEntries);
            return keys_[i];
        }

        ValueType& valueAt(int i) {
            DCHECK(i >= 0 && i < maxEntries);
            return values_[i];
        }

        /**
         * NOTE: used by tests
         */
        int display(std::queue<NodeBase*>& nodeQueue) {
            DCHECK(false);
            std::cout << "(";
            for (int i = 0; i < this->getCount(); i++) {
                std::cout << keys_[i];
                if (i != this->getCount() - 1) {
                    std::cout << ",";
                }
            }
            std::cout << ") ";
            return 0;
        }

        /**
         * flag is true, erase the <key, valueList>
         * otherwise, erase the <key, value>
         *
         * return true if erase successfully
         */
        bool erase(int pos, const KeyComparator& keyComp_, const ValueComparator& valueComp_, bool) {

            std::move(&keys_[pos + 1], &keys_[this->getCount()], &keys_[pos]);
            std::move(&values_[pos + 1], &values_[this->getCount()], &values_[pos]);

            std::destroy_at(&keys_[this->getCount() - 1]);
            std::destroy_at(&values_[this->getCount() - 1]);

            this->setCount(this->getCount() - 1);
            return true;
        }

        bool hasEnoughSpace(int need) { return this->getCount() + need <= (int)maxEntries; }

        /**
         * merge right `sibling`
         * `sibling` need to be reclaimed
         */
        void merge(BTreeLeaf* sibling) {
            DCHECK(hasEnoughSpace(sibling->getCount()));
            for (uint16_t i = this->getCount(); i < sibling->getCount() + this->getCount(); i++) {
                std::construct_at(&keys_[i], std::move(sibling->keys_[i - this->getCount()]));
                std::construct_at(&values_[i], std::move(sibling->values_[i - this->getCount()]));
                std::destroy_at(&sibling->keys_[i - this->getCount()]);
                std::destroy_at(&sibling->values_[i - this->getCount()]);
            }
            this->setCount(this->getCount() + sibling->getCount());
            this->next_ = sibling->next_;
            if (this->next_)
                sibling->next_->pre_ = this;
            DCHECK(((uint64_t)sibling) != 0xffffffffffffffffull);

            // deallocating sibling's memory
            EBRAddRetiredNode(sibling);
        }

        bool needMerge() { return this->getCount() / (maxEntries + 0.0) < kMergeThreshold; }

        int getSurplus() {
            int threshold = std::ceil(maxEntries * kMergeThreshold);
            return this->getCount() - threshold;
        }

        bool isFull() { return this->getCount() == maxEntries; }

        const KeyType& getMaxKey() {
            DCHECK(this->getCount());
            return keys_[this->getCount() - 1];
        }

        unsigned lowerBound(const KeyType& k, const KeyComparator& keyComp_) {
            return std::lower_bound(&keys_[0], &keys_[this->getCount()], k,
                                    [&](const KeyType& a, const KeyType& b) { return keyComp_(a, b) < 0; })
                   - &keys_[0];
        }

        /**
         * return v (in the b+tree) and false , if <k, v> already exists
         * otherwise return v and true
         */
        std::pair<ValueType&, bool> insert(const KeyType& k, const ValueType& v, const KeyComparator& keyComp_) {
            DCHECK(this->getCount() < maxEntries);
            unsigned pos = lowerBound(k, keyComp_);
            if (pos < this->getCount() && keyComp_(keys_[pos], k) == 0) {
                // already exists
                return {values_[pos], false};
            } else {
                if (pos == this->getCount()) {
                    // Placement new
                    std::construct_at(&keys_[this->getCount()], k);
                    std::construct_at(&values_[this->getCount()], v);
                } else {
                    std::construct_at(&keys_[this->getCount()], std::move(keys_[this->getCount() - 1]));
                    std::construct_at(&values_[this->getCount()], std::move(values_[this->getCount() - 1]));

                    std::move_backward(&keys_[pos], &keys_[this->getCount() - 1], &keys_[this->getCount()]);
                    std::move_backward(&values_[pos], &values_[this->getCount() - 1], &values_[this->getCount()]);

                    keys_[pos] = k;
                    values_[pos] = v;
                }
                this->setCount(this->getCount() + 1);
                return {values_[pos], true};
            }
        }

        /**
         * split leaf node
         */
        BTreeLeaf* split(KeyType& sep) {
            BTreeLeaf* newLeaf = std::to_address(allocator_type<BTreeLeaf>{}.allocate(1));
            std::construct_at(newLeaf);

            newLeaf->setCount(this->getCount() - (this->getCount() / 2));
            newLeaf->next_ = next_;
            newLeaf->pre_ = this;

            this->setCount(this->getCount() - newLeaf->getCount());
            next_ = newLeaf;
            if (newLeaf->next_)
                newLeaf->next_->pre_ = newLeaf;

            for (uint16_t i = 0; i < newLeaf->getCount(); i++) {
                std::construct_at(&newLeaf->keys_[i], std::move(keys_[i + this->getCount()]));
                std::construct_at(&newLeaf->values_[i], std::move(values_[i + this->getCount()]));
                std::destroy_at(&keys_[i + this->getCount()]);
                std::destroy_at(&values_[i + this->getCount()]);
            }

            // Note: separate key will push up to the node's parent, so deepcopy assignment should be used here.
            sep = keys_[this->getCount() - 1];

            return newLeaf;
        }
    };
    static_assert(LeafPageSize >= sizeof(BTreeLeaf), "LeafPageSize too small");

    /**
     * BTreeInner - inner node
     */
    class alignas(InnerPageSize) BTreeInner : public NodeBase {
      public:
        static constexpr uint64_t maxEntries =
            (InnerPageSize - sizeof(NodeBase)) / (sizeof(KeyType) + sizeof(void* /* NodeBase* */));
        static_assert(maxEntries >= 3, "maxEntries of BTreeInner must >= 3");

        static constexpr uint64_t childOffset = maxEntries * sizeof(KeyType);

        union {
            KeyType keys_[maxEntries];
        };
        union {
            NodeBase* children_[maxEntries];
        };

        BTreeInner() : NodeBase(NodeType::BTreeInner) {}

        KeyType& keyAt(int i) {
            DCHECK(i >= 0 && i < maxEntries);
            return keys_[i];
        }

        NodeBase*& childAt(int i) {
            DCHECK(i >= 0 && i < maxEntries);
            return children_[i];
        }

        void newKey(const size_t pos, const KeyType& key) {
            DCHECK(pos >= 0 && pos < maxEntries);
            std::construct_at(&keyAt(pos), key);
        }

        void newKey(const size_t pos, const KeyType&& key) {
            DCHECK(pos >= 0 && pos < maxEntries);
            std::construct_at(&keyAt(pos), std::move(key));
        }

        bool isFull() { return this->getCount() == (maxEntries - 1); }

        /**
         * erase the key at `pos` and the child at `pos + 1`
         * return whether a merge opt is required
         * When the type and number of nodes are InnerNode and 0 respectively,
         * you need to change root node, old root node need to be reclaimed
         *
         * NOTE: return true, if need to change root node
         */
        bool erase(int pos) {
            std::move(&keys_[pos + 1], &keys_[this->getCount()], &keys_[pos]);
            std::destroy_at(&keys_[this->getCount() - 1]);

            // always merge nodes to the left node, so remove the `pos + 1` child
            std::move(&children_[pos + 2], &children_[this->getCount() + 1], &children_[pos + 1]);

            this->setCount(this->getCount() - 1);
            return this->getCount() == 0;
        }

        void merge(BTreeInner* sibling, const KeyType& subTreeMaxKey) {
            newKey(this->getCount(), subTreeMaxKey);

            for (uint16_t i = 0; i < sibling->getCount(); i++) {
                newKey(this->getCount() + 1 + i, sibling->keys_[i]);
                std::destroy_at(&sibling->keys_[i]);
            }
            std::move(&sibling->children_[0], &sibling->children_[sibling->getCount() + 1],
                      &children_[this->getCount() + 1]);

            this->setCount(this->getCount() + 1);
            this->setCount(this->getCount() + sibling->getCount());

            DCHECK(((uint64_t)sibling) != 0xffffffffffffffffull);

            EBRAddRetiredNode(sibling);
        }

        bool hasEnoughSpace(int need) { return this->getCount() + need + 1 < (int)maxEntries; }

        unsigned lowerBound(const KeyType& k, const KeyComparator& keyComp_) {
            return std::lower_bound(&keys_[0], &keys_[this->getCount()], k,
                                    [&](const KeyType& a, const KeyType& b) { return keyComp_(a, b) < 0; })
                   - &keys_[0];
        }

        bool needMerge() { return this->getCount() / (maxEntries + 0.0) < kMergeThreshold; }

        int getSurplus() {
            int threshold = std::ceil(maxEntries * kMergeThreshold);
            return this->getCount() - threshold;
        }

        BTreeInner* split(KeyType& sep) {
            BTreeInner* newInner = std::to_address(allocator_type<BTreeInner>{}.allocate(1));
            std::construct_at(newInner);

            newInner->setCount(this->getCount() - (this->getCount() / 2));
            this->setCount(this->getCount() - newInner->getCount() - 1);

            sep = std::move(keys_[this->getCount()]);
            /*
             * separate key will push up to the node's parent,
             * so need to destruct separate key here and NO need
             * to transfer pointer.
             */
            std::destroy_at(&keys_[this->getCount()]);
            
            for (uint16_t i = 0; i < newInner->getCount(); i++) {
                newInner->newKey(i, keys_[this->getCount() + 1 + i]);
                std::destroy_at(&keys_[this->getCount() + 1 + i]);
            }
            std::move(&children_[this->getCount() + 1], &children_[this->getCount() + 1 + newInner->getCount() + 1],
                      &newInner->children_[0]);

            return newInner;
        }

        const KeyType& getMaxKey() {
            DCHECK(this->getCount());
            return keys_[this->getCount() - 1];
        }

        void insert(const KeyType& k, NodeBase* child, const KeyComparator& keyComp_) {
            DCHECK(this->getCount() < maxEntries - 1);
            unsigned pos = lowerBound(k, keyComp_);
            if (pos == this->getCount()) {
                newKey(this->getCount(), k);
            } else {
                newKey(this->getCount(), keys_[this->getCount() - 1]);
                std::move_backward(&keys_[pos], &keys_[this->getCount() - 1], &keys_[this->getCount()]);
                keys_[pos] = k;
            }

            std::move_backward(&children_[pos + 1], &children_[this->getCount() + 1], &children_[this->getCount() + 2]);
            children_[pos + 1] = child;

            this->setCount(this->getCount() + 1);
        }
            
        /**
         * NOTE: used by tests
         */
        int display(std::queue<NodeBase*>& nodeQueue) {
            std::cout << "[";
            for (int i = 0; i < this->getCount(); i++) {
                std::cout << keys_[i];
                if (i != this->getCount() - 1) {
                    std::cout << '|';
                }
            }
            std::cout << "] ";

            if (this->getCount()) {
                for (int i = 0; i <= this->getCount(); i++) {
                    nodeQueue.push(children_[i]);
                }
                return this->getCount() + 1;
            } else {
                return 0;
            }
        }
    };
    static_assert(InnerPageSize >= sizeof(BTreeInner), "InnerPageSize too small");

    /**
     * NOTE: developing
     */
    class BPlusTreeIterator {
        /** Enum that represents the state of the iterator */
        enum IteratorState { VALID, END, REND, RETRY1, INVALID };

        BTreeLeaf* curNode_;
        int curPos_;
        IteratorState state_;

      public:
        BPlusTreeIterator() : curNode_(nullptr), curPos_(-1), state_(VALID) {}

        ~BPlusTreeIterator() {
            if (curNode_) {
                curNode_->iteratorLeave();
            }
        }

        /**
         * Assuming that curNode has increase the number of readers by one
         */
        BPlusTreeIterator(BTreeLeaf* curNode, int curPos) : curNode_(curNode), curPos_(curPos) {
            if (curNode_ == nullptr || curNode_->getCount() == curPos) {
                setEndIterator(true);
                return;
            }
            state_ = IteratorState::VALID;
            DCHECK(curPos >= 0);
        }

        BPlusTreeIterator& operator=(const BPlusTreeIterator&) = delete;

        void operator++(int) { forward(); }

        void operator++() { forward(); }

        void operator--(int) { backward(); }

        void operator--() { backward(); }

        /**
         * Equality operator to check if two iterators are equal
         * @param itr Iterator to be compared with this iterator
         * @return true if iterators are equal, false otherwise
         *
         * NOTE: developing
         */
        bool operator==(const BPlusTreeIterator& itr) const {
            return (curNode_ == itr.curNode_ && curPos_ == itr.curPos_ && state_ == itr.state_);
        }

        bool operator!=(const BPlusTreeIterator& itr) const { return !(*this == itr); }

        const KeyType& key() const { return curNode_->keys_[curPos_]; }

        const ValueType& value() const { return curNode_->values_[curPos_]; }

        /**
         * Resets the iterator to represent a dummy iterator.
         */
        void resetIterator(bool itrLeave) {
            if (curNode_ && itrLeave) {
                curNode_->iteratorLeave();
            }
            curNode_ = nullptr;
            curPos_ = -1;
        }

        /**
         * Sets the state of the iterator to END iterator
         */
        void setEndIterator(bool itrLeave = false) {
            resetIterator(itrLeave);
            state_ = IteratorState::END;
        }

        /**
         * Sets the state of the iterator to RETRY iterator
         */
        void setRetryIterator(bool itrLeave = false) {
            resetIterator(itrLeave);
            state_ = IteratorState::RETRY1;
        }

        /**
         * Returns End() iterator
         */
        static BPlusTreeIterator getEndIterator() {
            auto iterator = BPlusTreeIterator();
            iterator.setEndIterator();
            return iterator;
        }

        /**
         * Returns Retry() iterator
         */
        static BPlusTreeIterator getRetryIterator() {
            auto iterator = BPlusTreeIterator();
            iterator.setRetryIterator();
            return iterator;
        }

      private:
        /**
         * called when iterator move to the next leaf node
         */
        void forward() {
            DCHECK(state_ == IteratorState::VALID);
            bool needRestart = false;
            curPos_++;
            // move to next leafNode
            if (curPos_ >= static_cast<int>(curNode_->getCount())) {
                if (curNode_->next_ == nullptr) {
                    setEndIterator(true);
                    return;
                }
                auto preNode = curNode_;
                curNode_ = curNode_->next_;
                curNode_->iteratorEnter(needRestart);
                if (needRestart) {
                    preNode->iteratorLeave();
                    setRetryIterator();
                    return;
                }
                preNode->iteratorLeave();
                curPos_ = 0;
            }
        }

        /**
         * called when iterator move to the previous leaf node
         */
        void backward() {
            DCHECK(state_ == IteratorState::VALID);
            bool needRestart = false;
            curPos_--;
            // move to previous leafNode
            if (curPos_ < 0) {
                if (curNode_->pre_ == nullptr) {
                    setEndIterator(true);
                    return;
                }
                auto preNode = curNode_;
                curNode_ = curNode_->pre_;
                curNode_->iteratorEnter(needRestart);
                if (needRestart) {
                    preNode->iteratorLeave();
                    setRetryIterator();
                    return;
                }
                preNode->iteratorLeave();
                curPos_ = curNode_->getCount() - 1;
            }
        }
    };

    /**
     * NOTE: used by tests
     */
    void display() {
        NodeBase* node = root_;
        // std::cout << node->getCount() << std::endl;
        std::queue<NodeBase*> nodeQueue;

        std::cout << "++++++\n";
        int p_sum;
        if (node->getType() == NodeType::BTreeLeaf) {
            p_sum = reinterpret_cast<BTreeLeaf*>(node)->display(nodeQueue);
        } else {
            p_sum = reinterpret_cast<BTreeInner*>(node)->display(nodeQueue);
        }

        std::cout << std::endl;
        int sum = 0;
        while (nodeQueue.empty() == false) {
            for (int i = 0; i < p_sum; i++) {
                node = nodeQueue.front();
                nodeQueue.pop();

                if (node->getType() == NodeType::BTreeLeaf) {
                    sum += reinterpret_cast<BTreeLeaf*>(node)->display(nodeQueue);
                } else {
                    sum += reinterpret_cast<BTreeInner*>(node)->display(nodeQueue);
                }
            }
            std::cout << std::endl;
            p_sum = sum;
            sum = 0;
        }
        std::cout << "------\n";
    }

    BPlusTree(bool isUnique = false, const KeyComparator& keyComp = KeyComparator{},
              const ValueComparator& valueComp = ValueComparator{})
        : keyComp_(keyComp), valueComp_(valueComp), keyUnique_(isUnique) {
        root_ = std::to_address(allocator_type<BTreeLeaf>{}.allocate(1));
        std::construct_at(static_cast<BTreeLeaf*>(root_.load()));

        stats_.leaf_nodes++;
    }

    void makeRoot(const KeyType& k, NodeBase* leftChild, NodeBase* rightChild) {
        BTreeInner* inner = std::to_address(allocator_type<BTreeInner>{}.allocate(1));
        std::construct_at(inner);

        inner->setCount(1);
        inner->newKey(0, k);
        inner->children_[0] = leftChild;
        inner->children_[1] = rightChild;
        root_ = inner;
    }

    void destroy(NodeBase* node) {
        if (node == nullptr)
            return;
        if (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            for (size_t i = 0; i <= inner->getCount(); ++i) {
                if (i != inner->getCount()) {
                    std::destroy_at(std::addressof(inner->keys_[i]));
                }
                destroy(inner->children_[i]);
            }
            auto allocator = allocator_type<BTreeInner>{};
            allocator_traits<BTreeInner>::destroy(allocator, inner);
            allocator_traits<BTreeInner>::deallocate(allocator, inner, InnerPageSize);
        } else {
            auto leaf = static_cast<BTreeLeaf*>(node);
            for (size_t i = 0; i < leaf->getCount(); ++i) {
                std::destroy_at(std::addressof(leaf->keys_[i]));
                std::destroy_at(std::addressof(leaf->values_[i]));
            }
            auto allocator = allocator_type<BTreeLeaf>{};
            allocator_traits<BTreeLeaf>::destroy(allocator, leaf);
            allocator_traits<BTreeLeaf>::deallocate(allocator, leaf, LeafPageSize);
        }
    }

    ~BPlusTree() { 
        // something wrong in destory function, so just leak memory here
        // destroy(root_.load()); 
    }

    int intRand(const int& min, const int& max) {
        static thread_local std::mt19937 generator;
        std::uniform_int_distribution<int> distribution(min, max);
        return distribution(generator);
    }

    void yield(int count, bool wait = false) {
        if (count > 10 && wait) {
            // too many collisions/contention, switch to randomized waits (TODO: exponential back-off)
            auto us = intRand(0, 20);
            std::this_thread::sleep_for(std::chrono::microseconds(us));
        } else if (count > 3) {
            std::this_thread::yield();
        } else {
            _mm_pause();
        }
    }

    bool hasEnoughSpace(NodeBase* node, int count) {
        if (node->getType() == NodeType::BTreeInner) {
            return static_cast<BTreeInner*>(node)->hasEnoughSpace(count);
        } else {
            return static_cast<BTreeLeaf*>(node)->hasEnoughSpace(count);
        }
    }

    bool needMerge(NodeBase* node, int count) {
        if (node->getType() == NodeType::BTreeInner) {
            return static_cast<BTreeInner*>(node)->needMerge();
        } else {
            return static_cast<BTreeLeaf*>(node)->needMerge();
        }
    }

    int getSurplus(NodeBase* node) {
        if (node->getType() == NodeType::BTreeInner) {
            return static_cast<BTreeInner*>(node)->getSurplus();
        } else {
            return static_cast<BTreeLeaf*>(node)->getSurplus();
        }
    }
    /**
     * borrow data from sibling
     * when borrow from left, opt is 0
     * when borrow from right, opt is 1
     * `pos`: the left node pos in the parent node
     *        needed when update parent node
     */
    void reallocNode(NodeBase* left, NodeBase* right, int opt, BTreeInner* p, unsigned pos) {
        if (left->getType() == NodeType::BTreeLeaf) {
            auto a = static_cast<BTreeLeaf*>(left);
            auto b = static_cast<BTreeLeaf*>(right);

            if (opt) {
                /*
                 * left borrow one from right
                 *
                 *        B                              C
                 *      /   \                         /     \
                 *  [ B ]   [ C  D ]     ==>      [ B  C ]  [ D ]
                 *    |       |  |                  |  |      |
                 *    b       c  d                  b  c      d
                 */
                // adjust left node
                std::construct_at(&a->keyAt(a->getCount()), std::move(b->keyAt(0)));
                std::construct_at(&a->valueAt(a->getCount()), std::move(b->valueAt(0)));
                a->setCount(a->getCount() + 1);

                // adjust right node
                std::move(&b->keyAt(1), &b->keyAt(b->getCount()), &b->keyAt(0));
                std::move(&b->valueAt(1), &b->valueAt(b->getCount()), &b->valueAt(0));
                b->setCount(b->getCount() - 1);

                std::destroy_at(&b->keyAt(b->getCount()));
                std::destroy_at(&b->valueAt(b->getCount()));

            } else {
                /*
                 * right borrow one from left
                 *
                 *         B                           B
                 *      /     \                     /     \
                 *  [ B  C ]  [ D ]     ==>      [ B ]   [ C D ]
                 *    |  |      |                  |       |  |
                 *    b  c      d                  b       c  d
                 */
                // move right node
                std::construct_at(&b->keyAt(b->getCount()), std::move(b->keyAt(b->getCount() - 1)));
                std::construct_at(&b->valueAt(b->getCount()), std::move(b->valueAt(b->getCount() - 1)));

                std::move_backward(&b->keyAt(0), &b->keyAt(b->getCount() - 1), &b->keyAt(b->getCount()));
                std::move_backward(&b->valueAt(0), &b->valueAt(b->getCount() - 1), &b->valueAt(b->getCount()));
                b->setCount(b->getCount() + 1);

                b->keyAt(0) = std::move(a->keyAt(a->getCount() - 1));
                b->valueAt(0) = std::move(a->valueAt(a->getCount() - 1));
                a->setCount(a->getCount() - 1);
                std::destroy_at(&a->keyAt(a->getCount()));
                std::destroy_at(&a->valueAt(a->getCount()));
            }
            p->keyAt(pos) = a->getMaxKey();
        } else {
            auto a = static_cast<BTreeInner*>(left);
            auto b = static_cast<BTreeInner*>(right);
            if (opt) {
                /*
                 * left borrow one from right
                 *
                 *        A                               C
                 *      /   \                         /       \
                 *  [ B ]   [ C  D ]     ==>      [B  A ]    [ D ]
                 *  /  \    /  \  \              /  \  \     /  \
                 *  a    b  c    d   e          a    b  c   d    e
                 */
                // adjust left node
                std::construct_at(&a->keyAt(a->getCount()), std::move(p->keyAt(pos)));
                std::construct_at(&a->childAt(a->getCount() + 1), std::move(b->childAt(0)));
                a->setCount(a->getCount() + 1);

                p->keyAt(pos) = std::move(b->keyAt(0));

                // adjust right node
                std::move(&b->keyAt(1), &b->keyAt(b->getCount()), &b->keyAt(0));
                std::move(&b->childAt(1), &b->childAt(b->getCount() + 1), &b->childAt(0));
                b->setCount(b->getCount() - 1);

                std::destroy_at(&b->keyAt(b->getCount()));
                std::destroy_at(&a->childAt(a->getCount() + 1));

            } else {
                /*
                 * right borrow one from left
                 *
                 *         A                             C
                 *      /     \                       /     \
                 *  [ B C ]   [ D ]      ==>      [ B ]    [ A D ]
                 *  /  \  \    / \                 /  \     / / \
                 *  a   b  c  d   e               a   b    c d   e
                 */
                 // adjust right node
                 std::construct_at(&b->keyAt(b->getCount()), std::move(b->keyAt(b->getCount() - 1)));
                 std::construct_at(&b->childAt(b->getCount() + 1), std::move(a->childAt(a->getCount())));
                 std::move_backward(&b->keyAt(0), &b->keyAt(b->getCount() - 1), &b->keyAt(b->getCount()));
                 std::move_backward(&b->childAt(0), &b->childAt(b->getCount()), &b->childAt(b->getCount() + 1));
                 b->setCount(b->getCount() + 1);
                 
                b->keyAt(0) = std::move(p->keyAt(pos));
                b->childAt(0) = std::move(a->childAt(a->getCount()));
                a->setCount(a->getCount() - 1);

                p->keyAt(pos) = std::move(a->keyAt(a->getCount() - 1));

                // adjust left node
                std::destroy_at(&a->keyAt(a->getCount()));
                std::destroy_at(&a->childAt(a->getCount() + 1));
            }
        }
    }

    // std::pair<BPlusTreeIterator, bool> insert(const KeyType& k, const ValueType& v) {
    //     bool success = try_insert(k, v);
    //     while(!success) {
    //         success = try_insert(k, v);
    //     }
    //     return {success};
    // }

    /**
     * return v if insert successful
     * otherwise return an existing value
     */
    bool insert(const KeyType& k, const ValueType& v) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
    restart:
        // need yield CPU when come here at second time
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        // Current node
        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            // Split eagerly if full
            if (inner->isFull()) {
                // Lock
                if (parent) {
                    parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                    if (needRestart)
                        goto restart;
                }
                node->upgradeToWriteLockOrRestart(versionNode, needRestart);
                if (needRestart) {
                    if (parent)
                        parent->writeUnlock();
                    goto restart;
                }
                // parent is null and node isn't root
                if (!parent && (node != root_)) {
                    // there's a new parent
                    node->writeUnlock();
                    goto restart;
                }
                // Split
                KeyType sep;
                BTreeInner* newInner = inner->split(sep);
                stats_.inner_nodes++;
                if (parent)
                    parent->insert(sep, newInner, keyComp_);
                else
                    makeRoot(sep, inner, newInner);

                // Unlock and restart
                node->writeUnlock();
                if (parent) {
                    parent->writeUnlock();
                }
                goto restart;
            }

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(k, keyComp_)];
            // prefetch((char *)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;

            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        } // while

        if (parent) {
            parent->checkOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
        }
        auto leaf = static_cast<BTreeLeaf*>(node);
        ValueType insertRes;
        bool success;

        // Split leaf if full
        if (leaf->getCount() == leaf->maxEntries) {
            // Lock
            if (parent) {
                parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    goto restart;
                }
            }
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                if (parent)
                    parent->writeUnlock();
                goto restart;
            }
            if (!parent && (node != root_)) {
                // there's a new parent
                node->writeUnlock();
                goto restart;
            }
            // Split
            KeyType sep;
            BTreeLeaf* newLeaf = leaf->split(sep);
            stats_.leaf_nodes++;
            if (keyComp_(k, sep) > 0) {
                std::tie(std::ignore, success) = newLeaf->insert(k, v, keyComp_);
            } else {
                std::tie(std::ignore, success) = leaf->insert(k, v, keyComp_);
            }

            if (success) {
                stats_.num_items++;
            }

            if (parent)
                parent->insert(sep, newLeaf, keyComp_);
            else
                makeRoot(sep, leaf, newLeaf);
            // Unlock and restart
            node->writeUnlock();
            if (parent)
                parent->writeUnlock();

            return success; // success
        } else {
            // only lock leaf node
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->writeUnlock();
                    goto restart;
                }
            }

            std::tie(std::ignore, success) = leaf->insert(k, v, keyComp_);
            node->writeUnlock();
            // node->readUnlockOrRestart(versionParent, needRestart);
            if (success) {
                stats_.num_items++;
            }
            return success; // success
        }
    }

    /**
     * return v if insert successful
     * otherwise return an existing value
     */
    bool insert_lock_next_key(const KeyType& k, const ValueType& v,
                              std::function<bool(const KeyType*, ValueType*)> next_key_processor) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
    restart:
        // need yield CPU when come here at second time
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        // Current node
        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            // Split eagerly if full
            if (inner->isFull()) {
                // Lock
                if (parent) {
                    parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                    if (needRestart)
                        goto restart;
                }
                node->upgradeToWriteLockOrRestart(versionNode, needRestart);
                if (needRestart) {
                    if (parent)
                        parent->writeUnlock();
                    goto restart;
                }
                // parent is null and node isn't root
                if (!parent && (node != root_)) {
                    // there's a new parent
                    node->writeUnlock();
                    goto restart;
                }
                // Split
                KeyType sep;
                BTreeInner* newInner = inner->split(sep);
                stats_.inner_nodes++;
                if (parent)
                    parent->insert(sep, newInner, keyComp_);
                else
                    makeRoot(sep, inner, newInner);

                // Unlock and restart
                node->writeUnlock();
                if (parent) {
                    parent->writeUnlock();
                }
                goto restart;
            }

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(k, keyComp_)];
            // prefetch((char *)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;

            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        } // while

        if (parent) {
            parent->checkOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
        }
        auto leaf = static_cast<BTreeLeaf*>(node);
        ValueType insertRes;
        bool success;

        // Split leaf if full
        if (leaf->getCount() == leaf->maxEntries) {
            // Lock
            if (parent) {
                parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    goto restart;
                }
            }
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                if (parent)
                    parent->writeUnlock();
                goto restart;
            }
            if (!parent && (node != root_)) {
                // there's a new parent
                node->writeUnlock();
                goto restart;
            }
            // Split
            KeyType sep;
            BTreeLeaf* newLeaf = leaf->split(sep);
            stats_.leaf_nodes++;

            if (parent)
                parent->insert(sep, newLeaf, keyComp_);
            else
                makeRoot(sep, leaf, newLeaf);
            // Unlock and restart
            node->writeUnlock();
            if (parent)
                parent->writeUnlock();

            goto restart;
        } else {
            // only lock leaf node
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->writeUnlock();
                    goto restart;
                }
            }

            BTreeLeaf* nextLeaf = nullptr;
            const KeyType* next_key;
            ValueType* next_value;
            unsigned pos = -1;
            pos = leaf->lowerBound(k, keyComp_);
            if (pos < leaf->getCount() && keyComp_(leaf->keys_[pos], k) == 0) {
                // already exists
                success = false;
            } else {
                if (pos == leaf->getCount()) {
                    // the next tuple is within the next leaf
                    nextLeaf = leaf->next_;
                    CHECK(nextLeaf != nullptr);
                    nextLeaf->writeLockOrRestart(needRestart);
                    if (needRestart == true) {
                        leaf->writeUnlock();
                        goto restart;
                    }
                    next_key = &nextLeaf->keys_[0];
                    next_value = &nextLeaf->values_[0];
                } else {
                    next_key = &leaf->keys_[pos];
                    next_value = &leaf->values_[pos];
                }

                // lock the next_key
                bool lock_next_key_success = next_key_processor(next_key, next_value);
                if (lock_next_key_success == true) {
                    std::tie(std::ignore ,success) = leaf->insert(k, v, keyComp_);
                    CHECK(success == true);
                } else {
                    success = false;
                }

                // unlock the next leaf if necessary
                if (nextLeaf != nullptr)
                    nextLeaf->writeUnlock();
            }

            node->writeUnlock();
            // node->readUnlockOrRestart(versionParent, needRestart);
            if (success) {
                stats_.num_items++;
            }
            return success; // success
        }
    }

    /**
     * return v if insert successful
     * otherwise return an existing value
     */
    bool insert_and_process_adjacent_tuples(const KeyType& k, const ValueType& v,
                                            std::function<bool(const KeyType* prev_key, ValueType* prev_value,
                                                               const KeyType* next_key, ValueType* next_value)>
                                                adjacent_tuples_processor) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
    restart:
        // need yield CPU when come here at second time
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        // Current node
        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            // Split eagerly if full
            if (inner->isFull()) {
                // Lock
                if (parent) {
                    parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                    if (needRestart)
                        goto restart;
                }
                node->upgradeToWriteLockOrRestart(versionNode, needRestart);
                if (needRestart) {
                    if (parent)
                        parent->writeUnlock();
                    goto restart;
                }
                // parent is null and node isn't root
                if (!parent && (node != root_)) {
                    // there's a new parent
                    node->writeUnlock();
                    goto restart;
                }
                // Split
                KeyType sep;
                BTreeInner* newInner = inner->split(sep);
                stats_.inner_nodes++;
                if (parent)
                    parent->insert(sep, newInner, keyComp_);
                else
                    makeRoot(sep, inner, newInner);

                // Unlock and restart
                node->writeUnlock();
                if (parent) {
                    parent->writeUnlock();
                }
                goto restart;
            }

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(k, keyComp_)];
            // prefetch((char *)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;

            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        } // while

        if (parent) {
            parent->checkOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
        }
        auto leaf = static_cast<BTreeLeaf*>(node);
        ValueType insertRes;
        bool success;

        // Split leaf if full
        if (leaf->getCount() == leaf->maxEntries) {
            // Lock
            if (parent) {
                parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    goto restart;
                }
            }
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                if (parent)
                    parent->writeUnlock();
                goto restart;
            }
            if (!parent && (node != root_)) {
                // there's a new parent
                node->writeUnlock();
                goto restart;
            }
            // Split
            KeyType sep;
            BTreeLeaf* newLeaf = leaf->split(sep);
            stats_.leaf_nodes++;

            if (parent)
                parent->insert(sep, newLeaf, keyComp_);
            else
                makeRoot(sep, leaf, newLeaf);
            // Unlock and restart
            node->writeUnlock();
            if (parent)
                parent->writeUnlock();

            goto restart;
        } else {
            // only lock leaf node
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->writeUnlock();
                    goto restart;
                }
            }

            BTreeLeaf *prevLeaf = nullptr, *nextLeaf = nullptr;
            KeyType *prev_key = nullptr, *next_key = nullptr;
            ValueType *prev_value = nullptr, *next_value = nullptr;
            unsigned pos = -1;

            pos = leaf->lowerBound(k, keyComp_);
            if (pos < leaf->getCount() && keyComp_(leaf->keys_[pos], k) == 0) {
                // already exists
                success = false;
            } else {
                // get the previous key & value
                if (pos > 0) {
                    // the previous tuple is within the current leaf node
                    prev_key = &leaf->keys_[pos - 1];
                    prev_value = &leaf->values_[pos - 1];
                } else {
                    // the previous tuple is within the previous leaf node
                    prevLeaf = leaf->pre_;
                    if (prevLeaf != nullptr) {
                        prevLeaf->writeLockOrRestart(needRestart);
                        if (needRestart == true) {
                            leaf->writeUnlock();
                            goto restart;
                        }
                        if (prevLeaf->getCount() > 0) {
                            prev_key = &prevLeaf->keys_[prevLeaf->getCount() - 1];
                            prev_value = &prevLeaf->values_[prevLeaf->getCount() - 1];
                        }
                    }
                }

                // get the next key & value
                if (pos == leaf->getCount()) {
                    // the next tuple is within the next leaf
                    nextLeaf = leaf->next_;
                    CHECK(nextLeaf != nullptr);
                    nextLeaf->writeLockOrRestart(needRestart);
                    if (needRestart == true) {
                        leaf->writeUnlock();
                        if (prevLeaf)
                            prevLeaf->writeUnlock();
                        goto restart;
                    }
                    next_key = &nextLeaf->keys_[0];
                    next_value = &nextLeaf->values_[0];
                } else {
                    next_key = &leaf->keys_[pos];
                    next_value = &leaf->values_[pos];
                }

                // now we've taken the write locks for all the necessary leaf
                // nodes
                bool should_insert = adjacent_tuples_processor(prev_key, prev_value, next_key, next_value);

                if (should_insert == true) {
                    std::tie(std::ignore, success) = leaf->insert(k, v, keyComp_);
                    CHECK(success == true);
                } else {
                    success = false;
                }

                // unlock adjacent leaf nodes
                if (prevLeaf)
                    prevLeaf->writeUnlock();
                if (nextLeaf)
                    nextLeaf->writeUnlock();
            }

            node->writeUnlock();
            // node->readUnlockOrRestart(versionParent, needRestart);
            if (success) {
                stats_.num_items++;
            }
            return success; // success
        }
    }

    /**
     * return v if insert successful
     * otherwise return an existing value
     */
    ValueType insert(const KeyType& k, const ValueType& v, bool* result) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
    restart:
        // need yield CPU when come here at second time
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        // Current node
        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            // Split eagerly if full
            if (inner->isFull()) {
                // Lock
                if (parent) {
                    parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                    if (needRestart)
                        goto restart;
                }
                node->upgradeToWriteLockOrRestart(versionNode, needRestart);
                if (needRestart) {
                    if (parent)
                        parent->writeUnlock();
                    goto restart;
                }
                // parent is null and node isn't root
                if (!parent && (node != root_)) {
                    // there's a new parent
                    node->writeUnlock();
                    goto restart;
                }
                // Split
                KeyType sep;
                BTreeInner* newInner = inner->split(sep);
                stats_.inner_nodes++;
                if (parent)
                    parent->insert(sep, newInner, keyComp_);
                else
                    makeRoot(sep, inner, newInner);

                if (parent) {
                    parent->downgradeToReadLock(versionParent);
                }

                if (keyComp_(k, sep) > 0) {
                    inner->writeUnlock();
                    inner = newInner;
                    versionNode = newInner->readLockOrRestart(needRestart);
                    if (needRestart)
                        goto restart;
                } else {
                    node->downgradeToReadLock(versionNode);
                }
            }

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(k, keyComp_)];
            // prefetch((char *)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;

            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        } // while

        auto leaf = static_cast<BTreeLeaf*>(node);
        ValueType insertRes;
        bool success;

        // Split leaf if full
        if (leaf->getCount() == leaf->maxEntries) {
            // Lock
            if (parent) {
                parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->readUnlockOrRestart(versionNode, needRestart);
                    goto restart;
                }
            }
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                if (parent)
                    parent->writeUnlock();
                goto restart;
            }
            if (!parent && (node != root_)) {
                // there's a new parent
                node->writeUnlock();
                goto restart;
            }
            // Split
            KeyType sep;
            BTreeLeaf* newLeaf = leaf->split(sep);
            stats_.leaf_nodes++;
            if (keyComp_(k, sep) > 0) {
                insertRes = newLeaf->insert(k, v, keyComp_, success);
            } else {
                insertRes = leaf->insert(k, v, keyComp_, success);
            }

            if (parent)
                parent->insert(sep, newLeaf, keyComp_);
            else
                makeRoot(sep, leaf, newLeaf);
            // Unlock and restart
            node->writeUnlock();
            if (parent)
                parent->writeUnlock();

            if (success) {
                stats_.num_items++;
            }
            if (result)
                *result = success;
            return insertRes; // success
        } else {
            // only lock leaf node
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->writeUnlock();
                    goto restart;
                }
            }
            insertRes = leaf->insert(k, v, keyComp_, success);
            node->writeUnlock();
            // node->readUnlockOrRestart(versionParent, needRestart);

            if (result)
                *result = success;
            if (success) {
                stats_.num_items++;
            }
            return insertRes; // success
        }
    }

    /**
     * return v if the <key, value> already exists
     * otherwise, create a <k, v> and return v
     */
    ValueType getValue(const KeyType& k, std::function<ValueType(void)> createValue) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
    restart:
        // need yield CPU when come here at second time
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        // Current node
        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            // Split eagerly if full
            if (inner->isFull()) {
                // Lock
                if (parent) {
                    parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                    if (needRestart)
                        goto restart;
                }
                node->upgradeToWriteLockOrRestart(versionNode, needRestart);
                if (needRestart) {
                    if (parent)
                        parent->writeUnlock();
                    goto restart;
                }
                // parent is null and node isn't root
                if (!parent && (node != root_)) {
                    // there's a new parent
                    node->writeUnlock();
                    goto restart;
                }
                // Split
                KeyType sep;
                BTreeInner* newInner = inner->split(sep);
                stats_.inner_nodes++;
                if (parent)
                    parent->insert(sep, newInner, keyComp_);
                else
                    makeRoot(sep, inner, newInner);

                if (parent) {
                    parent->downgradeToReadLock(versionParent);
                }

                if (keyComp_(k, sep) > 0) {
                    inner->writeUnlock();
                    inner = newInner;
                    versionNode = newInner->readLockOrRestart(needRestart);
                    if (needRestart)
                        goto restart;
                } else {
                    node->downgradeToReadLock(versionNode);
                }
            }

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(k, keyComp_)];
            // prefetch((char *)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;

            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        } // while

        auto leaf = static_cast<BTreeLeaf*>(node);
        ValueType insertRes;
        bool success;

        // Split leaf if full
        if (leaf->getCount() == leaf->maxEntries) {
            // Lock
            if (parent) {
                parent->upgradeToWriteLockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->readUnlockOrRestart(versionNode, needRestart);
                    goto restart;
                }
            }
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                if (parent) {
                    parent->writeUnlock();
                }
                goto restart;
            }
            if (!parent && (node != root_)) {
                // there's a new parent
                node->writeUnlock();
                goto restart;
            }
            // Split
            KeyType sep;
            BTreeLeaf* newLeaf = leaf->split(sep);
            stats_.leaf_nodes++;
            if (keyComp_(k, sep) > 0) {
                insertRes = newLeaf->getValue(k, keyComp_, createValue, success);
            } else {
                insertRes = leaf->getValue(k, keyComp_, createValue, success);
            }

            if (success) {
                stats_.num_items++;
            }
            if (parent)
                parent->insert(sep, newLeaf, keyComp_);
            else
                makeRoot(sep, leaf, newLeaf);
            // Unlock and restart
            node->writeUnlock();
            if (parent)
                parent->writeUnlock();
            return insertRes; // success
        } else {
            // only lock leaf node
            node->upgradeToWriteLockOrRestart(versionNode, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart) {
                    node->writeUnlock();
                    goto restart;
                }
            }
            insertRes = leaf->getValue(k, keyComp_, createValue, success);
            if (success) {
                stats_.num_items++;
            }
            node->writeUnlock();
            return insertRes; // success
        }
    }

    /**
     * Delete key and its corresponding value if only if the value satisfies the
     * predicate return RemoveResult::GOOD if key exists and delete successfully
     *        RemoveResult::KEY_NOT_FOUND if key does not exists
     *        RemoveResult::VALUE_NOT_SATISFYING_PREDICATE if the value does not
     * pass value_predicate check
     */
    btreeolc::RemoveResult remove(const KeyType& key,
                                  std::function<btreeolc::RemovePredicateResult(const ValueType&)> value_predicate) {
        ValueType v;
        return _remove_with_value_predicate(std::make_pair(key, v), value_predicate);
    }

    /**
     * Delete key and its corresponding value
     * return true if key exists and delete successfully
     */
    bool remove(const KeyType& key) { return _remove(key); }

    /**
     * Delete <key, value>
     * return true if <key, value> exists and delete successfully
     */
    bool remove(const KeyType& key, ValueType value) { return _remove(key); }

    /**
     * Delete key and process its adjacent keys atomically
     * return true if key exists and delete successfully
     */
    bool remove_and_process_adjacent_keys(
        const KeyType& key, std::function<bool(const KeyType* prev_key, ValueType* prev_value, const KeyType* cur_key,
                                               ValueType* cur_value, const KeyType* next_key, ValueType* next_value)>
                                adjacent_tuples_processor) {
        return _remove_and_process_adjacent_tuples(key, adjacent_tuples_processor);
    }

    /**
     * @param leftExist: Left interval is `[` when leftExist is true, otherwise
     * '(' Invalid when leftExist is false
     * @param rightExist: Right interval is `]` when rightExist is true,
     * otherwise
     * ')' Invalid when rightExist is false
     * @param limit: Upper bound for the number of elements
     *               unlimited if limit is 0
     *
     * @return: return true if need to retry
     *
     * NOTE: res will be clear
     */
    void scan(const KeyType& lowKey, const KeyType& highKey, bool leftExist, bool rightExist, uint32_t limit,
              std::vector<KeyValuePair>& res) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
    restart:
        res.clear();
        if (restartCount++)
            yield(restartCount);
        bool needRestart = false;

        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent;

        // find the first leafNode
        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;
            node = inner->children_[inner->lowerBound(lowKey, keyComp_)];

            // prefetch((char *)node, kPageSize);
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        }
        node->checkOrRestart(versionNode, needRestart);
        if (needRestart)
            goto restart;
        auto leaf = static_cast<BTreeLeaf*>(node);
        unsigned pos = leaf->lowerBound(lowKey, keyComp_);
        if (leaf == nullptr)
            return;
        // Adjust the leaf node
        // according to the `leftExist`
        if (!leftExist && keyComp_(lowKey, leaf->keys_[pos]) == 0) {
            if ((int)pos == leaf->getCount() - 1) {
                leaf = leaf->next_;
                pos = 0;
            } else {
                pos++;
            }
        }
        if (leaf == nullptr)
            return;

        leaf->iteratorEnter(needRestart);
        {
            BPlusTreeIterator itr(leaf, pos);
            if (itr == retryItr())
                goto restart;

            while ((limit == 0 || res.size() < limit) && (itr != endItr())
                   && ((!rightExist && keyComp_(itr.key(), highKey) < 0)
                       || (rightExist && keyComp_(itr.key(), highKey) <= 0))) {
                res.push_back({itr.key(), itr.value()});
                itr++;
                // needs scan again
                if (itr == retryItr())
                    goto restart;
            }
        }
    }

    /**
     * Range scan items starting at `startKey` for update.
     * Leaves will be write-locked.
     * The scan ends when processor returns true or all items are traversed.
     */
    void scanForUpdate(const KeyType& startKey, std::function<bool(const KeyType&, ValueType&, bool)> processor) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
        int leavesTraversed = 0;
        KeyType lowKey = startKey;
    restart:
        if (restartCount++)
            yield(restartCount);
        bool needRestart = false;

        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent;

        // find the first leafNode
        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;
            node = inner->children_[inner->lowerBound(lowKey, keyComp_)];

            // prefetch((char *)node, kPageSize);
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        }
        auto leaf = static_cast<BTreeLeaf*>(node);

        node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
            if (leavesTraversed == 0) {
                lowKey = startKey;
            }
            goto restart;
        }
        if (parent) {
            parent->readUnlockOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->writeUnlock();
                goto restart;
            }
        }

        unsigned pos = leaf->lowerBound(lowKey, keyComp_);

        bool quit = false;
        BTreeLeaf* nextLeaf = leaf->next_;
        for (unsigned p = pos; p < leaf->getCount(); ++p) {
            bool lastItem = nextLeaf == nullptr && p + 1 == leaf->getCount();
            CHECK(keyComp_(leaf->keys_[p], lowKey) >= 0);
            bool end = processor(leaf->keys_[p], leaf->values_[p], lastItem);
            if (end) {
                quit = true;
                break;
            }
        }
        node->writeUnlock();
        leavesTraversed++;
        if (quit == false && nextLeaf != nullptr) {
            // versionNode = nextLeaf->readLockOrRestart(needRestart);
            if (nextLeaf->getCount() > 0) {
                lowKey = nextLeaf->keys_[0];
            } else {
                quit = true;
            }
            // nextLeaf->readUnlockOrRestart(versionNode, needRestart);
            // goto restart;
        } else {
            quit = true;
        }

        if (quit == false) {
            goto restart;
        }
    }

    /**
     * Range scan items starting at `startKey` for update.
     * Leaves will be write-locked.
     * The scan ends when processor returns true or all items are traversed.
     */
    void scanForUpdateNoContention(const KeyType& startKey,
                                   std::function<bool(const KeyType&, ValueType&, bool)> processor) {
        EBREnter();
        DeferCode c([]() { EBRExit(); });
        int restartCount = 0;
        int leavesTraversed = 0;
        KeyType lowKey = startKey;
    restart:
        if (restartCount++)
            yield(restartCount);
        bool needRestart = false;

        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        // Parent of current node
        BTreeInner* parent = nullptr;
        uint64_t versionParent;

        // find the first leafNode
        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;
            node = inner->children_[inner->lowerBound(lowKey, keyComp_)];

            // prefetch((char *)node, kPageSize);
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        }
        auto leaf = static_cast<BTreeLeaf*>(node);

        // node->upgradeToWriteLockOrRestart(versionNode, needRestart);
        // if (needRestart) {
        // 	if (leavesTraversed == 0) {
        // 		lowKey = startKey;
        // 	}
        // 	goto restart;
        // }
        if (parent) {
            parent->readUnlockOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->writeUnlock();
                goto restart;
            }
        }

        unsigned pos = leaf->lowerBound(lowKey, keyComp_);

        bool quit = false;
        BTreeLeaf* nextLeaf = leaf->next_;
        for (unsigned p = pos; p < leaf->getCount(); ++p) {
            bool lastItem = nextLeaf == nullptr && p + 1 == leaf->getCount();
            bool end = processor(leaf->keys_[p], leaf->values_[p], lastItem);
            if (end) {
                quit = true;
                break;
            }
        }
        // node->writeUnlock();
        leavesTraversed++;
        if (quit == false && nextLeaf != nullptr) {
            // versionNode = nextLeaf->readLockOrRestart(needRestart);
            if (nextLeaf->getCount() > 0) {
                lowKey = nextLeaf->keys_[0];
            } else {
                quit = true;
            }
            // nextLeaf->readUnlockOrRestart(versionNode, needRestart);
            // goto restart;
        } else {
            quit = true;
        }

        if (quit == false) {
            goto restart;
        }
    }

    /**
     * Assume the nodes in stack are all optimistically read-locked,
     * meaning the version numbers are stored in the stack.
     * 1. If there is a sibling doesn't meet the "half full" criteria,
     * try to borrow a KeyType from the sibling.
     * 2. Otherwise, try to merge a sibling, left sibling first.
     */
    bool EraseMerge(std::vector<StackNodeElement>& stack) {
        DCHECK(stack.empty() == false);
        if (stack.size() == 1) {
            // auto e = stack.back();
            // bool needRestart = true;
            // e.node->readUnlockOrRestart(e.version, needRestart);
            return false;
        }
        // the last element of stack is a leaf Node
        StackNodeElement tope = stack[stack.size() - 1];
        NodeBase* childNode = tope.node;
        uint64_t childVersion = tope.version;
        unsigned childPos = tope.pos;
        {
            bool restart = false;
            childNode->checkOrRestart(childVersion, restart);
            if (restart) {
                return false;
            }
        }
        /*           R[1]
              A[1]           B[0]
          A1[2] A2[2]      B1[1]
        */
        DCHECK(stack.size() >= 2);
        StackNodeElement parente = stack[stack.size() - 2];
        // parent node must be inner node
        BTreeInner* parentNode = static_cast<BTreeInner*>(parente.node);
        uint64_t parentVersion = parente.version;
        // unsigned parentPos = parente.pos;

        uint64_t siblingVersion;
        enum class MergeOperation {
            BorrowFromLeft,
            BorrowFromRight,
            LeftToRight,
            RightToLeft, // put right on left
            NoMerge,     // no operation
        };

        MergeOperation opt = MergeOperation::NoMerge;
        // the position of left sibling or right sibling
        int siblingPos = -1;
        // If current node is the only node stored in parent
        bool single_child = false;
        auto choose_one_sibling = [&]() -> NodeBase* {
            unsigned leftSiblingPos = childPos - 1;
            unsigned rightSiblingPos = childPos + 1;
            NodeBase *leftSibling = nullptr, *rightSibling = nullptr;
            if (leftSiblingPos >= 0 && leftSiblingPos < parentNode->getCount()) {
                leftSibling = parentNode->children_[leftSiblingPos];
            }
            if (rightSiblingPos > 0 && rightSiblingPos <= parentNode->getCount()) {
                rightSibling = parentNode->children_[rightSiblingPos];
            }
            if (leftSibling == nullptr && rightSibling == nullptr) {
                single_child = true;
            }
            // try borrow from left sibling
            if (leftSibling) {
                bool restart = false;
                siblingVersion = leftSibling->readLockOrRestart(restart);
                if (restart == false && getSurplus(leftSibling) > 0) {
                    siblingPos = leftSiblingPos;
                    opt = MergeOperation::BorrowFromLeft;
                    return leftSibling;
                }
            }
            // try borrow from right sibling
            if (rightSibling) {
                bool restart = false;
                siblingVersion = rightSibling->readLockOrRestart(restart);
                if (restart == false && getSurplus(rightSibling) > 0) {
                    siblingPos = rightSiblingPos;
                    opt = MergeOperation::BorrowFromRight;
                    return rightSibling;
                }
            }

            if (leftSibling) {
                bool restart = false;
                // get the read lock
                siblingVersion = leftSibling->readLockOrRestart(restart);
                // if restart is true, try right sibling
                if (restart == false) {
                    if (hasEnoughSpace(leftSibling, childNode->getCount())) {
                        siblingPos = leftSiblingPos;
                        opt = MergeOperation::RightToLeft;
                        return leftSibling;
                    }
                }
                // release the read lock of left sibling
                // EBR<UpdateThreshold,
                // Deallocator>::getLocalThreadData().leaveCritical();
            }

            if (rightSibling) {
                bool restart = false;
                // get the read lock
                siblingVersion = rightSibling->readLockOrRestart(restart);
                if (restart == false) {
                    if (hasEnoughSpace(rightSibling, childNode->getCount())) {
                        siblingPos = rightSiblingPos;
                        opt = MergeOperation::LeftToRight;
                        return rightSibling;
                    }
                }
                // EBR<UpdateThreshold,
                // Deallocator>::getLocalThreadData().leaveCritical();
            }
            return nullptr;
        };

        bool restart = false;
        NodeBase* siblingNode = choose_one_sibling();
        if (siblingNode == nullptr) {
            // if childNode is the only child of parent, try merge the parent
            // node first so as to get more "siblings".
            if (single_child && stack.size() > 2) {
                stack.pop_back();
                EraseMerge(stack);
            }
            return false; // retry
        }

        // Lock protocol, top to bottom, left to right

        parentNode->upgradeToWriteLockOrRestart(parentVersion, restart);
        if (restart) {
            return false;
        }

        if (opt == MergeOperation::LeftToRight || opt == MergeOperation::BorrowFromRight) {
            childNode->upgradeToWriteLockOrRestart(childVersion, restart);
            if (restart) {
                parentNode->writeUnlock();
                return false;
            }
            siblingNode->upgradeToWriteLockOrRestart(siblingVersion, restart);
            if (restart) {
                childNode->writeUnlock();
                parentNode->writeUnlock();
                return false;
            }
        } else if (opt == MergeOperation::RightToLeft || opt == MergeOperation::BorrowFromLeft) {
            siblingNode->upgradeToWriteLockOrRestart(siblingVersion, restart);
            if (restart) {
                parentNode->writeUnlock();
                return false;
            }
            childNode->upgradeToWriteLockOrRestart(childVersion, restart);
            if (restart) {
                siblingNode->writeUnlock();
                parentNode->writeUnlock();
                return false;
            }
        }

        bool parentNeedMerge = false, changeRoot = false;
        if (childNode->getType() == NodeType::BTreeLeaf) {
            auto child = static_cast<BTreeLeaf*>(childNode);
            auto sibling = static_cast<BTreeLeaf*>(siblingNode);
            if (opt == MergeOperation::LeftToRight) {
                child->merge(sibling);
                stats_.leaf_nodes--;
                // KeyType siblingMaxKey = sibling->max_key();
                // parentNode->keys_[childPos] = siblingMaxKey;
                changeRoot = parentNode->erase(childPos);
                // if (changeRoot && parentNode == root_.load()) {
                if (changeRoot && parentNode == root_) {
                    DCHECK(((uint64_t)parentNode) != 0xffffffffffffffffull);
                    EBRAddRetiredNode(parentNode);
                    root_.store(child);
                    // if (parentNode == root_) root_.store(child);
                }
            } else if (opt == MergeOperation::RightToLeft) {
                sibling->merge(child);
                stats_.leaf_nodes--;
                // KeyType childMaxKey = child->max_key();
                // parentNode->keys_[siblingPos] = childMaxKey;
                changeRoot = parentNode->erase(siblingPos);
                if (changeRoot && parentNode == root_.load()) {
                    // if (changeRoot) {
                    DCHECK(((uint64_t)parentNode) != 0xffffffffffffffffull);
                    EBRAddRetiredNode(parentNode);
                    root_.store(sibling);
                }
            } else if (opt == MergeOperation::BorrowFromRight) {
                reallocNode(childNode, siblingNode, 1, parentNode, childPos);
            } else if (opt == MergeOperation::BorrowFromLeft) {
                reallocNode(siblingNode, childNode, 0, parentNode, siblingPos);
            }
        } else {
            auto child = static_cast<BTreeInner*>(childNode);
            auto sibling = static_cast<BTreeInner*>(siblingNode);
            if (opt == MergeOperation::LeftToRight) {
                const KeyType& subTreeMaxKey = _getSubTreeMaxKey(child->children_[child->getCount()]);
                child->merge(sibling, subTreeMaxKey);
                stats_.inner_nodes--;
                // KeyType siblingSubTreeMaxKey = _getSubTreeMaxKey(sibling);
                changeRoot = parentNode->erase(childPos);
                if (changeRoot && parentNode == root_.load()) {
                    // if (changeRoot) {
                    DCHECK(((uint64_t)parentNode) != 0xffffffffffffffffull);
                    EBRAddRetiredNode(parentNode);
                    root_.store(child);
                }
            } else if (opt == MergeOperation::RightToLeft) {
                const KeyType& subTreeMaxKey = _getSubTreeMaxKey(sibling->children_[sibling->getCount()]);
                sibling->merge(child, subTreeMaxKey);
                stats_.inner_nodes--;
                changeRoot = parentNode->erase(siblingPos);
                if (changeRoot && parentNode == root_.load()) {
                    // if (changeRoot) {
                    DCHECK(((uint64_t)parentNode) != 0xffffffffffffffffull);
                    EBRAddRetiredNode(parentNode);
                    root_.store(sibling);
                }
            } else if (opt == MergeOperation::BorrowFromRight) {
                reallocNode(childNode, siblingNode, 1, parentNode, childPos);
            } else if (opt == MergeOperation::BorrowFromLeft) {
                reallocNode(siblingNode, childNode, 0, parentNode, siblingPos);
            }
        }

        if (opt != MergeOperation::BorrowFromRight && opt != MergeOperation::BorrowFromLeft) {
            parentNeedMerge = parentNode->needMerge();
        }

        if (opt == MergeOperation::LeftToRight || opt == MergeOperation::BorrowFromRight) {
            siblingNode->writeUnlock();
            childNode->writeUnlock();
        } else if (opt == MergeOperation::RightToLeft || opt == MergeOperation::BorrowFromLeft) {
            childNode->writeUnlock();
            siblingNode->writeUnlock();
        }

        parentNode->writeUnlock();
        if (parentNeedMerge) {
            stack.pop_back();
            parentVersion = parentNode->readLockOrRestart(restart);
            if (!restart) {
                stack.back().version = parentVersion;
                EraseMerge(stack);
            }
        }
        return true;
    }

    /**
     * find key and all its corresponding values
     * return true if key exists
     */
    bool lookup(const KeyType& key, ValueType& result) { return _lookup(key, result); }

    /**
     * find key and all its corresponding values
     * return true if key exists
     */
    bool lookupForUpdate(const KeyType& key,
                         std::function<void(const KeyType& key, ValueType& value)> update_processor) {
        return _lookupForUpdate(key, update_processor);
    }

    /**
     * find key, take write locks for all the necessary leaf nodes,
     * find the prev_key and the next_key, and invoke the provided function
     */
    bool lookupForNextKeyUpdate(
        const KeyType& key, std::function<void(const KeyType* prev_key, ValueType* prev_value, const KeyType* cur_key,
                                               ValueType* cur_value, const KeyType* next_key, ValueType* next_value)>
                                update_processor) {
        return _lookupForNextKeyUpdate(key, update_processor);
    }

    /**
     * find <key, value>
     * return true if <key, value> exists and delete successfully
     * NOTE: lookup only append data to result
     */
    bool lookup(const KeyType& key, const ValueType& value, ValueType& result) {
        return _lookup({key, value}, result, false);
    }

    /**
     * Returns retryItr() iterator for the B+ Tree
     */
    BPlusTreeIterator retryItr() { return BPlusTreeIterator::getRetryIterator(); }

    /**
     * Returns endItr() iterator for the B+ Tree
     */
    BPlusTreeIterator endItr() { return BPlusTreeIterator::getEndIterator(); }

    uint64_t getInnerNodeSize() const { return InnerPageSize; }

    uint64_t getLeafNodeSize() const { return sizeof(BTreeLeaf); }

    uint64_t getNumInnerNodes() const { return stats_.inner_nodes.load(); }

    uint64_t getNumLeafNodes() const { return stats_.leaf_nodes.load(); }

    std::size_t size() const { return stats_.num_items; }

    double getAverageFillFactor() const {
        auto numLeaves = getNumLeafNodes();
        auto maximumItems = numLeaves * BTreeLeaf::maxEntries;
        return stats_.num_items / (maximumItems * 1.0);
    }

    static void EBREnter() { EBR<UpdateThreshold, Deallocator>::getLocalThreadData().enterCritical(); }

    static void EBRExit() { EBR<UpdateThreshold, Deallocator>::getLocalThreadData().leaveCritical(); }

    static void EBRAddRetiredNode(NodeBase* node) { EBR<UpdateThreshold, Deallocator>::getLocalThreadData().addRetiredNode(node); }

  private:
    const KeyComparator keyComp_;
    const ValueComparator valueComp_;

    /** whether key is unique */
    const int keyUnique_;

    std::atomic<NodeBase*> root_;

    struct tree_stats {
        alignas(64) std::atomic<uint64_t> inner_nodes{0};
        alignas(64) std::atomic<uint64_t> leaf_nodes{0};
        alignas(64) std::atomic<uint64_t> num_items{0};
    };
    tree_stats stats_;

    const KeyType& _getSubTreeMaxKey(NodeBase* node) {
        int restartCount = 0;
    restart:
        if (restartCount++)
            yield(restartCount);

        bool needRestart = false;
        uint64_t version = node->readLockOrRestart(needRestart);
        if (needRestart)
            goto restart;

        BTreeInner* parent = nullptr;
        uint64_t parentVersion = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);
            if (parent) {
                parent->readUnlockOrRestart(parentVersion, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            parentVersion = version;

            // get the last child
            auto pos = node->getCount();
            node = inner->children_[pos];

            inner->checkOrRestart(version, needRestart);
            if (needRestart)
                goto restart;
            version = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        }

        auto leaf = static_cast<BTreeLeaf*>(node);
        // int pos = leaf->getCount() ? leaf->getCount() - 1 : 0;
        const KeyType& res = leaf->getMaxKey();
        if (parent) {
            parent->readUnlockOrRestart(parentVersion, needRestart);
            if (needRestart) {
                leaf->readUnlockOrRestart(version, needRestart);
                goto restart;
            }
        }

        node->readUnlockOrRestart(version, needRestart);
        if (needRestart)
            goto restart;
        return res;
    }

    btreeolc::RemoveResult _remove_with_value_predicate(
        const KeyValuePair& element, std::function<btreeolc::RemovePredicateResult(const ValueType&)> predicate) {
        return _remove_with_value_predicate_policy(element.first, predicate);
    }

    /**
     * @param flag Delete key and all its corresponding values when flag is true
     */
    bool _remove(const KeyType& deleteKey) {
        return _remove_policy<>(deleteKey, [](const ValueType&) { return true; });
    }

    /**
     * @param flag Delete key and all its corresponding values when flag is true
     */
    bool _remove_and_process_adjacent_tuples(
        const KeyType& deleteKey,
        std::function<bool(const KeyType* prev_key, ValueType* prev_value, const KeyType* cur_key, ValueType* cur_value,
                           const KeyType* next_key, ValueType* next_value)>
            adjacent_tuples_processor) {
        return _remove_policy<RemovePolicyLockAdjacentLeaves>(deleteKey, adjacent_tuples_processor);
    }

    struct RemovePolicyLockAdjacentLeaves {};

    template <typename... Policies, typename Processor>
    bool _remove_policy(const KeyType& deleteKey, Processor&& processor) {
        constexpr bool lock_adjacent = (false || ... || std::is_same_v<RemovePolicyLockAdjacentLeaves, Policies>);

        int restartCount = 0;
        bool saved_success = false;
        bool result_saved = false;
    restart:
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        std::vector<StackNodeElement> stack;
        NodeBase* node = root_.load();
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || node != root_) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }
        stack.push_back(StackNodeElement{node, -1, versionNode});

        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            BTreeInner* inner = static_cast<BTreeInner*>(node);
            if (parent) {
                parent->checkOrRestart(versionParent, needRestart);
                if (needRestart) {
                    goto restart;
                }
            }
            parent = inner;
            versionParent = versionNode;

            unsigned child_pos = inner->lowerBound(deleteKey, keyComp_);
            node = inner->children_[child_pos];
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart) {
                goto restart;
            }
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart) {
                goto restart;
            }
            stack.push_back(StackNodeElement{node, int(child_pos), versionNode});
        }

        BTreeLeaf* leafNode = static_cast<BTreeLeaf*>(node);
        leafNode->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
            goto restart;
        }
        if (parent) {
            parent->checkOrRestart(versionParent, needRestart);
            if (needRestart) {
                leafNode->writeUnlock();
                goto restart;
            }
        }

        unsigned pos = leafNode->lowerBound(deleteKey, keyComp_);
        bool success = false;
        std::vector<BTreeInner*> separator_update_locks;
        BTreeInner* separator_update_node = nullptr;
        int separator_update_pos = -1;
        auto unlock_separator_update_path = [&]() {
            for (auto it = separator_update_locks.rbegin(); it != separator_update_locks.rend(); ++it) {
                (*it)->writeUnlock();
            }
            separator_update_locks.clear();
            separator_update_node = nullptr;
            separator_update_pos = -1;
        };
        auto lock_separator_update_path = [&](bool deleting_leaf_max_key) {
            if (!deleting_leaf_max_key || stack.size() <= 1) {
                return true;
            }

            for (int stack_pos = static_cast<int>(stack.size()) - 1; stack_pos > 0; --stack_pos) {
                auto* ancestor = static_cast<BTreeInner*>(stack[stack_pos - 1].node);
                uint64_t ancestor_version = stack[stack_pos - 1].version;
                ancestor->upgradeToWriteLockOrRestart(ancestor_version, needRestart);
                if (needRestart) {
                    unlock_separator_update_path();
                    return false;
                }
                separator_update_locks.push_back(ancestor);

                int child_pos = stack[stack_pos].pos;
                if (child_pos >= 0 && child_pos < ancestor->getCount()) {
                    separator_update_node = ancestor;
                    separator_update_pos = child_pos;
                    return true;
                }
            }
            return true;
        };
        auto apply_separator_update = [&]() {
            if (separator_update_node != nullptr && separator_update_pos >= 0 && leafNode->getCount() > 0) {
                separator_update_node->keys_[separator_update_pos] = leafNode->getMaxKey();
            }
        };

        if (pos < leafNode->getCount() && saved_success == false) {
            const KeyType& key = leafNode->keys_[pos];
            if (keyComp_(key, deleteKey) == 0) {
                bool deleting_leaf_max_key = pos == leafNode->getCount() - 1;
                if constexpr (lock_adjacent) {
                    BTreeLeaf* leaf = leafNode;
                    BTreeLeaf *prevLeaf = nullptr, *nextLeaf = nullptr;
                    KeyType *prev_key = nullptr, *cur_key = nullptr, *next_key = nullptr;
                    ValueType *prev_value = nullptr, *cur_value = nullptr, *next_value = nullptr;

                    cur_key = &leaf->keys_[pos];
                    cur_value = &leaf->values_[pos];

                    if (pos > 0) {
                        prev_key = &leaf->keys_[pos - 1];
                        prev_value = &leaf->values_[pos - 1];
                    } else {
                        prevLeaf = leaf->pre_;
                        if (prevLeaf != nullptr) {
                            prevLeaf->writeLockOrRestart(needRestart);
                            if (needRestart == true) {
                                leaf->writeUnlock();
                                goto restart;
                            }
                            if (prevLeaf->getCount() > 0) {
                                prev_key = &prevLeaf->keys_[prevLeaf->getCount() - 1];
                                prev_value = &prevLeaf->values_[prevLeaf->getCount() - 1];
                            }
                        }
                    }

                    if (pos < leaf->getCount() - 1) {
                        next_key = &leaf->keys_[pos + 1];
                        next_value = &leaf->values_[pos + 1];
                    } else {
                        nextLeaf = leaf->next_;
                        if (nextLeaf != nullptr) {
                            nextLeaf->writeLockOrRestart(needRestart);
                            if (needRestart == true) {
                                leaf->writeUnlock();
                                if (prevLeaf)
                                    prevLeaf->writeUnlock();
                                goto restart;
                            }
                            if (nextLeaf->getCount() > 0) {
                                next_key = &nextLeaf->keys_[0];
                                next_value = &nextLeaf->values_[0];
                            }
                        }
                    }

                    bool should_remove = processor(prev_key, prev_value, cur_key, cur_value, next_key, next_value);
                    if (should_remove) {
                        if (!lock_separator_update_path(deleting_leaf_max_key)) {
                            if (prevLeaf)
                                prevLeaf->writeUnlock();
                            if (nextLeaf)
                                nextLeaf->writeUnlock();
                            leafNode->writeUnlock();
                            goto restart;
                        }
                        success = leafNode->erase(pos, keyComp_, valueComp_, false);
                        if (success) {
                            stats_.num_items--;
                            apply_separator_update();
                        }
                        unlock_separator_update_path();
                    }

                    if (prevLeaf)
                        prevLeaf->writeUnlock();
                    if (nextLeaf)
                        nextLeaf->writeUnlock();
                } else {
                    const ValueType& value = leafNode->values_[pos];
                    bool should_remove = processor(value);
                    if (should_remove) {
                        if (!lock_separator_update_path(deleting_leaf_max_key)) {
                            leafNode->writeUnlock();
                            goto restart;
                        }
                        success = leafNode->erase(pos, keyComp_, valueComp_, false);
                        if (success) {
                            stats_.num_items--;
                            apply_separator_update();
                        }
                        unlock_separator_update_path();
                    }
                }

                saved_success = success;
                result_saved = true;
            }

            result_saved = true;
            saved_success = success;
        }

        if (result_saved == false) {
            result_saved = true;
            saved_success = success;
        }

        bool leafNeedMerge = leafNode->needMerge();
        leafNode->writeUnlock();

        if (stack.size() > 1 && leafNeedMerge) {
            versionNode = leafNode->readLockOrRestart(needRestart);
            if (needRestart) {
                return saved_success;
            }
            stack.back().version = versionNode;
            auto stack_copy = stack;
            if (!EraseMerge(stack_copy)) {
                return saved_success;
            }
        }

        DCHECK(result_saved);
        return saved_success;
    }

    template <typename Predicate>
    btreeolc::RemoveResult _remove_with_value_predicate_policy(const KeyType& deleteKey, Predicate&& predicate) {
        int restartCount = 0;
        btreeolc::RemoveResult saved_result = btreeolc::RemoveResult::VALUE_NOT_SATISFYING_PREDICATE;
        bool result_saved = false;
    restart:
        if (restartCount++)
            yield(restartCount, true);
        bool needRestart = false;

        std::vector<StackNodeElement> stack;
        NodeBase* node = root_.load();
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || node != root_) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }
        stack.push_back(StackNodeElement{node, -1, versionNode});

        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            BTreeInner* inner = static_cast<BTreeInner*>(node);
            if (parent) {
                parent->checkOrRestart(versionParent, needRestart);
                if (needRestart) {
                    goto restart;
                }
            }
            parent = inner;
            versionParent = versionNode;

            unsigned child_pos = inner->lowerBound(deleteKey, keyComp_);
            node = inner->children_[child_pos];
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart) {
                goto restart;
            }
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart) {
                goto restart;
            }
            stack.push_back(StackNodeElement{node, int(child_pos), versionNode});
        }

        if (parent) {
            parent->checkOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
        }

        BTreeLeaf* leafNode = static_cast<BTreeLeaf*>(node);
        unsigned pos = leafNode->lowerBound(deleteKey, keyComp_);
        btreeolc::RemoveResult result = btreeolc::RemoveResult::GOOD;

        if (pos < leafNode->getCount() && result_saved == false) {
            const KeyType& key = leafNode->keys_[pos];
            const ValueType& value = leafNode->values_[pos];
            if (keyComp_(key, deleteKey) == 0) {
                leafNode->upgradeToWriteLockOrRestart(versionNode, needRestart);
                if (needRestart) {
                    leafNode->readUnlockOrRestart(versionNode, needRestart);
                    goto restart;
                }
                if (parent) {
                    parent->checkOrRestart(versionParent, needRestart);
                    if (needRestart) {
                        leafNode->writeUnlock();
                        goto restart;
                    }
                }

                auto predicate_result = predicate(value);

                if (predicate_result == btreeolc::RemovePredicateResult::GOOD) {
                    leafNode->erase(pos, keyComp_, valueComp_, false);
                    result = btreeolc::RemoveResult::GOOD;
                    stats_.num_items--;
                } else if (predicate_result == btreeolc::RemovePredicateResult::VALUE_HAS_OTHER_REFERENCE) {
                    result = btreeolc::RemoveResult::VALUE_HAS_OTHER_REFERENCE;
                } else {
                    result = btreeolc::RemoveResult::VALUE_NOT_SATISFYING_PREDICATE;
                }

                leafNode->downgradeToReadLock(versionNode);

                result_saved = true;
                saved_result = result;

                bool leafNeedMerge = leafNode->needMerge();
                if (stack.size() > 1 && leafNeedMerge) {
                    stack.back().version = versionNode;
                    auto stack_copy = stack;
                    if (!EraseMerge(stack_copy)) {
                        leafNode->readUnlockOrRestart(versionNode, needRestart);
                        goto restart;
                    }
                }
                leafNode->readUnlockOrRestart(versionNode, needRestart);
                return result;
            }
            result = btreeolc::RemoveResult::KEY_NOT_FOUND;
            result_saved = true;
            saved_result = result;
        } else {
            result = btreeolc::RemoveResult::KEY_NOT_FOUND;
        }

        if (result_saved == false) {
            result_saved = true;
            saved_result = result;
        }

        bool leafNeedMerge = leafNode->needMerge();
        if (stack.size() > 1 && leafNeedMerge) {
            stack.back().version = versionNode;
            auto stack_copy = stack;
            if (!EraseMerge(stack_copy)) {
                leafNode->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
        }
        leafNode->readUnlockOrRestart(versionNode, needRestart);

        DCHECK(result_saved);
        return saved_result;
    }

    bool _lookupForUpdate(const KeyType& key,
                          std::function<void(const KeyType& key, ValueType& value)> update_processor) {
        return _lookup_update_policy<>(key, update_processor);
    }

    bool _lookupForNextKeyUpdate(
        const KeyType& key, std::function<void(const KeyType* prev_key, ValueType* prev_value, const KeyType* cur_key,
                                               ValueType* cur_value, const KeyType* next_key, ValueType* next_value)>
                                update_processor) {
        return _lookup_update_policy<PolicyLockAdjacentLeaves>(key, update_processor);
    }

    /**
     * @param flag find key and it corresponding value when flag is true
     */
    bool _lookup(const KeyValuePair& element, ValueType& result, bool flag) {
        if (flag) {
            return _lookup_readonly_policy<>(element.first, result, nullptr);
        }
        return _lookup_readonly_policy<PolicyMatchValue>(element.first, result, &element.second);
    }

    /**
     * find key and it's corresponding value
     */
    bool _lookup(const KeyType& key, ValueType& result) { return _lookup_readonly_policy<>(key, result, nullptr); }

    // -------------------------
    // Lookup policies
    // -------------------------
    struct PolicyMatchValue {};
    struct PolicyLockAdjacentLeaves {};

    template <typename TargetPolicy, typename... Policies> static constexpr bool has_policy() {
        return (std::is_same_v<TargetPolicy, Policies> || ...);
    }

    template <typename... Policies>
    bool _lookup_readonly_policy(const KeyType& key, ValueType& result, const ValueType* expected_value) {
        int restartCount = 0;
    restart:
        if (restartCount++)
            yield(restartCount);
        bool needRestart = false;

        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(key, keyComp_)];
            prefetch((char*)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        }

        node->checkOrRestart(versionNode, needRestart);
        if (needRestart)
            goto restart;

        auto leaf = static_cast<BTreeLeaf*>(node);
        unsigned pos = leaf->lowerBound(key, keyComp_);
        bool success = false;
        if ((pos < leaf->getCount()) && keyComp_(leaf->keys_[pos], key) == 0) {
            const ValueType& cur_value = leaf->values_[pos];
            if constexpr (has_policy<PolicyMatchValue, Policies...>()) {
                if (expected_value && valueComp_(*expected_value, cur_value) == 0) {
                    success = true;
                    result = cur_value;
                }
            } else {
                success = true;
                result = cur_value;
            }
        }

        if (parent) {
            parent->readUnlockOrRestart(versionParent, needRestart);
            if (needRestart) {
                node->readUnlockOrRestart(versionNode, needRestart);
                goto restart;
            }
        }
        node->readUnlockOrRestart(versionNode, needRestart);
        if (needRestart)
            goto restart;
        return success;
    }

    template <typename... Policies, typename Processor>
    bool _lookup_update_policy(const KeyType& key, Processor&& processor) {
        int restartCount = 0;
    restart:
        if (restartCount++)
            yield(restartCount);
        bool needRestart = false;

        NodeBase* node = root_;
        uint64_t versionNode = node->readLockOrRestart(needRestart);
        if (needRestart || (node != root_)) {
            node->readUnlockOrRestart(versionNode, needRestart);
            goto restart;
        }

        BTreeInner* parent = nullptr;
        uint64_t versionParent = 0;

        while (node->getType() == NodeType::BTreeInner) {
            auto inner = static_cast<BTreeInner*>(node);

            if (parent) {
                parent->readUnlockOrRestart(versionParent, needRestart);
                if (needRestart)
                    goto restart;
            }

            parent = inner;
            versionParent = versionNode;

            node = inner->children_[inner->lowerBound(key, keyComp_)];
            prefetch((char*)node, sizeof(NodeMetaData));
            inner->checkOrRestart(versionNode, needRestart);
            if (needRestart)
                goto restart;
            versionNode = node->readLockOrRestart(needRestart);
            if (needRestart)
                goto restart;
        }

        node->checkOrRestart(versionNode, needRestart);
        if (needRestart)
            goto restart;

        auto leaf = static_cast<BTreeLeaf*>(node);
        leaf->upgradeToWriteLockOrRestart(versionNode, needRestart);
        if (needRestart) {
            goto restart;
        }
        if (parent) {
            parent->checkOrRestart(versionParent, needRestart);
            if (needRestart) {
                leaf->writeUnlock();
                goto restart;
            }
        }

        unsigned pos = leaf->lowerBound(key, keyComp_);
        bool success = false;

        if ((pos < leaf->getCount()) && keyComp_(leaf->keys_[pos], key) == 0) {
            success = true;
            if constexpr (has_policy<PolicyLockAdjacentLeaves, Policies...>()) {
                BTreeLeaf *prevLeaf = nullptr, *nextLeaf = nullptr;
                KeyType *cur_key = nullptr, *prev_key = nullptr, *next_key = nullptr;
                ValueType *cur_value = nullptr, *prev_value = nullptr, *next_value = nullptr;

                cur_key = &leaf->keys_[pos];
                cur_value = &leaf->values_[pos];

                if (pos > 0) {
                    prev_key = &leaf->keys_[pos - 1];
                    prev_value = &leaf->values_[pos - 1];
                } else {
                    prevLeaf = leaf->pre_;
                    if (prevLeaf != nullptr) {
                        prevLeaf->writeLockOrRestart(needRestart);
                        if (needRestart == true) {
                            leaf->writeUnlock();
                            goto restart;
                        }
                        if (prevLeaf->getCount() > 0) {
                            prev_key = &prevLeaf->keys_[prevLeaf->getCount() - 1];
                            prev_value = &prevLeaf->values_[prevLeaf->getCount() - 1];
                        }
                    }
                }

                if (pos < leaf->getCount() - 1) {
                    next_key = &leaf->keys_[pos + 1];
                    next_value = &leaf->values_[pos + 1];
                } else {
                    nextLeaf = leaf->next_;
                    if (nextLeaf != nullptr) {
                        nextLeaf->writeLockOrRestart(needRestart);
                        if (needRestart == true) {
                            leaf->writeUnlock();
                            if (prevLeaf)
                                prevLeaf->writeUnlock();
                            goto restart;
                        }
                        if (nextLeaf->getCount() > 0) {
                            next_key = &nextLeaf->keys_[0];
                            next_value = &nextLeaf->values_[0];
                        }
                    }
                }

                processor(prev_key, prev_value, cur_key, cur_value, next_key, next_value);

                leaf->writeUnlock();
                if (prevLeaf)
                    prevLeaf->writeUnlock();
                if (nextLeaf)
                    nextLeaf->writeUnlock();
                return success;
            } else {
                processor(leaf->keys_[pos], leaf->values_[pos]);
            }
        }

        leaf->writeUnlock();
        return success;
    }
public:
    using iterator = BPlusTreeIterator;
};

} // namespace btreeolc
