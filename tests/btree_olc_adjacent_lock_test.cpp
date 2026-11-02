#include <algorithm>
#include <atomic>
#include <chrono>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <future>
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
#include <type_traits>
#include <utility>
#include <vector>

#include "common/btree_olc/EBR.h"

#define private public
#include "common/btree_olc/BTreeOLC.h"
#undef private

namespace {

struct IntComparator {
    int operator()(int a, int b) const {
        if (a < b) {
            return -1;
        }
        if (a > b) {
            return 1;
        }
        return 0;
    }
};

struct IntValueComparator {
    int operator()(int a, int b) const { return a == b ? 0 : 1; }
};

template <typename T> class BTreeInspector : public T {
  public:
    using Tree = T;
    using Leaf = typename Tree::BTreeLeaf;
    using Tree::Tree;

    Leaf* first_leaf() {
        auto* node = this->root_.load();
        while (node->getType() != Tree::NodeType::BTreeLeaf) {
            auto* inner = static_cast<typename Tree::BTreeInner*>(node);
            node = inner->children_[0];
        }
        return static_cast<Leaf*>(node);
    }

    typename Tree::NodeBase* root_node() { return this->root_.load(); }

    std::vector<Leaf*> leaves() {
        std::vector<Leaf*> result;
        for (auto* leaf = first_leaf(); leaf != nullptr; leaf = leaf->next_) {
            result.push_back(leaf);
        }
        return result;
    }
};

void test_leaf_split_updates_old_next_previous_pointer() {
    using Tree =
        BTreeInspector<btreeolc::BPlusTree<int, int, IntComparator, IntValueComparator, 1024, 128, 128>>;

    Tree tree;
    for (int key = 0; key < 1000 && tree.leaves().size() < 3; key += 10) {
        CHECK(tree.insert(key, key));
    }

    auto leaves = tree.leaves();
    CHECK_GE(leaves.size(), 3);

    auto* first = leaves[0];
    auto* old_next = first->next_;
    CHECK(old_next != nullptr);

    const int first_min_key = first->keys_[0];
    const int first_max_key = first->keys_[first->getCount() - 1];
    for (int key = first_min_key + 1; first->next_ == old_next && key < first_max_key; key += 2) {
        tree.insert(key, key);
    }

    auto* new_leaf = first->next_;
    CHECK(new_leaf != nullptr);
    CHECK(new_leaf != old_next);
    CHECK(new_leaf->next_ == old_next);
    CHECK(old_next->pre_ == new_leaf);
}

void test_insert_retry_releases_locked_previous_leaf() {
    using Tree = BTreeInspector<
        btreeolc::BPlusTree<int, int, IntComparator, IntValueComparator, 1024, 128, 128>>;

    Tree tree;
    bool saw_three_leaf_layout = false;
    for (int key = 0; key < 1000; ++key) {
        tree.insert(key, key);
        auto* first = tree.first_leaf();
        if (first != nullptr && first->next_ != nullptr && first->next_->next_ != nullptr) {
            saw_three_leaf_layout = true;
            break;
        }
    }

    CHECK(saw_three_leaf_layout);

    auto* prev_leaf = tree.first_leaf();
    auto* leaf = prev_leaf->next_;
    auto* next_leaf = leaf->next_;
    CHECK(prev_leaf != nullptr);
    CHECK(leaf != nullptr);
    CHECK(next_leaf != nullptr);
    CHECK(leaf->getCount() > 0);
    CHECK(next_leaf->getCount() > 0);

    while (leaf->getCount() > 0) {
        std::destroy_at(&leaf->keys_[leaf->getCount() - 1]);
        std::destroy_at(&leaf->values_[leaf->getCount() - 1]);
        leaf->setCount(leaf->getCount() - 1);
    }

    bool need_restart = false;
    next_leaf->writeLockOrRestart(need_restart);
    CHECK(!need_restart);

    const int insert_key = next_leaf->keys_[0] - 1;
    std::atomic<bool> insert_entered{false};
    auto insert_future = std::async(std::launch::async, [&] {
        return tree.insert_and_process_adjacent_tuples(
            insert_key,
            insert_key,
            [&](const int*, int*, const int*, int*) {
                insert_entered.store(true, std::memory_order_release);
                return true;
            });
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    next_leaf->writeUnlock();

    CHECK(insert_future.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready);
    CHECK(insert_future.get());
    CHECK(insert_entered.load(std::memory_order_acquire));
}

void test_read_unlock_preserves_prior_restart() {
    using Tree =
        BTreeInspector<btreeolc::BPlusTree<int, int, IntComparator, IntValueComparator, 1024, 128, 128>>;

    Tree tree;
    auto* leaf = tree.first_leaf();

    bool need_restart = false;
    uint64_t version = leaf->readLockOrRestart(need_restart);
    CHECK(!need_restart);

    need_restart = true;
    leaf->readUnlockOrRestart(version, need_restart);
    CHECK(need_restart);
}

} // namespace

int main() {
    test_leaf_split_updates_old_next_previous_pointer();
    test_insert_retry_releases_locked_previous_leaf();
    test_read_unlock_preserves_prior_restart();
    return 0;
}
