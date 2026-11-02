#include <algorithm>
#include <cassert>
#include <cstdint>
#include <functional>
#include <glog/logging.h>
#include <map>
#include <random>
#include <sstream>
#include <thread>
#include <utility>
#include <vector>

#include "common/btree_olc/BTreeOLC.h"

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

using Tree = btreeolc::BPlusTree<int, int, IntComparator, IntValueComparator, 1024, 128, 128>;

std::vector<Tree::KeyValuePair> expected_scan(const std::map<int, int>& model, int low, int high, bool left_inclusive,
                                              bool right_inclusive, uint32_t limit) {
    std::vector<Tree::KeyValuePair> expected;
    auto it = left_inclusive ? model.lower_bound(low) : model.upper_bound(low);
    for (; it != model.end(); ++it) {
        const bool inside_right = right_inclusive ? it->first <= high : it->first < high;
        if (!inside_right) {
            break;
        }
        expected.push_back(*it);
        if (limit != 0 && expected.size() == limit) {
            break;
        }
    }
    return expected;
}

std::string describe_pairs(const std::vector<Tree::KeyValuePair>& pairs) {
    std::ostringstream out;
    out << "{";
    for (std::size_t i = 0; i < pairs.size(); ++i) {
        if (i != 0) {
            out << ", ";
        }
        out << "(" << pairs[i].first << "," << pairs[i].second << ")";
    }
    out << "}";
    return out.str();
}

void expect_scan(Tree& tree, const std::map<int, int>& model, int low, int high, bool left_inclusive,
                 bool right_inclusive, uint32_t limit, int step = -1, int op = -1) {
    std::vector<Tree::KeyValuePair> actual;
    tree.scan(low, high, left_inclusive, right_inclusive, limit, actual);
    auto expected = expected_scan(model, low, high, left_inclusive, right_inclusive, limit);
    CHECK(actual == expected) << "step=" << step << " op=" << op << " low=" << low << " high=" << high
                              << " left_inclusive=" << left_inclusive << " right_inclusive=" << right_inclusive
                              << " limit=" << limit << " actual=" << describe_pairs(actual)
                              << " expected=" << describe_pairs(expected);
}

void assert_matches_model(Tree& tree, const std::map<int, int>& model) {
    CHECK_EQ(tree.size(), model.size());

    for (int key = 0; key < 256; ++key) {
        int actual = -1;
        auto it = model.find(key);
        if (it == model.end()) {
            CHECK(!tree.lookup(key, actual));
        } else {
            CHECK(tree.lookup(key, actual));
            CHECK_EQ(actual, it->second);
        }
    }

    expect_scan(tree, model, 0, 255, true, true, 0);
    expect_scan(tree, model, 17, 190, false, true, 37);
    expect_scan(tree, model, 33, 121, true, false, 0);
}

void test_randomized_model_check() {
    Tree tree;
    std::map<int, int> model;
    std::mt19937 rng(0xB701C);
    std::uniform_int_distribution<int> key_dist(0, 255);
    std::uniform_int_distribution<int> op_dist(0, 99);

    for (int step = 0; step < 6000; ++step) {
        const int op = op_dist(rng);
        const int key = key_dist(rng);

        if (op < 35) {
            const int value = key * 1000 + step;
            const bool expected_inserted = model.emplace(key, value).second;
            CHECK_EQ(tree.insert(key, value), expected_inserted);
        } else if (op < 55) {
            const bool expected_removed = model.erase(key) != 0;
            CHECK_EQ(tree.remove(key), expected_removed);
        } else if (op < 80) {
            int actual = -1;
            auto it = model.find(key);
            CHECK_EQ(tree.lookup(key, actual), it != model.end());
            if (it != model.end()) {
                CHECK_EQ(actual, it->second);
            }
        } else {
            int low = key_dist(rng);
            int high = key_dist(rng);
            if (low > high) {
                std::swap(low, high);
            }
            const bool left_inclusive = (op & 1) == 0;
            const bool right_inclusive = (op & 2) == 0;
            const uint32_t limit = (op % 5 == 0) ? 11 : 0;
            expect_scan(tree, model, low, high, left_inclusive, right_inclusive, limit, step, op);
        }

        if (step % 257 == 0) {
            assert_matches_model(tree, model);
        }
    }

    assert_matches_model(tree, model);
}

void test_parallel_disjoint_key_stress() {
    Tree tree;
    constexpr int kThreads = 4;
    constexpr int kKeysPerThread = 1200;
    std::vector<std::thread> threads;

    for (int thread_id = 0; thread_id < kThreads; ++thread_id) {
        threads.emplace_back([&, thread_id] {
            const int base = thread_id * kKeysPerThread;
            for (int i = 0; i < kKeysPerThread; ++i) {
                CHECK(tree.insert(base + i, base + i));
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    threads.clear();

    CHECK_EQ(tree.size(), static_cast<std::size_t>(kThreads * kKeysPerThread));

    for (int thread_id = 0; thread_id < kThreads; ++thread_id) {
        threads.emplace_back([&, thread_id] {
            const int base = thread_id * kKeysPerThread;
            for (int i = 0; i < kKeysPerThread; i += 3) {
                const int key = base + i;
                CHECK(tree.lookupForUpdate(key, [&](const int& found_key, int& value) {
                    CHECK_EQ(found_key, key);
                    value += 7;
                }));
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    threads.clear();

    for (int thread_id = 0; thread_id < kThreads; ++thread_id) {
        threads.emplace_back([&, thread_id] {
            const int base = thread_id * kKeysPerThread;
            for (int i = 0; i < kKeysPerThread; i += 5) {
                CHECK(tree.remove(base + i));
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    std::size_t expected_size = 0;
    for (int key = 0; key < kThreads * kKeysPerThread; ++key) {
        const bool removed = key % kKeysPerThread % 5 == 0;
        int value = -1;
        if (removed) {
            CHECK(!tree.lookup(key, value));
        } else {
            CHECK(tree.lookup(key, value));
            const int expected_value = (key % kKeysPerThread % 3 == 0) ? key + 7 : key;
            CHECK_EQ(value, expected_value);
            expected_size++;
        }
    }
    CHECK_EQ(tree.size(), expected_size);

    std::vector<Tree::KeyValuePair> result;
    tree.scan(0, kThreads * kKeysPerThread, true, true, 0, result);
    CHECK_EQ(result.size(), expected_size);
    CHECK(
        std::is_sorted(result.begin(), result.end(), [](const Tree::KeyValuePair& lhs, const Tree::KeyValuePair& rhs) {
            return lhs.first < rhs.first;
        }));
}

} // namespace

int main() {
    test_randomized_model_check();
    test_parallel_disjoint_key_stress();
    return 0;
}
