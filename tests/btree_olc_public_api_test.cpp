#include <algorithm>
#include <cassert>
#include <cstdint>
#include <functional>
#include <glog/logging.h>
#include <type_traits>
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

static_assert(std::is_same_v<decltype(std::declval<Tree&>().insert(1, 10, static_cast<bool*>(nullptr))), int>);
static_assert(std::is_same_v<decltype(std::declval<Tree&>().getValue(1, std::function<int(void)>{})), int>);

std::vector<std::pair<int, int>> make_pairs(std::initializer_list<int> keys) {
    std::vector<std::pair<int, int>> pairs;
    for (int key : keys) {
        pairs.push_back({key, key * 10});
    }
    return pairs;
}

void populate(Tree& tree, std::initializer_list<int> keys) {
    for (auto [key, value] : make_pairs(keys)) {
        CHECK(tree.insert(key, value));
    }
}

void expect_scan(Tree& tree, int low, int high, bool left_inclusive, bool right_inclusive, uint32_t limit,
                 const std::vector<std::pair<int, int>>& expected) {
    std::vector<Tree::KeyValuePair> result;
    tree.scan(low, high, left_inclusive, right_inclusive, limit, result);
    CHECK(result == expected);
}

void expect_remove_result(btreeolc::RemoveResult actual, btreeolc::RemoveResult expected) {
    CHECK(static_cast<int>(actual) == static_cast<int>(expected));
}

void test_insert_lookup_and_stats() {
    Tree tree;
    CHECK_EQ(tree.size(), 0);
    CHECK_EQ(tree.getNumLeafNodes(), 1);
    CHECK_EQ(tree.getNumInnerNodes(), 0);
    CHECK_GT(tree.getLeafNodeSize(), 0);
    CHECK_GT(tree.getInnerNodeSize(), 0);
    CHECK_EQ(tree.getAverageFillFactor(), 0.0);

    populate(tree, {30, 10, 20});

    CHECK_EQ(tree.size(), 3);
    CHECK_EQ(tree.getNumLeafNodes(), 1);
    CHECK_GT(tree.getAverageFillFactor(), 0.0);

    int value = 0;
    CHECK(tree.lookup(10, value));
    CHECK_EQ(value, 100);
    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 200);
    CHECK(!tree.lookup(40, value));

    CHECK(tree.lookup(20, 200, value));
    CHECK_EQ(value, 200);
    CHECK(!tree.lookup(20, 201, value));

    CHECK(!tree.insert(20, 999));
    CHECK_EQ(tree.size(), 3);
    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 200);

    CHECK(tree.endItr() == Tree::iterator::getEndIterator());
    CHECK(tree.retryItr() == Tree::iterator::getRetryIterator());
}

void test_range_scan_bounds_limit_and_clear() {
    Tree tree;
    populate(tree, {10, 20, 30, 40, 50});

    expect_scan(tree, 20, 40, true, true, 0, {{20, 200}, {30, 300}, {40, 400}});
    expect_scan(tree, 20, 40, false, true, 0, {{30, 300}, {40, 400}});
    expect_scan(tree, 20, 40, true, false, 0, {{20, 200}, {30, 300}});
    expect_scan(tree, 20, 50, false, false, 2, {{30, 300}, {40, 400}});

    std::vector<Tree::KeyValuePair> result{{-1, -1}};
    tree.scan(60, 70, true, true, 0, result);
    CHECK(result.empty());
}

void test_lookup_and_scan_for_update_mutate_values() {
    Tree tree;
    populate(tree, {10, 20, 30, 40});

    CHECK(tree.lookupForUpdate(20, [](const int& key, int& value) {
        CHECK_EQ(key, 20);
        value = 2020;
    }));
    CHECK(!tree.lookupForUpdate(25, [](const int&, int&) { CHECK(false); }));

    int value = 0;
    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 2020);

    std::vector<int> visited;
    tree.scanForUpdate(20, [&](const int& key, int& mutable_value, bool last_item) {
        visited.push_back(key);
        mutable_value += 1;
        CHECK(!last_item);
        return visited.size() == 2;
    });
    CHECK(visited == std::vector<int>({20, 30}));

    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 2021);
    CHECK(tree.lookup(30, value));
    CHECK_EQ(value, 301);

    visited.clear();
    tree.scanForUpdateNoContention(30, [&](const int& key, int& mutable_value, bool last_item) {
        visited.push_back(key);
        mutable_value += 2;
        return last_item;
    });
    CHECK(visited == std::vector<int>({30, 40}));
    CHECK(tree.lookup(30, value));
    CHECK_EQ(value, 303);
    CHECK(tree.lookup(40, value));
    CHECK_EQ(value, 402);
}

void test_next_key_insert_processors() {
    Tree tree;
    populate(tree, {10, 30, 50});

    bool called = false;
    CHECK(tree.insert_lock_next_key(20, 200, [&](const int* next_key, int* next_value) {
        called = true;
        CHECK(next_key != nullptr);
        CHECK(next_value != nullptr);
        CHECK_EQ(*next_key, 30);
        CHECK_EQ(*next_value, 300);
        *next_value = 303;
        return true;
    }));
    CHECK(called);

    int value = 0;
    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 200);
    CHECK(tree.lookup(30, value));
    CHECK_EQ(value, 303);

    called = false;
    CHECK(!tree.insert_lock_next_key(25, 250, [&](const int* next_key, int*) {
        called = true;
        CHECK(next_key != nullptr);
        CHECK_EQ(*next_key, 30);
        return false;
    }));
    CHECK(called);
    CHECK(!tree.lookup(25, value));
}

void test_adjacent_tuple_insert_lookup_and_remove_processors() {
    Tree tree;
    populate(tree, {10, 30, 50});

    bool called = false;
    CHECK(tree.insert_and_process_adjacent_tuples(
        20, 200, [&](const int* prev_key, int* prev_value, const int* next_key, int* next_value) {
            called = true;
            CHECK(prev_key != nullptr);
            CHECK(prev_value != nullptr);
            CHECK(next_key != nullptr);
            CHECK(next_value != nullptr);
            CHECK_EQ(*prev_key, 10);
            CHECK_EQ(*prev_value, 100);
            CHECK_EQ(*next_key, 30);
            CHECK_EQ(*next_value, 300);
            *prev_value = 101;
            *next_value = 301;
            return true;
        }));
    CHECK(called);

    int value = 0;
    CHECK(tree.lookup(10, value));
    CHECK_EQ(value, 101);
    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 200);
    CHECK(tree.lookup(30, value));
    CHECK_EQ(value, 301);

    called = false;
    CHECK(tree.lookupForNextKeyUpdate(20, [&](const int* prev_key, int* prev_value, const int* cur_key, int* cur_value,
                                              const int* next_key, int* next_value) {
        called = true;
        CHECK(prev_key != nullptr);
        CHECK(prev_value != nullptr);
        CHECK(cur_key != nullptr);
        CHECK(cur_value != nullptr);
        CHECK(next_key != nullptr);
        CHECK(next_value != nullptr);
        CHECK_EQ(*prev_key, 10);
        CHECK_EQ(*cur_key, 20);
        CHECK_EQ(*next_key, 30);
        *prev_value += 1;
        *cur_value += 1;
        *next_value += 1;
    }));
    CHECK(called);

    CHECK(tree.lookup(10, value));
    CHECK_EQ(value, 102);
    CHECK(tree.lookup(20, value));
    CHECK_EQ(value, 201);
    CHECK(tree.lookup(30, value));
    CHECK_EQ(value, 302);

    called = false;
    CHECK(tree.remove_and_process_adjacent_keys(20, [&](const int* prev_key, int* prev_value, const int* cur_key,
                                                        int* cur_value, const int* next_key, int* next_value) {
        called = true;
        CHECK(prev_key != nullptr);
        CHECK(prev_value != nullptr);
        CHECK(cur_key != nullptr);
        CHECK(cur_value != nullptr);
        CHECK(next_key != nullptr);
        CHECK(next_value != nullptr);
        CHECK_EQ(*prev_key, 10);
        CHECK_EQ(*cur_key, 20);
        CHECK_EQ(*cur_value, 201);
        CHECK_EQ(*next_key, 30);
        *prev_value += 10;
        *next_value += 10;
        return true;
    }));
    CHECK(called);
    CHECK(!tree.lookup(20, value));
    CHECK(tree.lookup(10, value));
    CHECK_EQ(value, 112);
    CHECK(tree.lookup(30, value));
    CHECK_EQ(value, 312);
}

void test_remove_variants_and_predicate_results() {
    Tree tree;
    populate(tree, {10, 20, 30, 40});

    expect_remove_result(tree.remove(20,
                                     [](const int& value) {
                                         CHECK_EQ(value, 200);
                                         return btreeolc::RemovePredicateResult::VALUE_NOT_SATISFYING_PREDICATE;
                                     }),
                         btreeolc::RemoveResult::VALUE_NOT_SATISFYING_PREDICATE);
    CHECK_EQ(tree.size(), 4);

    expect_remove_result(
        tree.remove(20, [](const int&) { return btreeolc::RemovePredicateResult::VALUE_HAS_OTHER_REFERENCE; }),
        btreeolc::RemoveResult::VALUE_HAS_OTHER_REFERENCE);
    CHECK_EQ(tree.size(), 4);

    expect_remove_result(tree.remove(20, [](const int&) { return btreeolc::RemovePredicateResult::GOOD; }),
                         btreeolc::RemoveResult::GOOD);
    CHECK_EQ(tree.size(), 3);

    int value = 0;
    CHECK(!tree.lookup(20, value));
    expect_remove_result(tree.remove(20, [](const int&) { return btreeolc::RemovePredicateResult::GOOD; }),
                         btreeolc::RemoveResult::KEY_NOT_FOUND);

    CHECK(tree.remove(30));
    CHECK_EQ(tree.size(), 2);
    CHECK(!tree.remove(30));

    CHECK(tree.remove(40, 999));
    CHECK_EQ(tree.size(), 1);
    CHECK(!tree.lookup(40, value));
}

void test_operations_across_leaf_splits() {
    Tree tree;
    for (int key = 0; key < 80; key += 2) {
        CHECK(tree.insert(key, key + 1000));
    }

    CHECK_GT(tree.getNumLeafNodes(), 1);
    CHECK_GT(tree.size(), 0);

    std::vector<Tree::KeyValuePair> result;
    tree.scan(15, 27, true, true, 0, result);
    CHECK(result
          == std::vector<Tree::KeyValuePair>({{16, 1016}, {18, 1018}, {20, 1020}, {22, 1022}, {24, 1024}, {26, 1026}}));

    int visited = 0;
    tree.scanForUpdate(70, [&](const int& key, int& value, bool last_item) {
        CHECK_GE(key, 70);
        value += 1;
        visited++;
        return last_item;
    });
    CHECK_EQ(visited, 5);

    int value = 0;
    CHECK(tree.lookup(78, value));
    CHECK_EQ(value, 1079);
}

} // namespace

int main() {
    test_insert_lookup_and_stats();
    test_range_scan_bounds_limit_and_clear();
    test_lookup_and_scan_for_update_mutate_values();
    test_next_key_insert_processors();
    test_adjacent_tuple_insert_lookup_and_remove_processors();
    test_remove_variants_and_predicate_results();
    test_operations_across_leaf_splits();
    return 0;
}
