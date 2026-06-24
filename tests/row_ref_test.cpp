#include "core/Table.h"

#include <cstring>

#include <glog/logging.h>

using namespace star;

namespace {

void test_row_ref_owns_key_and_points_to_external_value() {
    int key = 7;
    int value = 11;

    RowRef row(&key, sizeof(key), &value);
    key = 42;

    CHECK_NE(row.key, &key);
    CHECK_EQ(*static_cast<int*>(row.key), 7);
    CHECK_EQ(row.value, &value);

    *static_cast<int*>(row.value) = 19;
    CHECK_EQ(value, 19);
}

void test_row_ref_move_preserves_value_pointer_without_freeing_it() {
    int key = 3;
    int value = 5;
    RowRef row(&key, sizeof(key), &value);

    RowRef moved(std::move(row));

    CHECK_EQ(*static_cast<int*>(moved.key), 3);
    CHECK_EQ(moved.value, &value);
    CHECK_EQ(row.key, nullptr);
    CHECK_EQ(row.value, nullptr);
}

} // namespace

int main() {
    test_row_ref_owns_key_and_points_to_external_value();
    test_row_ref_move_preserves_value_pointer_without_freeing_it();
}
