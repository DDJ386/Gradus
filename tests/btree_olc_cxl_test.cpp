#include <glog/logging.h>

#include <mutex>

#include <boost/interprocess/offset_ptr.hpp>

#include "common/CXLMemory.h"
#include "common/btree_olc_cxl/BTreeOLC_CXL.h"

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

struct OffsetValue {
    OffsetValue() = default;
    explicit OffsetValue(int* row_) : row(row_) {}

    OffsetValue(const OffsetValue& other) {
        row = other.row.get();
        marker = other.marker;
    }

    OffsetValue& operator=(const OffsetValue& other) {
        row = other.row.get();
        marker = other.marker;
        return *this;
    }

    boost::interprocess::offset_ptr<int> row{nullptr};
    int marker{0};
};

struct OffsetValueComparator {
    int operator()(const OffsetValue& a, const OffsetValue& b) const {
        return a.row.get() == b.row.get() ? 0 : 1;
    }
};

using OffsetTree =
    btreeolc_cxl::BPlusTree<int, OffsetValue, IntComparator, OffsetValueComparator, 1024, 128, 128>;

void ensure_cxlalloc_initialized() {
    static std::once_flag once;
    std::call_once(once, [] { star::init_cxlalloc_for_given_thread(1, 0, 1, 0); });
}

void test_leaf_erase_rebases_offset_ptr_values() {
    ensure_cxlalloc_initialized();

    auto* tree = new OffsetTree();
    static int rows[16] = {};
    for (int key = 1; key <= 5; ++key) {
        rows[key] = key * 10;
        OffsetValue value(&rows[key]);
        value.marker = key;
        CHECK(tree->insert(key, value));
    }

    CHECK(tree->remove(3));

    OffsetValue result;
    CHECK(tree->lookup(4, result));
    CHECK_EQ(result.row.get(), &rows[4]);
    CHECK_EQ(result.marker, 4);
}

} // namespace

int main(int argc, char** argv) {
    google::InitGoogleLogging(argv[0]);

    test_leaf_erase_rebases_offset_ptr_values();

    return 0;
}
