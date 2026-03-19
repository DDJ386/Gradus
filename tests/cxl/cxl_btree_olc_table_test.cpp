#include "common/CXLMemory.h"

#include "core/Table.h"

#include <atomic>
#include <cstdint>
#include <glog/logging.h>
#include <utility>

class Key {
  public:
    int key;
    uint64_t get_plain_key() const { return static_cast<uint64_t>(key); }
};
class KeyComparator {
  public:
    int operator()(const Key& a, const Key& b) const {
        if (a.key < b.key)
            return -1;
        else if (a.key > b.key)
            return 1;
        else
            return 0;
    }
};
class Value {
  public:
    int value;
};
class ValueComparator {
  public:
    int operator()(const Value& a, const Value& b) const {
        if (a.value == b.value) {
            return 1;
        } else {
            return 0;
        }
    }
};

bool test_function(star::ITable& table) {
    LOG(INFO) << "Starting test_function";
    std::vector<std::pair<Key, Value>> kvs;
    for (int i = 0; i < 1000; i++) {
        kvs.emplace_back(std::piecewise_construct, std::forward_as_tuple(Key{i}), std::forward_as_tuple(Value{i * 10}));
    }
    for (const auto& [k,v] : kvs) {
        bool success = table.insert(&k, &v);
        if(!success) {
            return false;
        }
        std::cout << "Inserted key: " << k.key << ", value: " << v.value << std::endl;
    }
    for (const auto& [k,v] : kvs) {
        Value val = *static_cast<Value*>(table.search_value(&k));
        if (val.value != v.value) {
            return false;
        }
        std::cout << "Searched key: " << k.key << ", value: " << val.value << std::endl;
    }
    return true;
}

int main(int argc, char* argv[]) {
    google::InitGoogleLogging(argv[0]);

    if(argc != 2) {
        std::cout << "Usage: " << argv[0] << " <host_id>" << std::endl;
        return 1;
    }

    const uint64_t hosts_id = std::stoi(argv[1]);
    star::init_cxlalloc_for_given_thread(1, 0, 3, hosts_id);

    star::CXLSWccTableBTreeOLC<Key, Value, KeyComparator, ValueComparator> table(0, 0);
    bool success = test_function(table);
    if (success) {
        std::cout << "Test passed." << std::endl;
    } else {
        std::cout << "Test failed." << std::endl;
    }
    return success ? 0 : 1;
}