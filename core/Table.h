//
// Created by Yi Lu on 7/18/18.
//

#pragma once

#include "common/CXLMemory.h"
#include "common/ClassOf.h"
#include "common/Encoder.h"
#include "common/HashMap.h"
#include "common/StringPiece.h"
#include "common/btree_olc/BTreeOLC.h"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <thread>
#include <tuple>
#include <utility>

namespace star {

class ITable {
  public:
    enum { HASHMAP, BTREE };

    // using MetaDataType = std::atomic<uint64_t>;

    class row_entity {
      public:
        row_entity() = default;
        row_entity(const void* key, uint64_t key_size, void* meta, void* data, uint64_t row_size)
            : key_size(key_size), meta(meta), data(data), row_size(row_size) {
            DCHECK(key_size <= max_key_size);
            std::memcpy(this->key, key, key_size);
        }

        static constexpr uint64_t max_key_size = 64;
        char key[max_key_size];
        uint64_t key_size;
        void* meta{nullptr}; // MetadataType*
        void* data{nullptr}; // DataType*
        uint64_t row_size;
    };

    virtual ~ITable() = default;

    virtual uint64_t get_plain_key(const void* key) = 0;

    virtual int compare_key(const void* a, const void* b) = 0;

    virtual std::tuple<void*, void*> search(const void* key) = 0;

    virtual bool contains(const void* key) { return true; }

    virtual void* search_value(const void* key) = 0;

    virtual void* search_metadata(const void* key) = 0;

    virtual void scan(const void* min_key, std::function<bool(const void*, void*, void*, bool)> scan_processor) = 0;

    virtual bool insert(const void* key, const void* value, bool is_placeholder = false) = 0;

    virtual bool insert_alias(const void* key, void* new_data_ptr, bool is_placeholder = false) {
        CHECK(false) << "insert_alias is not supported by this table type.";
        return false;
    }

    virtual bool insert_lock_next_key(const void* key, const void* value,
                                      std::function<bool(const void*, void*, void*)> next_key_processor,
                                      bool is_placeholder = false) {
        CHECK(false) << "insert_lock_next_key is not supported by this table type.";
        return false;
    }

    virtual bool insert_and_process_adjacent_tuples(
        const void* key, const void* value,
        std::function<bool(const void* prev_key, void* prev_meta, void* prev_data, const void* next_key,
                           void* next_meta, void* next_data)>
            update_processor,
        bool is_placeholder = false) {
        CHECK(false) << "insert_and_process_adjacent_tuples is not supported by this table type.";
        return false;
    }

    virtual bool remove(const void* key) = 0;

    virtual bool remove_and_process_adjacent_tuples(
        const void* key,
        std::function<bool(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            processor) {
        CHECK(false) << "remove_and_process_adjacent_tuples is not supported by this table type.";
        return false;
    }

    virtual void update(
        const void* key, const void* value,
        std::function<void(const void*, const void*)> on_update = [](const void*, const void*) {}) = 0;

    virtual void update_alias(
        const void* key, void* new_data_ptr,
        std::function<void(const void*, void*)> on_update = [](const void*, void*) {}) {
        CHECK(false) << "update_alias is not supported by this table type.";
    }

    virtual bool search_and_update_next_key_info(
        const void* key,
        std::function<void(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            update_processor) {
        CHECK(false) << "remove_and_process_adjacent_tuples is not supported by this table type.";
        return false;
    }

    virtual void deserialize_value(const void* key, StringPiece stringPiece) = 0;

    virtual void serialize_value(Encoder& enc, const void* value) = 0;

    virtual std::size_t key_size() const = 0;

    virtual std::size_t value_size() const = 0;

    virtual std::size_t field_size() const = 0;

    virtual std::size_t tableID() const = 0;

    virtual std::size_t partitionID() const = 0;

    virtual int tableType() const = 0;

    virtual void turn_on_cow() {}

    virtual void dump_copy(std::function<void(const void*, const void*)> dump_processor,
                           std::function<void()> unlock_processor) {}

    virtual bool cow_dump_finished() { return true; }

    virtual std::function<void()> turn_off_cow() {
        return []() {};
    }

    virtual void move_all_into_cxl(
        std::function<bool(ITable*, const void*, std::tuple<void*, void*>&, bool)> move_in_func) {
        CHECK(0);
    }
};

class Row {
  public:
    Row() = default;

    Row(const Row&) = delete;
    Row& operator=(const Row&) = delete;

    Row(Row&& other) noexcept : key(other.key), value(other.value) {
        other.key = nullptr;
        other.value = nullptr;
    }

    Row& operator=(Row&& other) noexcept {
        if (this != &other) {
            delete[] static_cast<char*>(key);
            delete[] static_cast<char*>(value);
            key = other.key;
            value = other.value;
            other.key = nullptr;
            other.value = nullptr;
        }
        return *this;
    }

    Row(const void* key, uint64_t key_size, const void* value, uint64_t value_size) {
        this->key = new char[key_size];
        this->value = new char[value_size];
        std::memcpy(this->key, key, key_size);
        if (value != nullptr) {
            std::memcpy(this->value, value, value_size);
        }
    }
    ~Row() {
        delete[] static_cast<char*>(key);
        delete[] static_cast<char*>(value);
        key = nullptr;
        value = nullptr;
    }

    void* key{nullptr};
    void* value{nullptr};
};

class RowRef {
  public:
    RowRef() = default;

    RowRef(const RowRef&) = delete;
    RowRef& operator=(const RowRef&) = delete;

    RowRef(RowRef&& other) noexcept : key(other.key), key_size(other.key_size), value(other.value) {
        other.key = nullptr;
        other.key_size = 0;
        other.value = nullptr;
    }

    RowRef& operator=(RowRef&& other) noexcept {
        if (this != &other) {
            delete[] static_cast<char*>(key);
            key = other.key;
            key_size = other.key_size;
            value = other.value;
            other.key = nullptr;
            other.key_size = 0;
            other.value = nullptr;
        }
        return *this;
    }

    RowRef(const void* key, uint64_t key_size, void* value) {
        this->key = new char[key_size];
        std::memcpy(this->key, key, key_size);
        this->key_size = key_size;
        this->value = value;
    }

    ~RowRef() {
        delete[] static_cast<char*>(key);
        key = nullptr;
        value = nullptr;
    }

    void* key{nullptr};
    uint64_t key_size{0};
    void* value{nullptr};
};

class RowView {
  public:
    RowView() = default;

    RowView(const RowView& other) : key_size(other.key_size), value(other.value) {
        std::memcpy(this->key, other.key, other.key_size);
    }

    RowView& operator=(const RowView& other) {
        if (this != &other) {
            if (this->key != nullptr) {
                delete[] static_cast<char*>(key);
            }
            key = new char[other.key_size];
            std::memcpy(this->key, other.key, other.key_size);
            this->key_size = other.key_size;
            this->value = other.value;
        }
        return *this;
    }

    RowView(RowView&& other) noexcept : key(other.key), key_size(other.key_size), value(other.value) {
        other.key = nullptr;
        other.value = nullptr;
    }

    RowView& operator=(RowView&& other) noexcept {
        if (this != &other) {
            if (this->key != nullptr) {
                delete[] static_cast<char*>(key);
            }
            key = other.key;
            key_size = other.key_size;
            value = other.value;
            other.key = nullptr;
            other.value = nullptr;
        }
        return *this;
    }

    ~RowView() {
        delete[] static_cast<char*>(key);
        key = nullptr;
    }

    RowView(const void* key, uint64_t key_size, const void* value) {
        this->key = new char[key_size];
        std::memcpy(this->key, key, key_size);
        this->key_size = key_size;
        this->value = value;
    }
    void* key{nullptr};
    uint64_t key_size{0};
    const void* value{nullptr};
};

class MetaInitFuncNothing {
  public:
    uint64_t operator()(bool is_tuple_valid = true) { return 0; }
};

template <class MetaDataType, class ValueType> class InlineTableRowStorage {
  public:
    InlineTableRowStorage() = default;
    InlineTableRowStorage(uint64_t metadata, const ValueType& value) : metadata_(metadata), value_(value) {}

    MetaDataType& metadata() { return metadata_; }
    ValueType& value() { return value_; }

  private:
    MetaDataType metadata_;
    ValueType value_;
};

template <class MetaDataType, class ValueType> class CXLDataTableRowStorage {
  public:
    CXLDataTableRowStorage() : metadata_() {
        auto allocator = CXLSWccAllocator<ValueType>();
        value_ = std::to_address(std::allocator_traits<CXLSWccAllocator<ValueType>>::allocate(allocator, 1));
        std::allocator_traits<CXLSWccAllocator<ValueType>>::construct(allocator, value_);
    }

    CXLDataTableRowStorage(uint64_t metadata, const ValueType& value) : metadata_(metadata) {
        auto allocator = CXLSWccAllocator<ValueType>();
        value_ = std::to_address(std::allocator_traits<CXLSWccAllocator<ValueType>>::allocate(allocator, 1));
        std::allocator_traits<CXLSWccAllocator<ValueType>>::construct(allocator, value_, value);
    }

    CXLDataTableRowStorage(const CXLDataTableRowStorage&) = delete;
    CXLDataTableRowStorage& operator=(const CXLDataTableRowStorage&) = delete;

    ~CXLDataTableRowStorage() {
        auto allocator = CXLSWccAllocator<ValueType>();
        std::allocator_traits<CXLSWccAllocator<ValueType>>::destroy(allocator, value_);
        std::allocator_traits<CXLSWccAllocator<ValueType>>::deallocate(
            allocator, typename CXLSWccAllocator<ValueType>::pointer(value_), 1);
    }

    MetaDataType& metadata() { return metadata_; }
    ValueType& value() { return *value_; }

  private:
    MetaDataType metadata_;
    ValueType* value_;
};

template <std::size_t N, class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing,
          template <typename> typename Allocator = std::allocator,
          template <typename, typename> typename RowStorage = InlineTableRowStorage>
class TableHashMap : public ITable {
  public:
    virtual ~TableHashMap() override = default;

    TableHashMap(std::size_t tableID, std::size_t partitionID) : tableID_(tableID), partitionID_(partitionID) {}

    uint64_t get_plain_key(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return k.get_plain_key();
    }

    int compare_key(const void* a, const void* b) override {
        const auto& k_a = *static_cast<const KeyType*>(a);
        const auto& k_b = *static_cast<const KeyType*>(b);
        return KeyComparator()(k_a, k_b);
    }

    std::tuple<void*, void*> search(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        CHECK(map_.contains(k) == true);
        auto& v = map_[k];
        return std::make_tuple(&v.metadata(), &v.value());
    }

    void* search_value(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        return &map_[k].value();
    }

    void* search_metadata(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        return &map_[k].metadata();
    }

    bool contains(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return map_.contains(k);
    }

    void scan(const void* min_key,
              std::function<bool(const void* key, void* meta, void* data, bool)> scan_processor) override {
        // hash table does not support scan
        CHECK(false) << "Hash table does not support scan";
    }

    bool insert(const void* key, const void* value, bool is_placeholder = false) override {
        // hash table does not handle concurrent inserts, so it will always
        // succeed
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);
        // bool ok = map_.contains(k);
        // DCHECK(ok == false);
        // auto& row = map_[k];
        // std::get<1>(row) = v;
        bool ok = map_.try_emplace(k, MetaInitFunc()(), v);
        return ok;
        return true;
    }

    bool insert_lock_next_key(const void* key, const void* value,
                              std::function<bool(const void*, void*, void*)> next_key_processor,
                              bool is_placeholder = false) override {
        CHECK(0);
    }

    bool insert_and_process_adjacent_tuples(const void* key, const void* value,
                                            std::function<bool(const void* prev_key, void* prev_meta, void* prev_data,
                                                               const void* next_key, void* next_meta, void* next_data)>
                                                update_processor,
                                            bool is_placeholder = false) override {
        CHECK(0);
    }

    bool remove(const void* key) override { CHECK(0); }

    bool remove_and_process_adjacent_tuples(
        const void* key,
        std::function<bool(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            processor) override {
        CHECK(0);
    }

    void update(const void* key, const void* value, std::function<void(const void*, const void*)> on_update) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);
        auto& row = map_[k];
        on_update(key, &row.value());
        row.value() = v;
    }

    bool search_and_update_next_key_info(
        const void* key,
        std::function<void(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            update_processor) override {
        // no need to maintain next-key information for unordered tables
        return true;
    }

    void deserialize_value(const void* key, StringPiece stringPiece) override {
        std::size_t size = stringPiece.size();
        const auto& k = *static_cast<const KeyType*>(key);
        auto& row = map_[k];
        auto& v = row.value();

        Decoder dec(stringPiece);
        dec >> v;

        DCHECK(size - dec.size() == ClassOf<ValueType>::size());
    }

    void serialize_value(Encoder& enc, const void* value) override {
        std::size_t size = enc.size();
        const auto& v = *static_cast<const ValueType*>(value);
        enc << v;

        DCHECK(enc.size() - size == ClassOf<ValueType>::size());
    }

    std::size_t key_size() const override { return sizeof(KeyType); }

    std::size_t value_size() const override { return sizeof(ValueType); }

    std::size_t field_size() const override { return ClassOf<ValueType>::size(); }

    std::size_t tableID() const override { return tableID_; }

    std::size_t partitionID() const override { return partitionID_; }

    int tableType() const override { return HASHMAP; }

    void move_all_into_cxl(
        std::function<bool(ITable*, const void*, std::tuple<void*, void*>&, bool)> move_in_func) override {
        auto processor = [&](const KeyType& key, RowStorage<MetaDataType, ValueType>& row) {
            void* meta_ptr = &row.metadata();
            void* data_ptr = &row.value();
            std::tuple<void*, void*> row_tuple(meta_ptr, data_ptr);
            bool ret = move_in_func(this, &key, row_tuple, false);
        };

        map_.iterate_non_const(processor, []() {});
    }

  private:
    HashMap<N, KeyType, RowStorage<MetaDataType, ValueType>, Allocator> map_;
    std::size_t tableID_;
    std::size_t partitionID_;
};

template <std::size_t N, class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing>
using CXLSWccTableHashMap =
    TableHashMap<N, KeyType, ValueType, KeyComparator, ValueComparator, MetaDataType, MetaInitFunc, CXLSWccAllocator>;

template <std::size_t N, class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing>
using CXLHWccTableHashMap =
    TableHashMap<N, KeyType, ValueType, KeyComparator, ValueComparator, MetaDataType, MetaInitFunc, CXLHWccAllocator>;

template <std::size_t N, class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing>
using CXLDataTableHashMap = TableHashMap<N, KeyType, ValueType, KeyComparator, ValueComparator, MetaDataType,
                                       MetaInitFunc, std::allocator, CXLDataTableRowStorage>;

template <class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing,
          template <typename> typename Allocator = std::allocator,
          template <typename, typename> typename RowStorage = InlineTableRowStorage>
class TableBTreeOLC : public ITable {
  public:
    static constexpr uint64_t update_threshold = 1024;
    static constexpr uint64_t leaf_page_size = 4096;
    static constexpr uint64_t inner_page_size = 4096;

    using ValueStruct = RowStorage<MetaDataType, ValueType>;

    // std::atomic has implicitly deleted copy-constructor
    // so we need to define a ValueType that supports it
    struct BTreeOLCValue {
        BTreeOLCValue() = default;

        BTreeOLCValue(const BTreeOLCValue& value)
            : metadata(value.metadata), data(value.data) {}

        BTreeOLCValue& operator=(const BTreeOLCValue& value) {
            this->metadata = value.metadata;
            this->data = value.data;
            return *this;
        }

        MetaDataType* metadata{nullptr};
        ValueType* data{nullptr};
    };

    struct BTreeOLCValueComparator {
        int operator()(const BTreeOLCValue& a, const BTreeOLCValue& b) const {
            if (a.metadata == b.metadata && a.data == b.data)
                return 0;
            else
                return 1;
        }
    };

    using BTree = btreeolc::BPlusTree<KeyType, BTreeOLCValue, KeyComparator, BTreeOLCValueComparator, update_threshold,
                                      leaf_page_size, inner_page_size, Allocator>;

    virtual ~TableBTreeOLC() override{};

    TableBTreeOLC(std::size_t tableID, std::size_t partitionID) : tableID_(tableID), partitionID_(partitionID) {}

    uint64_t get_plain_key(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return k.get_plain_key();
    }

    int compare_key(const void* a, const void* b) override {
        const auto& k_a = *static_cast<const KeyType*>(a);
        const auto& k_b = *static_cast<const KeyType*>(b);
        return KeyComparator()(k_a, k_b);
    }

    std::tuple<void*, void*> search(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success == true) {
            return std::make_tuple(static_cast<void*>(value.metadata), static_cast<void*>(value.data));
        } else {
            return std::make_tuple(nullptr, nullptr);
        }
    }

    void* search_value(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success == true) {
            return value.data;
        } else {
            return nullptr;
        }
    }

    void* search_metadata(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success == true) {
            return value.metadata;
        } else {
            return nullptr;
        }
    }

    bool contains(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success) {
            return true;
        } else {
            return false;
        }
    }

    void scan(const void* min_key, std::function<bool(const void*, void*, void*, bool)> scan_processor) override {
        const auto& min_k = *static_cast<const KeyType*>(min_key);

        auto processor = [&](const KeyType& key, BTreeOLCValue& value, bool is_last_tuple) -> bool {
            if (KeyComparator()(key, min_k) < 0) {
                return false;
            }
            MetaDataType* meta_ptr = value.metadata;
            ValueType* data_ptr = value.data;

            bool should_end = scan_processor(&key, meta_ptr, data_ptr, is_last_tuple);

            if (should_end == false) {
                CHECK(KeyComparator()(key, min_k) >= 0);
                return false;
            } else {
                return true;
            }
        };

        btree.scanForUpdate(min_k, processor);
    }

    // used by other baselines
    bool insert(const void* key, const void* value, bool is_placeholder = false) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);

        bool is_tuple_valid = !is_placeholder;

        // create value that will not be moved around
        auto allocator = Allocator<ValueStruct>();
        ValueStruct* row = std::to_address(std::allocator_traits<Allocator<ValueStruct>>::allocate(allocator, 1));
        CHECK(row != nullptr);
        std::allocator_traits<Allocator<ValueStruct>>::construct(
            allocator, row, MetaInitFunc()(is_tuple_valid), v);

        // BTreeOLCValue will be moved around and thus only stores pointers to
        // the actual value
        BTreeOLCValue btree_value;
        btree_value.metadata = &row->metadata();
        btree_value.data = &row->value();

        // insert BTreeOLCValue to BTreeOLC
        bool success = btree.insert(k, btree_value);
        return success;
    }

    // used by TwoPL
    bool insert_lock_next_key(const void* key, const void* value,
                              std::function<bool(const void*, void*, void*)> next_key_processor,
                              bool is_placeholder = false) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);

        CHECK(is_placeholder == true);

        auto processor = [&](const KeyType* key, BTreeOLCValue* value) -> bool {
            MetaDataType* meta_ptr = value->metadata;
            ValueType* data_ptr = value->data;

            return next_key_processor(key, meta_ptr, data_ptr);
        };

        bool is_tuple_valid = !is_placeholder;

        // create value that will not be moved around
        auto allocator = Allocator<ValueStruct>();
        ValueStruct* row = std::to_address(std::allocator_traits<Allocator<ValueStruct>>::allocate(allocator, 1));
        CHECK(row != nullptr);
        std::allocator_traits<Allocator<ValueStruct>>::construct(
            allocator, row, MetaInitFunc()(is_tuple_valid), v);

        // BTreeOLCValue will be moved around and thus only stores pointers to
        // the actual value
        BTreeOLCValue btree_value;
        btree_value.metadata = &row->metadata();
        btree_value.data = &row->value();

        // insert BTreeOLCValue to BTreeOLC
        bool success = btree.insert_lock_next_key(k, btree_value, processor);
        return success;
    }

    // used by Pasha
    bool insert_and_process_adjacent_tuples(const void* key, const void* value,
                                            std::function<bool(const void* prev_key, void* prev_meta, void* prev_data,
                                                               const void* next_key, void* next_meta, void* next_data)>
                                                processor,
                                            bool is_placeholder = false) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);

        CHECK(is_placeholder == true);

        bool is_tuple_valid = !is_placeholder;

        // create value that will not be moved around
        auto allocator = Allocator<ValueStruct>();
        ValueStruct* row = std::to_address(std::allocator_traits<Allocator<ValueStruct>>::allocate(allocator, 1));
        CHECK(row != nullptr);
        std::allocator_traits<Allocator<ValueStruct>>::construct(
            allocator, row, MetaInitFunc()(is_tuple_valid), v);

        // BTreeOLCValue will be moved around and thus only stores pointers to
        // the actual value
        BTreeOLCValue btree_value;
        btree_value.metadata = &row->metadata();
        btree_value.data = &row->value();

        auto adjacent_tuples_processor = [&](const KeyType* prev_key, BTreeOLCValue* prev_value,
                                             const KeyType* next_key, BTreeOLCValue* next_value) -> bool {
            MetaDataType *prev_meta_ptr = nullptr, *next_meta_ptr = nullptr;
            void *prev_data = nullptr, *next_data = nullptr;

            if (prev_value != nullptr) {
                prev_meta_ptr = prev_value->metadata;
                prev_data = prev_value->data;
            }
            if (next_value != nullptr) {
                next_meta_ptr = next_value->metadata;
                next_data = next_value->data;
            }

            return processor(prev_key, prev_meta_ptr, prev_data, next_key, next_meta_ptr, next_data);
        };

        // insert BTreeOLCValue to BTreeOLC
        bool success = btree.insert_and_process_adjacent_tuples(k, btree_value, adjacent_tuples_processor);
        return success;
    }

    bool remove(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        bool success = btree.remove(k);
        CHECK(success == true);

        return success;
    }

    bool remove_and_process_adjacent_tuples(
        const void* key,
        std::function<bool(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            processor) override {
        const auto& k = *static_cast<const KeyType*>(key);

        auto adjacent_tuples_processor = [&](const KeyType* prev_key, BTreeOLCValue* prev_value, const KeyType* cur_key,
                                             BTreeOLCValue* cur_value, const KeyType* next_key,
                                             BTreeOLCValue* next_value) -> bool {
            void *prev_meta = nullptr, *cur_meta = nullptr, *next_meta = nullptr;
            void *prev_data = nullptr, *cur_data = nullptr, *next_data = nullptr;

            if (prev_value != nullptr) {
                prev_meta = prev_value->metadata;
                prev_data = prev_value->data;
            }
            if (cur_value != nullptr) {
                cur_meta = cur_value->metadata;
                cur_data = cur_value->data;
            }
            if (next_value != nullptr) {
                next_meta = next_value->metadata;
                next_data = next_value->data;
            }

            return processor(prev_key, prev_meta, prev_data, cur_key, cur_meta, cur_data, next_key, next_meta,
                             next_data);
        };

        bool success = btree.remove_and_process_adjacent_keys(k, adjacent_tuples_processor);
        CHECK(success == true);

        return success;
    }

    void update(const void* key, const void* value, std::function<void(const void*, const void*)> on_update) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);

        BTreeOLCValue btree_value;
        bool success = btree.lookup(k, btree_value);
        CHECK(success == true);

        on_update(key, btree_value.data);
        *btree_value.data = v;
    }

    bool search_and_update_next_key_info(
        const void* key,
        std::function<void(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            update_processor) override {
        auto processor = [&](const KeyType* prev_key, BTreeOLCValue* prev_value, const KeyType* cur_key,
                             BTreeOLCValue* cur_value, const KeyType* next_key, BTreeOLCValue* next_value) {
            void *prev_meta = nullptr, *cur_meta = nullptr, *next_meta = nullptr;
            void *prev_data = nullptr, *cur_data = nullptr, *next_data = nullptr;
            if (prev_value != nullptr) {
                prev_meta = prev_value->metadata;
                prev_data = prev_value->data;
            }
            if (cur_value != nullptr) {
                cur_meta = cur_value->metadata;
                cur_data = cur_value->data;
            }
            if (next_value != nullptr) {
                next_meta = next_value->metadata;
                next_data = next_value->data;
            }
            update_processor(prev_key, prev_meta, prev_data, cur_key, cur_meta, cur_data, next_key, next_meta,
                             next_data);
        };

        const auto& k = *static_cast<const KeyType*>(key);
        return btree.lookupForNextKeyUpdate(k, processor);
    }

    void deserialize_value(const void* key, StringPiece stringPiece) override {
        std::size_t size = stringPiece.size();
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);
        CHECK(success == true);

        auto& v = *value.data;

        Decoder dec(stringPiece);
        dec >> v;

        DCHECK(size - dec.size() == ClassOf<ValueType>::size());
    }

    void serialize_value(Encoder& enc, const void* value) override {
        std::size_t size = enc.size();
        const auto& v = *static_cast<const ValueType*>(value);
        enc << v;

        DCHECK(enc.size() - size == ClassOf<ValueType>::size());
    }

    std::size_t key_size() const override { return sizeof(KeyType); }

    std::size_t value_size() const override { return sizeof(ValueType); }

    std::size_t field_size() const override { return ClassOf<ValueType>::size(); }

    std::size_t tableID() const override { return tableID_; }

    std::size_t partitionID() const override { return partitionID_; }

    int tableType() const override { return BTREE; }

    void move_all_into_cxl(
        std::function<bool(ITable*, const void*, std::tuple<void*, void*>&, bool)> move_in_func) override {
        auto processor = [&](const KeyType& key, BTreeOLCValue& value, bool) -> bool {
            void* meta_ptr = value.metadata;
            void* data_ptr = value.data;
            std::tuple<void*, void*> row_tuple(meta_ptr, data_ptr);
            bool ret = move_in_func(this, &key, row_tuple, false);
            return false;
        };

        KeyType start_key;
        memset(&start_key, 0, sizeof(KeyType));
        CHECK(start_key.get_plain_key() == 0);
        btree.scanForUpdateNoContention(start_key, processor);
    }

  private:
    BTree btree;
    std::size_t tableID_;
    std::size_t partitionID_;
};

template <class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing>
using CXLSWccTableBTreeOLC =
    TableBTreeOLC<KeyType, ValueType, KeyComparator, ValueComparator, MetaDataType, MetaInitFunc, CXLSWccAllocator>;

template <class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>, class MetaInitFunc = MetaInitFuncNothing>
using CXLDataTableBTreeOLC =
    TableBTreeOLC<KeyType, ValueType, KeyComparator, ValueComparator, MetaDataType, MetaInitFunc, std::allocator,
                  CXLDataTableRowStorage>;

template <class KeyType, class ValueType, class KeyComparator, class ValueComparator, class MetaDataType>
class GradusBTreeOLCTable : public ITable {
  public:
    static constexpr uint64_t update_threshold = 1024;
    static constexpr uint64_t leaf_page_size = 4096;
    static constexpr uint64_t inner_page_size = 4096;

    // Values remain in CXL memory; row metadata is process-local DRAM.
    template <typename T> using Allocator = CXLSWccAllocator<T>;
    template <typename T> using MetadataAllocator = std::allocator<T>;

    struct ValueStruct {
        MetaDataType* meta;
        ValueType* data;

        // A default-constructed value is used as the destination of B+Tree lookup.
        // Keep it allocation-free; the stored row is copied into it by the tree.
        ValueStruct() : meta(nullptr), data(nullptr) {}

        explicit ValueStruct(bool is_tuple_valid) {
            auto meta_allocator = MetadataAllocator<MetaDataType>();
            meta = std::to_address(std::allocator_traits<MetadataAllocator<MetaDataType>>::allocate(meta_allocator, 1));
            std::allocator_traits<MetadataAllocator<MetaDataType>>::construct(meta_allocator, meta, is_tuple_valid);

            auto data_allocator = Allocator<ValueType>();
            data = std::to_address(std::allocator_traits<Allocator<ValueType>>::allocate(data_allocator, 1));
            std::allocator_traits<Allocator<ValueType>>::construct(data_allocator, data);
        }

        ValueStruct(ValueType* value_ptr, bool is_tuple_valid = true) : data(value_ptr) {
            auto meta_allocator = MetadataAllocator<MetaDataType>();
            meta = std::to_address(std::allocator_traits<MetadataAllocator<MetaDataType>>::allocate(meta_allocator, 1));
            std::allocator_traits<MetadataAllocator<MetaDataType>>::construct(meta_allocator, meta, is_tuple_valid);
        }

        ~ValueStruct() {
            // auto meta_allocator = Allocator<MetaDataType>();
            // auto data_allocator = Allocator<ValueType>();
            // std::allocator_traits<Allocator<MetaDataType>>::destroy(meta_allocator, meta);
            // std::allocator_traits<Allocator<ValueType>>::destroy(data_allocator, data);
            // std::allocator_traits<Allocator<MetaDataType>>::deallocate(meta_allocator, meta, 1);
            // std::allocator_traits<Allocator<ValueType>>::deallocate(data_allocator, data, 1);
        }
    };

    // std::atomic has implicitly deleted copy-constructor
    // so we need to define a ValueType that supports it
    struct BTreeOLCValue {
        ValueStruct row;

        BTreeOLCValue() = default;
        explicit BTreeOLCValue(bool is_tuple_valid) : row(is_tuple_valid) {}
    };

    struct BTreeOLCValueComparator {
        int operator()(const BTreeOLCValue& a, const BTreeOLCValue& b) const {
            if (a.row.meta == b.row.meta && a.row.data == b.row.data)
                return 0;
            else
                return 1;
        }
    };

    using BTree = btreeolc::BPlusTree<KeyType, BTreeOLCValue, KeyComparator, BTreeOLCValueComparator, update_threshold,
                                      leaf_page_size, inner_page_size>;

    virtual ~GradusBTreeOLCTable() override = default;

    GradusBTreeOLCTable(std::size_t tableID, std::size_t partitionID) : tableID_(tableID), partitionID_(partitionID) {}

    uint64_t get_plain_key(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return k.get_plain_key();
    }

    int compare_key(const void* a, const void* b) override {
        const auto& k_a = *static_cast<const KeyType*>(a);
        const auto& k_b = *static_cast<const KeyType*>(b);
        return KeyComparator()(k_a, k_b);
    }

    std::tuple<void*, void*> search(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success == true) {
            return std::make_tuple(value.row.meta, value.row.data);
        } else {
            return std::make_tuple(nullptr, nullptr);
        }
    }

    void* search_value(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success == true) {
            return value.row.data;
        } else {
            return nullptr;
        }
    }

    void* search_metadata(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success == true) {
            return value.row.meta;
        } else {
            return nullptr;
        }
    }

    bool contains(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);

        if (success) {
            return true;
        } else {
            return false;
        }
    }

    void scan(const void* min_key, std::function<bool(const void*, void*, void*, bool)> scan_processor) override {
        const auto& min_k = *static_cast<const KeyType*>(min_key);

        auto processor = [&](const KeyType& key, BTreeOLCValue& value, bool is_last_tuple) -> bool {
            if (KeyComparator()(key, min_k) < 0) {
                return false;
            }
            MetaDataType* meta_ptr = value.row.meta;
            ValueType* data_ptr = value.row.data;

            bool should_end = scan_processor(&key, meta_ptr, data_ptr, is_last_tuple);

            if (should_end == false) {
                CHECK(KeyComparator()(key, min_k) >= 0);
                return false;
            } else {
                return true;
            }
        };

        btree.scanForUpdate(min_k, processor);
    }

    // used by other baselines
    bool insert(const void* key, const void* value, bool is_placeholder = false) override {
        BTreeOLCValue btree_value(!is_placeholder);
        std::memcpy(btree_value.row.data, value, value_size());
        if (SwccRegion::wc) _mm_sfence();

        // insert BTreeOLCValue to BTreeOLC
        const auto& k = *static_cast<const KeyType*>(key);
        bool success = btree.insert(k, btree_value);
        return success;
    }

    bool insert_alias(const void* key, void* new_data_ptr, bool is_placeholder = false) override {
        BTreeOLCValue btree_value;
        btree_value.row = ValueStruct(static_cast<ValueType*>(new_data_ptr), !is_placeholder);

        // insert BTreeOLCValue to BTreeOLC
        const auto& k = *static_cast<const KeyType*>(key);
        bool success = btree.insert(k, btree_value);
        return success;
    }

    void update(
        const void* key, const void* value,
        std::function<void(const void*, const void*)> on_update = [](const void*, const void*) {}) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);

        BTreeOLCValue btree_value;
        bool success = btree.lookup(k, btree_value);
        CHECK(success == true);
        on_update(key, btree_value.row.data);
        std::memcpy(btree_value.row.data, value, value_size());
        if (SwccRegion::wc) _mm_sfence();
    }

    void update_alias(
        const void* key, void* new_data_ptr,
        std::function<void(const void*, void*)> on_update = [](const void*, const void*) {}) override {
        const auto& k = *static_cast<const KeyType*>(key);
        bool success = btree.lookupForUpdate(k, [&](const KeyType&, BTreeOLCValue& btree_value) {
            on_update(key, &btree_value.row);
            btree_value.row.data = static_cast<ValueType*>(new_data_ptr);
        });
        CHECK(success == true);
    }

    bool remove(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);

        bool success = btree.remove(k);
        CHECK(success == true);

        return success;
    }

    void deserialize_value(const void* key, StringPiece stringPiece) override {
        std::size_t size = stringPiece.size();
        const auto& k = *static_cast<const KeyType*>(key);

        BTreeOLCValue value;
        bool success = btree.lookup(k, value);
        CHECK(success == true);

        auto& v = *(static_cast<ValueType*>(value.row.data));

        Decoder dec(stringPiece);
        dec >> v;

        DCHECK(size - dec.size() == ClassOf<ValueType>::size());
    }

    void serialize_value(Encoder& enc, const void* value) override {
        std::size_t size = enc.size();
        const auto& v = *static_cast<const ValueType*>(value);
        enc << v;

        DCHECK(enc.size() - size == ClassOf<ValueType>::size());
    }

    std::size_t key_size() const override { return sizeof(KeyType); }

    std::size_t value_size() const override { return sizeof(ValueType); }

    std::size_t field_size() const override { return ClassOf<ValueType>::size(); }

    std::size_t tableID() const override { return tableID_; }

    std::size_t partitionID() const override { return partitionID_; }

    int tableType() const override { return BTREE; }

    void move_all_into_cxl(
        std::function<bool(ITable*, const void*, std::tuple<void*, void*>&, bool)> move_in_func) override {
        CHECK(false);
    }

  private:
    BTree btree;
    std::size_t tableID_;
    std::size_t partitionID_;
};

template <class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>>
class HStoreTable : public ITable {
  public:
    virtual ~HStoreTable() override = default;

    HStoreTable(std::size_t tableID, std::size_t partitionID) : tableID_(tableID), partitionID_(partitionID) {}

    uint64_t get_plain_key(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return k.get_plain_key();
    }

    int compare_key(const void* a, const void* b) override {
        const auto& k_a = *static_cast<const KeyType*>(a);
        const auto& k_b = *static_cast<const KeyType*>(b);
        return KeyComparator()(k_a, k_b);
    }

    std::tuple<void*, void*> search(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        auto& v = map_[k];
        return std::make_tuple(nullptr, &(v));
    }

    void* search_value(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        return &map_[k];
    }

    void* search_metadata(const void* key) override {
        static MetaDataType v;
        return &v;
    }

    bool contains(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return map_.contains(k);
    }

    void scan(const void* min_key,
              std::function<bool(const void* key, void* meta, void* data, bool)> scan_processor) override {
        // hash table does not support scan
        CHECK(0);
    }

    bool insert(const void* key, const void* value, bool is_placeholder = false) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);
        bool ok = map_.contains(k);
        DCHECK(ok == false);
        auto& row = map_[k];
        row = v;

        return true;
    }

    bool insert_lock_next_key(const void* key, const void* value,
                              std::function<bool(const void*, void*, void*)> next_key_processor,
                              bool is_placeholder = false) override {
        CHECK(0);
    }

    bool insert_and_process_adjacent_tuples(const void* key, const void* value,
                                            std::function<bool(const void* prev_key, void* prev_meta, void* prev_data,
                                                               const void* next_key, void* next_meta, void* next_data)>
                                                update_processor,
                                            bool is_placeholder = false) override {
        CHECK(0);
    }

    bool remove(const void* key) override { CHECK(0); }

    bool remove_and_process_adjacent_tuples(
        const void* key,
        std::function<bool(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            processor) override {
        CHECK(0);
    }

    void update(const void* key, const void* value, std::function<void(const void*, const void*)> on_update) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);
        auto& row = map_[k];
        on_update(key, &row);
        row = v;
    }

    bool search_and_update_next_key_info(
        const void* key,
        std::function<void(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            update_processor) override {
        // no need to maintain next-key information for unordered tables
        return true;
    }

    void deserialize_value(const void* key, StringPiece stringPiece) override {
        std::size_t size = stringPiece.size();
        const auto& k = *static_cast<const KeyType*>(key);
        auto& row = map_[k];
        auto& v = row;

        Decoder dec(stringPiece);
        dec >> v;

        DCHECK(size - dec.size() == ClassOf<ValueType>::size());
    }

    void serialize_value(Encoder& enc, const void* value) override {
        std::size_t size = enc.size();
        const auto& v = *static_cast<const ValueType*>(value);
        enc << v;

        DCHECK(enc.size() - size == ClassOf<ValueType>::size());
    }

    std::size_t key_size() const override { return sizeof(KeyType); }

    std::size_t value_size() const override { return sizeof(ValueType); }

    std::size_t field_size() const override { return ClassOf<ValueType>::size(); }

    std::size_t tableID() const override { return tableID_; }

    std::size_t partitionID() const override { return partitionID_; }

    int tableType() const override { return HASHMAP; }

  private:
    UnsafeHashMap<KeyType, ValueType> map_;
    std::size_t tableID_;
    std::size_t partitionID_;
};

template <std::size_t N, class KeyType, class ValueType, class KeyComparator, class ValueComparator,
          class MetaDataType = std::atomic<uint64_t>>
class HStoreCOWTable : public ITable {
  public:
    virtual ~HStoreCOWTable() override = default;

    HStoreCOWTable(std::size_t tableID, std::size_t partitionID) : tableID_(tableID), partitionID_(partitionID) {}

    uint64_t get_plain_key(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return k.get_plain_key();
    }

    int compare_key(const void* a, const void* b) override {
        const auto& k_a = *static_cast<const KeyType*>(a);
        const auto& k_b = *static_cast<const KeyType*>(b);
        return KeyComparator()(k_a, k_b);
    }

    std::tuple<void*, void*> search(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        auto& v = map_[k];
        return std::make_tuple(nullptr, &(v));
    }

    void* search_value(const void* key) override {
        CHECK(contains(key) == true);
        const auto& k = *static_cast<const KeyType*>(key);
        return &map_[k];
    }

    void* search_metadata(const void* key) override {
        static MetaDataType v;
        return &v;
    }

    bool contains(const void* key) override {
        const auto& k = *static_cast<const KeyType*>(key);
        return map_.contains(k);
    }

    void scan(const void* min_key,
              std::function<bool(const void* key, void* meta, void* data, bool)> scan_processor) override {
        // hash table does not support scan
        CHECK(0);
    }

    bool insert(const void* key, const void* value, bool is_placeholder = false) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);
        bool ok = map_.contains(k);
        DCHECK(ok == false);
        auto& row = map_[k];
        std::get<1>(row) = v;

        return true;
    }

    bool insert_lock_next_key(const void* key, const void* value,
                              std::function<bool(const void*, void*, void*)> next_key_processor,
                              bool is_placeholder = false) override {
        CHECK(0);
    }

    bool insert_and_process_adjacent_tuples(const void* key, const void* value,
                                            std::function<bool(const void* prev_key, void* prev_meta, void* prev_data,
                                                               const void* next_key, void* next_meta, void* next_data)>
                                                update_processor,
                                            bool is_placeholder = false) override {
        CHECK(0);
    }

    bool remove(const void* key) override { CHECK(0); }

    bool remove_and_process_adjacent_tuples(
        const void* key,
        std::function<bool(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            processor) override {
        CHECK(0);
    }

    void update(const void* key, const void* value, std::function<void(const void*, const void*)> on_update) override {
        const auto& k = *static_cast<const KeyType*>(key);
        const auto& v = *static_cast<const ValueType*>(value);
        auto& row = map_[k];
        if (dump_finished == false) {
            if (shadow_map_->contains(k) == false) { // Only store the first version
                auto& shadow_row = (*shadow_map_)[k];
                std::get<1>(shadow_row) = std::get<1>(row);
            }
        }
        on_update(key, &std::get<1>(row));
        std::get<1>(row) = v;
    }

    bool search_and_update_next_key_info(
        const void* key,
        std::function<void(const void* prev_key, void* prev_meta, void* prev_data, const void* cur_key, void* cur_meta,
                           void* cur_data, const void* next_key, void* next_meta, void* next_data)>
            update_processor) override {
        // no need to maintain next-key information for unordered tables
        return true;
    }

    void deserialize_value(const void* key, StringPiece stringPiece) override {
        std::size_t size = stringPiece.size();
        const auto& k = *static_cast<const KeyType*>(key);
        auto& row = map_[k];
        auto& v = std::get<1>(row);
        if (dump_finished == false) {
            if (shadow_map_->contains(k) == false) {
                auto& shadow_row = (*shadow_map_)[k];
                std::get<1>(shadow_row) = std::get<1>(row);
            }
        }
        Decoder dec(stringPiece);
        dec >> v;

        DCHECK(size - dec.size() == ClassOf<ValueType>::size());
    }

    void serialize_value(Encoder& enc, const void* value) override {
        std::size_t size = enc.size();
        const auto& v = *static_cast<const ValueType*>(value);
        enc << v;

        DCHECK(enc.size() - size == ClassOf<ValueType>::size());
    }

    std::size_t key_size() const override { return sizeof(KeyType); }

    std::size_t value_size() const override { return sizeof(ValueType); }

    std::size_t field_size() const override { return ClassOf<ValueType>::size(); }

    std::size_t tableID() const override { return tableID_; }

    std::size_t partitionID() const override { return partitionID_; }

    int tableType() const override { return HASHMAP; }

    virtual void turn_on_cow() override {
        CHECK(cow == false);
        CHECK(shadow_map_ == nullptr);
        shadow_map_ = new HashMap<N, KeyType, std::tuple<MetaDataType, ValueType>>;
        dump_finished.store(false);
        cow.store(true);
    }

    virtual void dump_copy(std::function<void(const void*, const void*)> dump_processor,
                           std::function<void()> dump_unlock) override {
        CHECK(cow == true);
        CHECK(dump_finished == false);
        CHECK(shadow_map_ != nullptr);
        auto processor = [&](const KeyType& key, const std::tuple<MetaDataType, ValueType>& row) {
            const auto& v = std::get<1>(row);
            dump_processor((const void*)&key, (const void*)&v);
        };
        map_.iterate(processor, dump_unlock);
        shadow_map_->iterate(processor, dump_unlock);
        dump_finished = true;
        auto clear_COW_status_bits_processor = [&](const KeyType& key, std::tuple<MetaDataType, ValueType>& row) {
            auto& meta = std::get<0>(row);
            meta = 0;
        };
        map_.iterate_non_const(clear_COW_status_bits_processor, []() {});
    }

    virtual bool cow_dump_finished() override { return dump_finished; }

    virtual std::function<void()> turn_off_cow() override {
        CHECK(cow == true);
        auto shadow_map_ptr = shadow_map_;
        auto cleanup_work = [shadow_map_ptr]() { delete shadow_map_ptr; };
        shadow_map_ = nullptr;
        cow.store(false);
        return cleanup_work;
    }

  private:
    HashMap<N, KeyType, std::tuple<MetaDataType, ValueType>> map_;
    HashMap<N, KeyType, std::tuple<MetaDataType, ValueType>>* shadow_map_ = nullptr;
    std::size_t tableID_;
    std::size_t partitionID_;
    std::atomic<bool> dump_finished{true};
    std::atomic<bool> cow{false};
};
} // namespace star
