#pragma once

#include "protocol/Gradus/GradusHotSet.h"

#include <cstdint>
#include <glog/logging.h>

namespace star {

class GradusHotWaitDie2PLCold2PLHotMetadata;
using GradusHotWaitDie2PLCold2PLHotEntry = GradusHotEntry<GradusHotWaitDie2PLCold2PLHotMetadata>;

class GradusHotWaitDie2PLCold2PLRWKey {
  public:
    void set_local_index_read_bit() {
        clear_local_index_read_bit();
        bitvec |= LOCAL_INDEX_READ_BIT_MASK << LOCAL_INDEX_READ_BIT_OFFSET;
    }

    void clear_local_index_read_bit() { bitvec &= ~(LOCAL_INDEX_READ_BIT_MASK << LOCAL_INDEX_READ_BIT_OFFSET); }

    uint64_t get_local_index_read_bit() const {
        return (bitvec >> LOCAL_INDEX_READ_BIT_OFFSET) & LOCAL_INDEX_READ_BIT_MASK;
    }

    // read request bit

    void set_read_request_bit() {
        clear_read_request_bit();
        bitvec |= READ_REQUEST_BIT_MASK << READ_REQUEST_BIT_OFFSET;
    }

    void clear_read_request_bit() { bitvec &= ~(READ_REQUEST_BIT_MASK << READ_REQUEST_BIT_OFFSET); }

    uint64_t get_read_request_bit() const { return (bitvec >> READ_REQUEST_BIT_OFFSET) & READ_REQUEST_BIT_MASK; }

    // write request bit

    void set_write_request_bit() {
        clear_write_request_bit();
        bitvec |= WRITE_REQUEST_BIT_MASK << WRITE_REQUEST_BIT_OFFSET;
    }

    void clear_write_request_bit() { bitvec &= ~(WRITE_REQUEST_BIT_MASK << WRITE_REQUEST_BIT_OFFSET); }

    uint64_t get_write_request_bit() const { return (bitvec >> WRITE_REQUEST_BIT_OFFSET) & WRITE_REQUEST_BIT_MASK; }

    // write lock bit
    void set_write_lock_bit() {
        clear_write_lock_bit();
        bitvec |= WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET;
    }

    void clear_write_lock_bit() { bitvec &= ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET); }

    bool get_write_lock_bit() const { return (bitvec >> WRITE_LOCK_BIT_OFFSET) & WRITE_LOCK_BIT_MASK; }

    // read lock bit
    void set_read_lock_bit() {
        clear_read_lock_bit();
        bitvec |= READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET;
    }

    void clear_read_lock_bit() { bitvec &= ~(READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET); }

    bool get_read_lock_bit() const { return (bitvec >> READ_LOCK_BIT_OFFSET) & READ_LOCK_BIT_MASK; }

    // delete request bit
    void set_delete_request_bit() {
        clear_delete_request_bit();
        bitvec |= DELETE_REQUEST_BIT_MASK << DELETE_REQUEST_BIT_OFFSET;
    }

    void clear_delete_request_bit() { bitvec &= ~(DELETE_REQUEST_BIT_MASK << DELETE_REQUEST_BIT_OFFSET); }

    bool get_delete_request_bit() const { return (bitvec >> DELETE_REQUEST_BIT_OFFSET) & DELETE_REQUEST_BIT_MASK; }

    // hotset sample candidate bit
    void set_hotset_sample_bit() {
        clear_hotset_sample_bit();
        bitvec |= HOTSET_SAMPLE_BIT_MASK << HOTSET_SAMPLE_BIT_OFFSET;
    }

    void clear_hotset_sample_bit() { bitvec &= ~(HOTSET_SAMPLE_BIT_MASK << HOTSET_SAMPLE_BIT_OFFSET); }

    bool get_hotset_sample_bit() const { return (bitvec >> HOTSET_SAMPLE_BIT_OFFSET) & HOTSET_SAMPLE_BIT_MASK; }

    // table id

    void set_table_id(uint64_t table_id) {
        DCHECK(table_id < (1 << 5));
        clear_table_id();
        bitvec |= table_id << TABLE_ID_OFFSET;
    }

    void clear_table_id() { bitvec &= ~(TABLE_ID_MASK << TABLE_ID_OFFSET); }

    uint64_t get_table_id() const { return (bitvec >> TABLE_ID_OFFSET) & TABLE_ID_MASK; }
    // partition id

    void set_partition_id(uint64_t partition_id) {
        DCHECK(partition_id < (1ULL << 32));
        clear_partition_id();
        bitvec |= partition_id << PARTITION_ID_OFFSET;
    }

    void clear_partition_id() { bitvec &= ~(PARTITION_ID_MASK << PARTITION_ID_OFFSET); }

    uint64_t get_partition_id() const { return (bitvec >> PARTITION_ID_OFFSET) & PARTITION_ID_MASK; }

    // key
    void set_key(const void* key) { this->key = key; }

    const void* get_key() const { return key; }

    // value
    void set_value(void* value) { this->value = value; }

    void* get_value() const { return value; }

    void set_undo_value(void* undo_value) { this->undo_value = undo_value; }

    void* get_undo_value() const { return undo_value; }

    void set_value_slot(void** value_slot) { this->value_slot = value_slot; }

    void** get_value_slot() const { return value_slot; }

    void bind_value(void* value) {
        this->value = value;
        if (value_slot != nullptr) {
            *value_slot = value;
        }
    }

    void set_meta(void* meta) { this->meta = meta; }

    void* get_meta() const { return meta; }

    uint64_t get_tid() const { return tid; }

    void set_tid(uint64_t tid) { this->tid = tid; }

    void set_hot_entry(GradusHotWaitDie2PLCold2PLHotEntry* entry) { this->hot_entry = entry; }

    GradusHotWaitDie2PLCold2PLHotEntry* get_hot_entry() const { return hot_entry; }

    bool is_hotset_key() const { return hot_entry != nullptr; }

    int get_read_set_pos() { return read_set_pos; }

    void set_read_set_pos(int32_t pos) { this->read_set_pos = pos; }
    uint8_t increment_ownership_retry_count() { if (ownership_retry_count < UINT8_MAX) ownership_retry_count++; return ownership_retry_count; }

    // scan
    const void* get_scan_min_key() const { return this->min_key; }

    const void* get_scan_max_key() const { return this->max_key; }

    uint64_t get_scan_limit() const { return this->limit; }

    void* get_scan_res_vec() const { return this->scan_results; }

    void set_scan_args(const void* min_key, const void* max_key, uint64_t limit, void* results) {
        CHECK(min_key != nullptr && max_key != nullptr && results != nullptr);
        this->min_key = min_key;
        this->max_key = max_key;
        this->limit = limit;
        this->scan_results = results;
    }

    // processed or not
    bool get_processed() const { return this->processed; }

    void set_processed() { this->processed = true; }

    bool get_materialized() const { return this->materialized; }

    void set_materialized() { this->materialized = true; }

    void clear_materialized() { this->materialized = false; }

  private:
    /*
     * A bitvec is a 64-bit word.
     *
     * [ table id (5) ] | partition id (32) | unused bit (13) | read lock bit (1) | hotset sample bit (1) |
     * delete request bit (1) | write lock bit(1) | write request bit (1) | read request bit (1) |
     * local index read (1)  ]
     *
     * hotset sample bit is set when this key access sends a message and should be sampled.
     * write lock bit is set when a write lock is acquired.
     * read request bit is set when the read response is received.
     * local index read  is set when the read is from a local read only index.
     *
     */
    uint64_t bitvec = 0;

    const void* key = nullptr;
    void* value = nullptr;
    void* undo_value = nullptr;
    void** value_slot = nullptr;
    void* meta = nullptr;
    uint64_t tid = 0;
    GradusHotWaitDie2PLCold2PLHotEntry* hot_entry = nullptr;

    int32_t read_set_pos = -1;
    uint8_t ownership_retry_count = 0;

    // for range scan
    const void* min_key = nullptr;
    const void* max_key = nullptr;
    uint64_t limit = 0;
    void* scan_results = nullptr;

    bool processed = false;
    bool materialized = false;

    static constexpr uint64_t TABLE_ID_MASK = 0x1f;
    static constexpr uint64_t TABLE_ID_OFFSET = 51;

    static constexpr uint64_t PARTITION_ID_MASK = 0xffffffff;
    static constexpr uint64_t PARTITION_ID_OFFSET = 19;

    static constexpr uint64_t DELETE_REQUEST_BIT_MASK = 0x1;
    static constexpr uint64_t DELETE_REQUEST_BIT_OFFSET = 4;

    static constexpr uint64_t HOTSET_SAMPLE_BIT_MASK = 0x1;
    static constexpr uint64_t HOTSET_SAMPLE_BIT_OFFSET = 5;

    static constexpr uint64_t READ_LOCK_BIT_MASK = 0x1;
    static constexpr uint64_t READ_LOCK_BIT_OFFSET = 6;

    static constexpr uint64_t WRITE_LOCK_BIT_MASK = 0x1;
    static constexpr uint64_t WRITE_LOCK_BIT_OFFSET = 3;

    static constexpr uint64_t WRITE_REQUEST_BIT_MASK = 0x1;
    static constexpr uint64_t WRITE_REQUEST_BIT_OFFSET = 2;

    static constexpr uint64_t READ_REQUEST_BIT_MASK = 0x1;
    static constexpr uint64_t READ_REQUEST_BIT_OFFSET = 1;

    static constexpr uint64_t LOCAL_INDEX_READ_BIT_MASK = 0x1;
    static constexpr uint64_t LOCAL_INDEX_READ_BIT_OFFSET = 0;
};
} // namespace star
