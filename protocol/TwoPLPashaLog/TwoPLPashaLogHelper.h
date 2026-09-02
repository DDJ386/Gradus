//
// Created by Yi Lu on 9/11/18.
//

#pragma once

#include <atomic>
#include <list>
#include <memory>
#include <tuple>
#include <mutex>
#include <string>
#include "common/parallel_hashmap/phmap.h"

#include "common/CCHashTable.h"
#include "common/CCSet.h"
#include "common/CXLMemory.h"
#include "common/CXL_EBR.h"
#include "core/CXLTable.h"
#include "core/Context.h"
#include "core/Table.h"
#include "glog/logging.h"
#include "protocol/TwoPLPasha/TwoPLPashaMetadata.h"
#include "protocol/TwoPLPashaLog/TwoPLPashaLogSharedLog.h"

#include "protocol/Pasha/MigrationManager.h"
#include "protocol/Pasha/SCCManager.h"

#include <boost/interprocess/offset_ptr.hpp>

namespace star {

class TwoPLPashaLogHelper {
  public:
    using MetaDataType = std::atomic<uint64_t>;

    TwoPLPashaLogHelper(std::size_t coordinator_id,
                     Context context,
                     std::vector<std::vector<CXLTableBase*>>& cxl_tbl_vecs)
        : coordinator_id(coordinator_id), context(context), cxl_tbl_vecs(cxl_tbl_vecs) {}

    void set_shared_log(TwoPLPashaLogSharedLog* log) { shared_log = log; }

    void replay_shared_log() {
        if (shared_log == nullptr)
            return;
        std::lock_guard<std::mutex> guard(local_index_mutex);
        replay_two_pl_pasha_log(shared_log, log_cursor, [this](const TwoPLPashaLogEntry& entry) {
            if (entry.table_id >= cxl_tbl_vecs.size() || entry.partition_id >= cxl_tbl_vecs[entry.table_id].size())
                return;
            void* metadata = entry.metadata_offset == 0 ? nullptr : cxl_offset_to_pointer(entry.metadata_offset);
            const auto* payload = reinterpret_cast<const char*>(cxl_offset_to_pointer(entry.payload_offset));
            LocalKey local_key{entry.table_id, entry.partition_id,
                               std::string(payload, entry.key_size)};
            key_sizes[entry.table_id] = entry.key_size;
            if (entry.operation == static_cast<uint8_t>(TwoPLPashaLogEntry::Operation::Insert))
                local_index[std::move(local_key)] = metadata;
            else
                local_index.erase(local_key);
        });
    }

    void* get_read_source(const std::tuple<void*, void*>& row) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        auto* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        lmeta->lock();
        void* source = std::get<1>(row);
        if (lmeta->is_migrated) {
            auto* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            source = smeta->get_scc_data()->data.get();
        }
        lmeta->unlock();
        return source;
    }

    uint64_t read(const std::tuple<void*, void*>& row,
                  void* dest,
                  std::size_t size) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t tid_ = 0;

        lmeta->lock();
        DCHECK(lmeta->is_valid == true);
        if (lmeta->is_migrated == false) {
            void* src = std::get<1>(row);
            if (dest != nullptr) std::memcpy(dest, src, size);
            tid_ = lmeta->tid;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            void* src = scc_data->data.get();
            smeta->lock();
            scc_manager->prepare_read(
                nullptr, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);
            DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == true);
            if (dest != nullptr) scc_manager->do_read(nullptr, coordinator_id, dest, src, size);
            tid_ = scc_data->tid;
            smeta->unlock();
        }
        lmeta->unlock();

        return remove_lock_bit(tid_);
    }

    uint64_t remote_read(char* row, void* dest, std::size_t size) {
        // unused
        CHECK(0);
    }

    void
    update(const std::tuple<void*, void*>& row, const void* value, std::size_t value_size) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());

        lmeta->lock();
        DCHECK(lmeta->is_valid == true);
        if (lmeta->is_migrated == false) {
            void* data_ptr = std::get<1>(row);
            if (data_ptr != value) std::memcpy(data_ptr, value, value_size);
            lmeta->is_data_modified_since_moved_out = true;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
            void* data_ptr = scc_data->data.get();

            smeta->lock();
            DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == true);
            if (data_ptr != value) scc_manager->do_write(nullptr, coordinator_id, data_ptr, value, value_size);
            smeta->set_is_data_modified_since_moved_in();
            smeta->unlock();
        }
        lmeta->unlock();
    }

    void publish_inserted_row(const std::tuple<void*, void*>& row,
                              const void* value,
                              std::size_t value_size) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            DCHECK(lmeta->is_valid == false);
            std::memcpy(std::get<1>(row), value, value_size);
            lmeta->is_data_modified_since_moved_out = true;
            lmeta->is_valid = true;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();
            DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false);
            scc_manager->do_write(nullptr, coordinator_id, scc_data->data.get(), value, value_size);
            smeta->set_is_data_modified_since_moved_in();
            scc_data->set_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
            smeta->unlock();
        }
        lmeta->unlock();
    }

    void remote_update(char* row, const void* value, std::size_t value_size) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        void* data_ptr = scc_data->data.get();

        smeta->lock();
        DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == true);
        if (data_ptr != value) scc_manager->do_write(nullptr, coordinator_id, data_ptr, value, value_size);
        smeta->set_is_data_modified_since_moved_in();
        smeta->unlock();
    }

    /**
     * [write lock bit (1) |  read lock bit (9) -- 512 - 1 locks | seq id  (54)
     * ]
     *
     */

    static bool is_read_locked(uint64_t value) {
        return value & (READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET);
    }

    static bool is_write_locked(uint64_t value) {
        return value & (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
    }

    static uint64_t read_lock_num(uint64_t value) {
        return (value >> READ_LOCK_BIT_OFFSET) & READ_LOCK_BIT_MASK;
    }

    void set_read_lock_num(uint64_t& value, uint64_t reader_count) {
        value &= ~(READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET);
        value += (reader_count << READ_LOCK_BIT_OFFSET);
    }

    static uint64_t read_lock_max() { return READ_LOCK_BIT_MASK; }

    void set_write_lock_bit(uint64_t& value) {
        value |= (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
    }

    void clear_write_lock_bit(uint64_t& value) {
        value &= ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
    }

    uint64_t read_lock(MetaDataType& meta, void* data_ptr, uint64_t size, bool& success) {
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            if (lmeta->is_valid == false) {
                success = false;
                goto out_unlock_lmeta;
            }

            old_value = lmeta->tid;
            tid = remove_lock_bit(old_value);

            // can we get the lock?
            if (is_write_locked(old_value) || read_lock_num(old_value) == read_lock_max()) {
                success = false;
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            new_value = old_value + (1ull << READ_LOCK_BIT_OFFSET);
            lmeta->tid = new_value;
            success = true;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();

            // SCC prepare read
            scc_manager->prepare_read(
                smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

            if (smeta->is_data_modified_since_moved_in() == true) {
                if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = scc_data->tid;
                tid = remove_lock_bit(old_value);

                // we update our local cache
                lmeta->is_valid = scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                lmeta->tid = scc_data->tid;
                scc_manager->do_read(nullptr, coordinator_id, data_ptr, scc_data->data.get(), size);

                // unset the flag
                smeta->clear_is_data_modified_since_moved_in();
            } else {
                if (lmeta->is_valid == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = lmeta->tid;
                tid = remove_lock_bit(old_value);
            }

            // can we get the lock?
            if (smeta->is_write_locked()
                || smeta->get_reader_count() == smeta->get_reader_count_max()) {
                success = false;
                smeta->unlock();
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            smeta->increase_reader_count();
            success = true;

            smeta->unlock();
        }

    out_unlock_lmeta:
        lmeta->unlock();
        return tid;
    }

    uint64_t take_read_lock_and_read(const std::tuple<void*, void*>& row,
                                     void* dest,
                                     std::size_t size,
                                     bool& success) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            void* src = std::get<1>(row);

            if (lmeta->is_valid == false) {
                success = false;
                goto out_unlock_lmeta;
            }

            old_value = lmeta->tid;
            tid = remove_lock_bit(old_value);

            // can we get the lock?
            if (is_write_locked(old_value) || read_lock_num(old_value) == read_lock_max()) {
                success = false;
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            new_value = old_value + (1ull << READ_LOCK_BIT_OFFSET);
            lmeta->tid = new_value;
            success = true;

            // read the data
            if (dest != nullptr) std::memcpy(dest, src, size);
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
            void* src = nullptr;

            smeta->lock();

            // SCC prepare read
            scc_manager->prepare_read(
                smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

            if (smeta->is_data_modified_since_moved_in() == true) {
                if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = scc_data->tid;
                tid = remove_lock_bit(old_value);

                // we update our local cache
                lmeta->is_valid = scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                lmeta->tid = scc_data->tid;
                scc_manager->do_read(
                    nullptr, coordinator_id, std::get<1>(row), scc_data->data.get(), size);

                // unset the flag
                smeta->clear_is_data_modified_since_moved_in();

                src = std::get<1>(row);
            } else {
                if (lmeta->is_valid == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = lmeta->tid;
                tid = remove_lock_bit(old_value);

                src = std::get<1>(row);
            }

            // can we get the lock?
            if (smeta->is_write_locked()
                || smeta->get_reader_count() == smeta->get_reader_count_max()) {
                success = false;
                smeta->unlock();
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            smeta->increase_reader_count();
            success = true;

            // read the data from the local copy
            if (dest != nullptr) memcpy(dest, src, size);

            smeta->unlock();
        }

    out_unlock_lmeta:
        lmeta->unlock();
        return tid;
    }

    uint64_t remote_take_read_lock_and_read(
        char* row, void* dest, std::size_t size, bool inc_ref_cnt, bool& success) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        void* src = scc_data->data.get();
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        smeta->lock();

        // SCC prepare read
        scc_manager->prepare_read(
            smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

        if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
            success = false;
            smeta->unlock();
            return remove_lock_bit(old_value);
        }

        old_value = scc_data->tid;
        tid = remove_lock_bit(old_value);

        // can we get the lock?
        if (smeta->is_write_locked()
            || smeta->get_reader_count() == smeta->get_reader_count_max()) {
            success = false;
            smeta->unlock();
            return tid;
        }

        // OK, we can get the lock
        smeta->increase_reader_count();
        success = true;

        // read the data
        if (dest != nullptr) scc_manager->do_read(nullptr, coordinator_id, dest, src, size);

        // increase reference counting only if we get the lock
        if (inc_ref_cnt == true) {
            scc_data->ref_cnt++;
        }

        smeta->unlock();

        return tid;
    }

    uint64_t remote_read_lock_and_inc_ref_cnt(char* row, uint64_t size, bool& success) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        smeta->lock();

        // SCC prepare read
        scc_manager->prepare_read(
            smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

        if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
            success = false;
            smeta->unlock();
            return remove_lock_bit(old_value);
        }

        old_value = scc_data->tid;
        tid = remove_lock_bit(old_value);

        // can we get the lock?
        if (smeta->is_write_locked()
            || smeta->get_reader_count() == smeta->get_reader_count_max()) {
            success = false;
            smeta->unlock();
            return tid;
        }

        // OK, we can get the lock
        smeta->increase_reader_count();
        success = true;

        // increase reference counting only if we get the lock
        scc_data->ref_cnt++;

        smeta->unlock();

        return tid;
    }

    uint64_t write_lock(MetaDataType& meta, void* data_ptr, uint64_t size, bool& success) {
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            if (lmeta->is_valid == false) {
                success = false;
                goto out_unlock_lmeta;
            }

            old_value = lmeta->tid;
            tid = remove_lock_bit(old_value);

            // can we get the lock?
            if (is_read_locked(old_value) || is_write_locked(old_value)) {
                success = false;
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            new_value = old_value + (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
            lmeta->tid = new_value;
            success = true;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();

            // SCC prepare read
            scc_manager->prepare_read(
                smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

            if (smeta->is_data_modified_since_moved_in() == true) {
                if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = scc_data->tid;
                tid = remove_lock_bit(old_value);

                // we update our local cache
                lmeta->is_valid = scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                lmeta->tid = scc_data->tid;
                scc_manager->do_read(nullptr, coordinator_id, data_ptr, scc_data->data.get(), size);

                // unset the flag
                smeta->clear_is_data_modified_since_moved_in();
            } else {
                if (lmeta->is_valid == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = lmeta->tid;
                tid = remove_lock_bit(old_value);
            }

            // can we get the lock?
            if (smeta->get_reader_count() > 0 || smeta->is_write_locked()) {
                success = false;
                smeta->unlock();
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            smeta->set_write_locked();
            success = true;

            smeta->unlock();
        }

    out_unlock_lmeta:
        lmeta->unlock();
        return tid;
    }

    uint64_t take_write_lock_and_read(const std::tuple<void*, void*>& row,
                                      void* dest,
                                      std::size_t size,
                                      bool& success) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            void* src = std::get<1>(row);

            if (lmeta->is_valid == false) {
                success = false;
                goto out_unlock_lmeta;
            }

            old_value = lmeta->tid;
            tid = remove_lock_bit(old_value);

            // can we get the lock?
            if (is_read_locked(old_value) || is_write_locked(old_value)) {
                success = false;
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            new_value = old_value + (WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
            lmeta->tid = new_value;
            success = true;

            // read the data
            if (dest != nullptr) std::memcpy(dest, src, size);
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
            void* src = nullptr;

            smeta->lock();

            // SCC prepare read
            scc_manager->prepare_read(
                smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

            if (smeta->is_data_modified_since_moved_in() == true) {
                if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = scc_data->tid;
                tid = remove_lock_bit(old_value);

                // we update our local cache
                lmeta->is_valid = scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                lmeta->tid = scc_data->tid;
                scc_manager->do_read(
                    nullptr, coordinator_id, std::get<1>(row), scc_data->data.get(), size);

                // unset the flag
                smeta->clear_is_data_modified_since_moved_in();

                src = std::get<1>(row);
            } else {
                if (lmeta->is_valid == false) {
                    smeta->unlock();
                    success = false;
                    goto out_unlock_lmeta;
                }

                old_value = lmeta->tid;
                tid = remove_lock_bit(old_value);

                src = std::get<1>(row);
            }

            // can we get the lock?
            if (smeta->get_reader_count() > 0 || smeta->is_write_locked()) {
                success = false;
                smeta->unlock();
                goto out_unlock_lmeta;
            }

            // OK, we can get the lock
            smeta->set_write_locked();
            success = true;

            // read the data from the local copy
            if (dest != nullptr) memcpy(dest, src, size);

            smeta->unlock();
        }

    out_unlock_lmeta:
        lmeta->unlock();
        return tid;
    }

    uint64_t remote_take_write_lock_and_read(
        char* row, void* dest, std::size_t size, bool inc_ref_cnt, bool& success) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        void* src = scc_data->data.get();
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        smeta->lock();

        // SCC prepare read
        scc_manager->prepare_read(
            smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

        if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
            success = false;
            smeta->unlock();
            return remove_lock_bit(old_value);
        }

        old_value = scc_data->tid;
        tid = remove_lock_bit(old_value);

        // can we get the lock?
        if (smeta->get_reader_count() > 0 || smeta->is_write_locked()) {
            success = false;
            smeta->unlock();
            return tid;
        }

        // OK, we can get the lock
        smeta->set_write_locked();
        success = true;

        // read the data
        if (dest != nullptr) scc_manager->do_read(nullptr, coordinator_id, dest, src, size);

        // increase reference counting only if we get the lock
        if (inc_ref_cnt == true) {
            scc_data->ref_cnt++;
        }

        smeta->unlock();

        return tid;
    }

    uint64_t remote_write_lock_and_inc_ref_cnt(char* row, uint64_t size, bool& success) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        uint64_t old_value = 0, new_value = 0;
        uint64_t tid = 0;

        smeta->lock();

        // SCC prepare read
        scc_manager->prepare_read(
            smeta, coordinator_id, scc_data, sizeof(TwoPLPashaSharedDataSCC) + size);

        if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == false) {
            success = false;
            smeta->unlock();
            return tid;
        }

        old_value = scc_data->tid;
        tid = remove_lock_bit(old_value);

        // can we get the lock?
        if (smeta->get_reader_count() > 0 || smeta->is_write_locked()) {
            success = false;
            smeta->unlock();
            return tid;
        }

        // OK, we can get the lock
        smeta->set_write_locked();
        success = true;

        // increase reference counting only if we get the lock
        scc_data->ref_cnt++;

        smeta->unlock();

        return tid;
    }

    static void read_lock_release(MetaDataType& meta) {
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0, new_value = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            DCHECK(lmeta->is_valid == true);
            old_value = lmeta->tid;
            DCHECK(is_read_locked(old_value));
            DCHECK(!is_write_locked(old_value));
            new_value = old_value - (1ull << READ_LOCK_BIT_OFFSET);
            lmeta->tid = new_value;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);

            smeta->lock();
            DCHECK(smeta->get_reader_count() > 0);
            DCHECK(smeta->is_write_locked() == false);
            smeta->decrease_reader_count();
            smeta->unlock();
        }
        lmeta->unlock();
    }

    static void remote_read_lock_release(char* row) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        uint64_t old_value = 0, new_value = 0;

        smeta->lock();
        DCHECK(smeta->get_reader_count() > 0);
        DCHECK(smeta->is_write_locked() == false);
        smeta->decrease_reader_count();

        smeta->unlock();
    }

    static void write_lock_release(MetaDataType& meta) {
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0, new_value = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            DCHECK(lmeta->is_valid == true);
            old_value = lmeta->tid;
            DCHECK(!is_read_locked(old_value));
            DCHECK(is_write_locked(old_value));
            new_value = old_value - (1ull << WRITE_LOCK_BIT_OFFSET);
            lmeta->tid = new_value;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);

            smeta->lock();
            DCHECK(smeta->get_reader_count() == 0);
            DCHECK(smeta->is_write_locked() == true);
            smeta->clear_write_locked();
            smeta->unlock();
        }
        lmeta->unlock();
    }

    static void remote_write_lock_release(char* row) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        uint64_t old_value = 0, new_value = 0;

        smeta->lock();
        DCHECK(smeta->get_reader_count() == 0);
        DCHECK(smeta->is_write_locked() == true);
        smeta->clear_write_locked();
        smeta->unlock();
    }

    void write_lock_release(MetaDataType& meta, uint64_t size, uint64_t new_value) {
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        uint64_t old_value = 0;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            DCHECK(lmeta->is_valid == true);
            old_value = lmeta->tid;
            DCHECK(!is_read_locked(old_value));
            DCHECK(is_write_locked(old_value));
            DCHECK(!is_read_locked(new_value));
            DCHECK(!is_write_locked(new_value));
            lmeta->tid = new_value;
        } else {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();
            DCHECK(smeta->get_reader_count() == 0);
            DCHECK(smeta->is_write_locked() == true);
            smeta->clear_write_locked();

            scc_data->tid = new_value;

            scc_manager->finish_write(
                smeta, coordinator_id, scc_data, sizeof(TwoPLPashaMetadataShared) + size);
            smeta->unlock();
        }
        lmeta->unlock();
    }

    void remote_write_lock_release(char* row, uint64_t size, uint64_t new_value) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();
        uint64_t old_value = 0;

        smeta->lock();
        DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == true);

        old_value = scc_data->tid;
        DCHECK(smeta->get_reader_count() == 0);
        DCHECK(smeta->is_write_locked() == true);
        smeta->clear_write_locked();

        scc_data->tid = new_value;

        scc_manager->finish_write(
            smeta, coordinator_id, scc_data, sizeof(TwoPLPashaMetadataShared) + size);
        smeta->unlock();
    }

    static void modify_tuple_valid_bit(MetaDataType& meta, bool is_valid) {
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());

        lmeta->lock();
        if (lmeta->is_migrated == true) {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();
            DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == !is_valid);
            if (is_valid == true) {
                scc_data->set_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
            } else {
                scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
            }
            smeta->unlock();
        } else {
            DCHECK(lmeta->is_valid == !is_valid);
            lmeta->is_valid = is_valid;
        }
        lmeta->unlock();
    }

    static void remote_modify_tuple_valid_bit(char* row, bool is_valid) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

        smeta->lock();
        DCHECK(scc_data->ref_cnt > 0);
        DCHECK(scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == !is_valid);
        if (is_valid == true) {
            scc_data->set_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
        } else {
            scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
        }
        smeta->unlock();
    }

    static uint64_t remove_lock_bit(uint64_t value) {
        return value & ~(LOCK_BIT_MASK << LOCK_BIT_OFFSET);
    }

    static uint64_t remove_read_lock_bit(uint64_t value) {
        return value & ~(READ_LOCK_BIT_MASK << READ_LOCK_BIT_OFFSET);
    }

    static uint64_t remove_write_lock_bit(uint64_t value) {
        return value & ~(WRITE_LOCK_BIT_MASK << WRITE_LOCK_BIT_OFFSET);
    }

    void commit_pasha_metadata_init() { init_finished.store(1, std::memory_order_release); }

    void wait_for_pasha_metadata_init() {
        while (init_finished.load(std::memory_order_acquire) == 0)
            ;
    }

    CXLTableBase* get_cxl_table(std::size_t table_id, std::size_t partition_id) {
        replay_shared_log();
        return cxl_tbl_vecs[table_id][partition_id];
    }

    // used for modelling the overhead of always go through the CXL indexes for
    // local search
    void model_cxl_search_overhead(const std::tuple<void*, void*>& row,
                                   std::size_t table_id,
                                   std::size_t partition_id,
                                   const void* key) {
        replay_shared_log();
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());

        lmeta->lock();
        if (lmeta->is_migrated == true) {
            // the tuple is migrated, so we should search through the CXL index
            LocalKey local_key{table_id, partition_id,
                               std::string(reinterpret_cast<const char*>(key), sizeof(uint64_t))};
            std::lock_guard<std::mutex> guard(local_index_mutex);
            auto it = local_index.find(local_key);
            char* migrated_row = it == local_index.end() ? nullptr : reinterpret_cast<char*>(it->second);
            DCHECK(migrated_row != nullptr);
        }
        lmeta->unlock();
    }

    // used for remote point queries
    char* get_migrated_row(std::size_t table_id,
                           std::size_t partition_id,
                           const void* key,
                           bool inc_ref_cnt) {
        replay_shared_log();
        // Pasha key types in the supported workloads are fixed-width and at
        // most 256 bytes; the log replay records the exact width.  Lookups
        // use the common 8-byte key representation used by the YCSB path.
        const std::size_t key_size = cxl_tbl_vecs[table_id][partition_id]->key_size();
        LocalKey local_key{table_id, partition_id, std::string(reinterpret_cast<const char*>(key), key_size)};
        auto local_it = local_index.find(local_key);
        char* migrated_row = local_it == local_index.end() ? nullptr : reinterpret_cast<char*>(local_it->second);
        // During the publication window a request may race the producer's
        // log append. Keep the operation live by consulting the immutable
        // shared metadata table once; subsequent accesses are served locally.
        if (migrated_row == nullptr) {
            auto* shared_table = cxl_tbl_vecs[table_id][partition_id];
            migrated_row = reinterpret_cast<char*>(shared_table->search(key));
        }
        void* migration_policy_meta = nullptr;

        if (migrated_row != nullptr) {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            smeta->lock();
            if (scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index) == true) {
                if (inc_ref_cnt == true) {
                    scc_data->ref_cnt++;
                    migration_policy_meta = &scc_data->migration_policy_meta;
                }
            } else {
                migrated_row = nullptr;
            }
            smeta->unlock();
        }

        if (migration_policy_meta != nullptr) {
            migration_manager->access_row(migration_policy_meta, partition_id);
        }

        return migrated_row;
    }

    // used for remote point queries
    void release_migrated_row(std::size_t table_id, std::size_t partition_id, const void* key) {
        replay_shared_log();
        const std::size_t key_size = cxl_tbl_vecs[table_id][partition_id]->key_size();
        LocalKey local_key{table_id, partition_id, std::string(reinterpret_cast<const char*>(key), key_size)};
        std::lock_guard<std::mutex> guard(local_index_mutex);
        auto it = local_index.find(local_key);
        char* migrated_row = it == local_index.end() ? nullptr : reinterpret_cast<char*>(it->second);
        DCHECK(migrated_row != nullptr);

        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(migrated_row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

        smeta->lock();
        DCHECK(scc_data->ref_cnt > 0);
        scc_data->ref_cnt--;
        smeta->unlock();
    }

    // used for remote scan
    static void decrease_reference_count_via_ptr(void* cxl_row) {
        TwoPLPashaMetadataShared* smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(cxl_row);
        TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

        smeta->lock();
        DCHECK(scc_data->ref_cnt > 0);
        scc_data->ref_cnt--;
        smeta->unlock();
    }

    // used for remote point queries
    bool remove_migrated_row(std::size_t table_id, std::size_t partition_id, const void* key) {
        replay_shared_log();
        const std::size_t key_size = cxl_tbl_vecs[table_id][partition_id]->key_size();
        LocalKey local_key{table_id, partition_id, std::string(reinterpret_cast<const char*>(key), key_size)};
        std::lock_guard<std::mutex> guard(local_index_mutex);
        return local_index.erase(local_key) != 0;
    }

    migration_result move_from_hashmap_to_shared_region(ITable* table,
                                                        const void* key,
                                                        const std::tuple<void*, void*>& row,
                                                        bool inc_ref_cnt,
                                                        void*& migration_policy_meta) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        void* local_data = std::get<1>(row);
        bool insert_ret = false;
        migration_result res = migration_result::FAIL_OOM;

        lmeta->lock();
        if (lmeta->is_migrated == false) {
            TwoPLPashaMetadataShared* smeta = CXLHWccAllocator<TwoPLPashaMetadataShared>::allocate(1).get();
            if (smeta == nullptr) {
                res = migration_result::FAIL_OOM;
                lmeta->unlock();
                return res;
            }

            TwoPLPashaSharedDataSCC* scc_data = nullptr;
            if (lmeta->scc_data == nullptr || context.enable_scc == false) {
                // there is no cached copy in CXL - allocate SCC data
                scc_data = reinterpret_cast<TwoPLPashaSharedDataSCC*>(
                    CXLSWccAllocator<char>::allocate(sizeof(TwoPLPashaSharedDataSCC)).get());
                if (scc_data == nullptr) {
                    res = migration_result::FAIL_OOM;
                    lmeta->unlock();
                    return res;
                }
                new (scc_data) TwoPLPashaSharedDataSCC();
                scc_data->data = static_cast<char*>(local_data);

                lmeta->scc_data = scc_data;
            } else {
                // we have a cached copy in CXL - reuse it
                scc_data = lmeta->scc_data;
            }
            new (smeta) TwoPLPashaMetadataShared(scc_data);

            // init migration policy metadata
            migration_manager->init_migration_policy_metadata(&scc_data->migration_policy_meta,
                                                              table,
                                                              key,
                                                              row,
                                                              sizeof(TwoPLPashaMetadataShared));
            migration_policy_meta = scc_data->migration_policy_meta;

            // init software cache-coherence metadata
            scc_manager->init_scc_metadata(smeta, coordinator_id);

            // take the CXL latch
            smeta->lock();

            // copy metadata
            if (lmeta->is_valid == true) {
                scc_data->set_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
            } else {
                scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
            }
            scc_data->tid = lmeta->tid;
            smeta->set_reader_count(read_lock_num(lmeta->tid));
            if (is_write_locked(lmeta->tid) == true) {
                smeta->set_write_locked();
            } else {
                smeta->clear_write_locked();
            }
            DCHECK(read_lock_num(lmeta->tid) == smeta->get_reader_count());
            DCHECK(is_write_locked(lmeta->tid) == smeta->is_write_locked());

            // The row value already resides in CXL; migration only publishes
            // the shared metadata and does not copy the value.
            lmeta->is_data_modified_since_moved_out =
                false; // optimization to reduce memcpy when moving data in
            smeta->clear_is_data_modified_since_moved_in(); // optimization to
                                                            // reduce memcpy when
                                                            // moving data out

            // increase the reference count for the requesting host
            if (inc_ref_cnt == true) {
                scc_data->ref_cnt++;
            }

            append_two_pl_pasha_log(shared_log, TwoPLPashaLogEntry::Operation::Insert,
                                    table->tableID(), table->partitionID(), key,
                                    static_cast<uint32_t>(table->key_size()), smeta);
            insert_ret = true;
            replay_shared_log();

            // mark the local row as migrated
            lmeta->migrated_row = reinterpret_cast<char*>(smeta);
            lmeta->is_migrated = true;

            scc_manager->finish_write(smeta,
                                      coordinator_id,
                                      scc_data,
                                      sizeof(TwoPLPashaSharedDataSCC) + table->value_size());

            // release the CXL latch
            smeta->unlock();

            // LOG(INFO) << "moved in a row with key " << key << " from table "
            // << table->tableID();

            res = migration_result::SUCCESS;
        } else {
            if (inc_ref_cnt == true) {
                // increase the reference count for the requesting host, even if
                // it is already migrated
                TwoPLPashaMetadataShared* smeta =
                    reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
                TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

                smeta->lock();
                scc_data->ref_cnt++;
                smeta->unlock();
            }
            res = migration_result::FAIL_ALREADY_IN_CXL;
        }
        lmeta->unlock();

        return res;
    }

    migration_result move_from_btree_to_shared_region(ITable* table,
                                                      const void* key,
                                                      const std::tuple<void*, void*>& row,
                                                      bool inc_ref_cnt,
                                                      void*& migration_policy_meta) {
        bool insert_ret = false;
        bool update_next_key_ret = false;
        migration_result res = migration_result::FAIL_OOM;

        auto move_in_processor = [&](const void* prev_key,
                                     void* prev_meta,
                                     void* prev_data,
                                     const void* cur_key,
                                     void* cur_meta,
                                     void* cur_data,
                                     const void* next_key,
                                     void* next_meta,
                                     void* next_data) {
            TwoPLPashaMetadataLocal *prev_lmeta = nullptr,*cur_lmeta = nullptr, *next_lmeta = nullptr;
            if (prev_meta != nullptr) {
                prev_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(prev_meta)->load());
            }
            if (cur_meta != nullptr) {
                cur_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(cur_meta)->load());
            }
            if (next_meta != nullptr) {
                next_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(next_meta)->load());
            }

            bool is_next_key_migrated = false, next_key_exist = false;
            bool is_prev_key_migrated = false, prev_key_exist = false;

            // check if the previous tuple is migrated
            // and update its next-key information
            if (prev_lmeta != nullptr) {
                prev_lmeta->lock();
                if (prev_lmeta->is_migrated == true) {
                    is_prev_key_migrated = true;
                }
                prev_lmeta->unlock();
                prev_key_exist = true;
            }

            // check if the next tuple is migrated
            // and update its prev-key information
            if (next_lmeta != nullptr) {
                next_lmeta->lock();
                if (next_lmeta->is_migrated == true) {
                    is_next_key_migrated = true;
                }
                next_lmeta->unlock();
                next_key_exist = true;
            }

            // check if the current tuple is migrated
            // if yes, do the migration and update the next-key information
            cur_lmeta->lock();
            if (cur_lmeta->is_migrated == false) {
                // allocate the CXL row
                TwoPLPashaMetadataShared* cur_smeta =
                    CXLHWccAllocator<TwoPLPashaMetadataShared>::allocate(1).get();
                if (cur_smeta == nullptr) {
                    res = migration_result::FAIL_OOM;
                    cur_lmeta->unlock();
                    return;
                }

                TwoPLPashaSharedDataSCC* cur_scc_data = nullptr;
                if (cur_lmeta->scc_data == nullptr || context.enable_scc == false) {
                    // there is no cached copy in CXL - allocate SCC data
                    cur_scc_data = reinterpret_cast<TwoPLPashaSharedDataSCC*>(
                        CXLSWccAllocator<char>::allocate(sizeof(TwoPLPashaSharedDataSCC)).get());
                    if (cur_scc_data == nullptr) {
                        res = migration_result::FAIL_OOM;
                        cur_lmeta->unlock();
                        return;
                    }
                    new (cur_scc_data) TwoPLPashaSharedDataSCC();
                    cur_lmeta->scc_data = cur_scc_data;
                } else {
                    // we have a cached copy in CXL - reuse it
                    cur_scc_data = cur_lmeta->scc_data;
                }
                cur_scc_data->data = static_cast<char*>(cur_data);
                new (cur_smeta) TwoPLPashaMetadataShared(cur_scc_data);

                // init migration policy metadata
                migration_manager->init_migration_policy_metadata(
                    &cur_scc_data->migration_policy_meta,
                    table,
                    key,
                    row,
                    sizeof(TwoPLPashaMetadataShared));
                migration_policy_meta = cur_scc_data->migration_policy_meta;

                // init software cache-coherence metadata
                scc_manager->init_scc_metadata(cur_smeta, coordinator_id);

                // take the CXL latch
                cur_smeta->lock();

                // copy metadata
                if (cur_lmeta->is_valid == true) {
                    cur_scc_data->set_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                } else {
                    cur_scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                }
                cur_scc_data->tid = cur_lmeta->tid;
                cur_smeta->set_reader_count(read_lock_num(cur_lmeta->tid));
                if (is_write_locked(cur_lmeta->tid) == true) {
                    cur_smeta->set_write_locked();
                } else {
                    cur_smeta->clear_write_locked();
                }
                DCHECK(read_lock_num(cur_lmeta->tid) == cur_smeta->get_reader_count());
                DCHECK(is_write_locked(cur_lmeta->tid) == cur_smeta->is_write_locked());

                // The row value already resides in CXL; migration does not
                // copy it between CXL allocations.
                cur_lmeta->is_data_modified_since_moved_out =
                    false; // optimization to reduce memcpy when moving data in
                cur_smeta->clear_is_data_modified_since_moved_in(); // optimization
                                                                    // to reduce
                                                                    // memcpy when
                                                                    // moving data
                                                                    // out

                // increase the reference count for the requesting host
                if (inc_ref_cnt == true) {
                    cur_scc_data->ref_cnt++;
                }

                // update the next-key information
                if (is_next_key_migrated == true) {
                    cur_smeta->set_next_key_real_bit();
                } else {
                    cur_smeta->clear_next_key_real_bit();
                }

                // update the prev-key information
                if (is_prev_key_migrated == true) {
                    cur_smeta->set_prev_key_real_bit();
                } else {
                    cur_smeta->clear_prev_key_real_bit();
                }

                append_two_pl_pasha_log(shared_log, TwoPLPashaLogEntry::Operation::Insert,
                                        table->tableID(), table->partitionID(), key,
                                        static_cast<uint32_t>(table->key_size()), cur_smeta);
                insert_ret = true;
                replay_shared_log();

                // mark the local row as migrated
                cur_lmeta->migrated_row = reinterpret_cast<char*>(cur_smeta);
                cur_lmeta->is_migrated = true;

                scc_manager->finish_write(cur_smeta,
                                          coordinator_id,
                                          cur_scc_data,
                                          sizeof(TwoPLPashaSharedDataSCC) + table->value_size());

                // release the CXL latch
                cur_smeta->unlock();

                // lazily update the next-key information for the previous key
                if (prev_lmeta != nullptr) {
                    prev_lmeta->lock();
                    if (prev_lmeta->is_migrated == true) {
                        auto prev_smeta =
                            reinterpret_cast<TwoPLPashaMetadataShared*>(prev_lmeta->migrated_row);

                        prev_smeta->lock();
                        prev_smeta->set_next_key_real_bit();
                        prev_smeta->unlock();
                    }
                    prev_lmeta->unlock();
                }

                // lazily update the next-key information for the previous key
                if (next_lmeta != nullptr) {
                    next_lmeta->lock();
                    if (next_lmeta->is_migrated == true) {
                        auto next_smeta =
                            reinterpret_cast<TwoPLPashaMetadataShared*>(next_lmeta->migrated_row);

                        next_smeta->lock();
                        next_smeta->set_prev_key_real_bit();
                        next_smeta->unlock();
                    }
                    next_lmeta->unlock();
                }

                res = migration_result::SUCCESS;
            } else {
                // lazily update the next-key information for the previous key
                if (prev_lmeta != nullptr) {
                    prev_lmeta->lock();
                    if (prev_lmeta->is_migrated == true) {
                        auto prev_smeta =
                            reinterpret_cast<TwoPLPashaMetadataShared*>(prev_lmeta->migrated_row);

                        prev_smeta->lock();
                        prev_smeta->set_next_key_real_bit();
                        prev_smeta->unlock();
                    }
                    prev_lmeta->unlock();
                }

                // lazily update the next-key information for the previous key
                if (next_lmeta != nullptr) {
                    next_lmeta->lock();
                    if (next_lmeta->is_migrated == true) {
                        auto next_smeta =
                            reinterpret_cast<TwoPLPashaMetadataShared*>(next_lmeta->migrated_row);

                        next_smeta->lock();
                        next_smeta->set_prev_key_real_bit();
                        next_smeta->unlock();
                    }
                    next_lmeta->unlock();
                }

                if (inc_ref_cnt == true) {
                    // increase the reference count for the requesting host,
                    // even if it is already migrated
                    TwoPLPashaMetadataShared* cur_smeta =
                        reinterpret_cast<TwoPLPashaMetadataShared*>(cur_lmeta->migrated_row);
                    auto cur_scc_data =
                        reinterpret_cast<TwoPLPashaSharedDataSCC*>(cur_smeta->get_scc_data());

                    cur_smeta->lock();
                    cur_scc_data->ref_cnt++;
                    cur_smeta->unlock();
                }
                res = migration_result::FAIL_ALREADY_IN_CXL;

                // the next-key information should already been updated
            }
            cur_lmeta->unlock();
        };

        // update next-key information
        update_next_key_ret = table->search_and_update_next_key_info(key, move_in_processor);
        DCHECK(update_next_key_ret == true);

        return res;
    }

    migration_result
    move_from_partition_to_shared_region(ITable* table,
                                         const void* key,
                                         const std::tuple<void*, void*>& row,
                                         bool inc_ref_cnt,
                                         void*& migration_policy_meta) {
        migration_result res = migration_result::FAIL_OOM;

        if (this->context.enable_phantom_detection == true) {
            if (table->tableType() == ITable::HASHMAP) {
                res = move_from_hashmap_to_shared_region(
                    table, key, row, inc_ref_cnt, migration_policy_meta);
            } else if (table->tableType() == ITable::BTREE) {
                res = move_from_btree_to_shared_region(
                    table, key, row, inc_ref_cnt, migration_policy_meta);
            } else {
                DCHECK(0);
            }
        } else {
            res = move_from_hashmap_to_shared_region(
                table, key, row, inc_ref_cnt, migration_policy_meta);
        }

        // statistics
        if (res == migration_result::SUCCESS) {
            // LOG(INFO) << "moved in a row with key " <<
            // table->get_plain_key(key) << " from table " << table->tableID();
            num_data_move_in.fetch_add(1);
        }

        return res;
    }

    bool move_from_hashmap_to_partition(ITable* table,
                                        const void* key,
                                        const std::tuple<void*, void*>& row) {
        MetaDataType& meta = *static_cast<MetaDataType*>(std::get<0>(row));
        TwoPLPashaMetadataLocal* lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(meta.load());
        void* local_data = std::get<1>(row);
        bool ret = false;

        lmeta->lock();
        if (lmeta->is_migrated == true) {
            TwoPLPashaMetadataShared* smeta =
                reinterpret_cast<TwoPLPashaMetadataShared*>(lmeta->migrated_row);
            TwoPLPashaSharedDataSCC* scc_data = smeta->get_scc_data();

            // take the CXL latch
            smeta->lock();

            // reference count > 0, cannot move out the tuple
            if (scc_data->ref_cnt > 0) {
                smeta->unlock();
                lmeta->unlock();
                return false;
            }

            scc_manager->prepare_read(smeta,
                                      coordinator_id,
                                      scc_data,
                                      sizeof(TwoPLPashaSharedDataSCC) + table->value_size());

            // copy metadata back
            lmeta->is_valid = scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
            lmeta->tid = scc_data->tid;
            set_read_lock_num(lmeta->tid, smeta->get_reader_count());
            if (smeta->is_write_locked() == true) {
                set_write_lock_bit(lmeta->tid);
            } else {
                clear_write_lock_bit(lmeta->tid);
            }
            DCHECK(read_lock_num(lmeta->tid) == smeta->get_reader_count());
            DCHECK(is_write_locked(lmeta->tid) == smeta->is_write_locked());

            // The local table row and the shared row reference the same CXL
            // value, so moving ownership out requires no value copy.
            lmeta->is_data_modified_since_moved_out = false;
            smeta->clear_is_data_modified_since_moved_in();

            // set the migrated row as invalid
            scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);

            append_two_pl_pasha_log(shared_log, TwoPLPashaLogEntry::Operation::Remove,
                                    table->tableID(), table->partitionID(), key,
                                    static_cast<uint32_t>(table->key_size()), nullptr);
            ret = true;
            replay_shared_log();

            // mark the local row as not migrated
            lmeta->migrated_row = nullptr;
            lmeta->is_migrated = false;

            // free the CXL row
            if (context.enable_scc == false) {
                context.global_ebr_meta->add_retired_object(
                    smeta->get_scc_data(), sizeof(TwoPLPashaSharedDataSCC), CXLCCType::SWcc);
                lmeta->scc_data = nullptr;
            }
            context.global_ebr_meta->add_retired_object(
                smeta, sizeof(TwoPLPashaMetadataShared), CXLCCType::HWcc);

            // release the CXL latch
            smeta->unlock();
        } else {
            DCHECK(0);
        }
        lmeta->unlock();

        return true;
    }

    bool move_from_btree_to_partition(ITable* table,
                                      const void* key,
                                      const std::tuple<void*, void*>& row) {
        bool move_out_success = false;
        bool ret = false;

        auto move_out_processor = [&](const void* prev_key,
                                      void* prev_meta,
                                      void* prev_data,
                                      const void* cur_key,
                                      void* cur_meta,
                                      void* cur_data,
                                      const void* next_key,
                                      void* next_meta,
                                      void* next_data) {
            TwoPLPashaMetadataLocal *prev_lmeta = nullptr,*cur_lmeta = nullptr, *next_lmeta = nullptr;
            if (prev_meta != nullptr) {
                prev_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(prev_meta)->load());
            }
            if (cur_meta != nullptr) {
                cur_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(cur_meta)->load());
            }
            if (next_meta != nullptr) {
                next_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(next_meta)->load());
            }

            bool is_cur_tuple_moved_out = false;

            // eagerly update the next-key information for the previous tuple
            if (prev_lmeta != nullptr) {
                prev_lmeta->lock();
                if (prev_lmeta->is_migrated == true) {
                    auto prev_smeta =
                        reinterpret_cast<TwoPLPashaMetadataShared*>(prev_lmeta->migrated_row);

                    prev_smeta->lock();
                    prev_smeta->clear_next_key_real_bit();
                    prev_smeta->unlock();
                }
                prev_lmeta->unlock();
            }

            // eagerly update the prev-key information for the next tuple
            if (next_lmeta != nullptr) {
                next_lmeta->lock();
                if (next_lmeta->is_migrated == true) {
                    auto next_smeta =
                        reinterpret_cast<TwoPLPashaMetadataShared*>(next_lmeta->migrated_row);

                    next_smeta->lock();
                    next_smeta->clear_prev_key_real_bit();
                    next_smeta->unlock();
                }
                next_lmeta->unlock();
            }

            cur_lmeta->lock();
            DCHECK(cur_lmeta->is_valid == true);
            if (cur_lmeta->is_migrated == true) {
                TwoPLPashaMetadataShared* cur_smeta =
                    reinterpret_cast<TwoPLPashaMetadataShared*>(cur_lmeta->migrated_row);
                TwoPLPashaSharedDataSCC* cur_scc_data = cur_smeta->get_scc_data();

                // take the CXL latch
                cur_smeta->lock();

                // reference count > 0, cannot move out the tuple -> early
                // return
                if (cur_scc_data->ref_cnt > 0) {
                    cur_smeta->unlock();
                    cur_lmeta->unlock();
                    move_out_success = false;
                    return;
                }

                scc_manager->prepare_read(cur_smeta,
                                          coordinator_id,
                                          cur_scc_data,
                                          sizeof(TwoPLPashaSharedDataSCC) + table->value_size());

                // copy metadata back
                cur_lmeta->is_valid =
                    cur_scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                cur_lmeta->tid = cur_scc_data->tid;
                set_read_lock_num(cur_lmeta->tid, cur_smeta->get_reader_count());
                if (cur_smeta->is_write_locked() == true) {
                    set_write_lock_bit(cur_lmeta->tid);
                } else {
                    clear_write_lock_bit(cur_lmeta->tid);
                }
                DCHECK(read_lock_num(cur_lmeta->tid) == cur_smeta->get_reader_count());
                DCHECK(is_write_locked(cur_lmeta->tid) == cur_smeta->is_write_locked());

                // The local table row and the shared row reference the same
                // CXL value, so moving ownership out requires no value copy.
                cur_lmeta->is_data_modified_since_moved_out = false;
                cur_smeta->clear_is_data_modified_since_moved_in();

                // set the migrated row as invalid
                cur_scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);

                // mark the local row as not migrated
                cur_lmeta->migrated_row = nullptr;
                cur_lmeta->is_migrated = false;

                // free the CXL row
                if (context.enable_scc == false) {
                    context.global_ebr_meta->add_retired_object(
                        cur_smeta->get_scc_data(), sizeof(TwoPLPashaSharedDataSCC), CXLCCType::SWcc);
                    cur_lmeta->scc_data = nullptr;
                }
                context.global_ebr_meta->add_retired_object(
                    cur_smeta, sizeof(TwoPLPashaMetadataShared), CXLCCType::HWcc);

                // release the CXL latch
                cur_smeta->unlock();

                // remove the current-key from the CXL index
                // it is safe to do so because there is no concurrent data move
                // in/out
                append_two_pl_pasha_log(shared_log, TwoPLPashaLogEntry::Operation::Remove,
                                        table->tableID(), table->partitionID(), key,
                                        static_cast<uint32_t>(table->key_size()), nullptr);
                ret = true;
                replay_shared_log();
            } else {
                DCHECK(0);
            }
            cur_lmeta->unlock();

            move_out_success = true;
        };

        // update next-key information
        ret = table->search_and_update_next_key_info(key, move_out_processor);
        DCHECK(ret == true);

        return move_out_success;
    }

    bool move_from_shared_region_to_partition(ITable* table,
                                              const void* key,
                                              const std::tuple<void*, void*>& row) {
        bool move_out_success = false;

        if (this->context.enable_phantom_detection == true) {
            if (table->tableType() == ITable::HASHMAP) {
                move_out_success = move_from_hashmap_to_partition(table, key, row);
            } else if (table->tableType() == ITable::BTREE) {
                move_out_success = move_from_btree_to_partition(table, key, row);
            } else {
                DCHECK(0);
            }
        } else {
            move_out_success = move_from_hashmap_to_partition(table, key, row);
        }

        // statistics
        if (move_out_success == true) {
            // LOG(INFO) << "moved out a row with key " <<
            // table->get_plain_key(key)
            // << " from table " << table->tableID();
            num_data_move_out.fetch_add(1);
        }

        return move_out_success;
    }

    bool insert_and_update_next_key_info(ITable* table,
                                         const void* key,
                                         const void* value,
                                         bool require_lock_next_key,
                                         void*& next_row_meta) {
        auto adjacent_tuples_processor = [&](const void* prev_key,
                                             void* prev_meta,
                                             void* prev_data,
                                             const void* next_key,
                                             void* next_meta,
                                             void* next_data) -> bool {
            TwoPLPashaMetadataLocal *prev_lmeta = nullptr, *next_lmeta = nullptr;
            if (prev_meta != nullptr) {
                prev_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(prev_meta)->load());
            }
            if (next_meta != nullptr) {
                next_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(next_meta)->load());
            }

            if (require_lock_next_key == true) {
                // try to acquire the write lock of the next key
                DCHECK(next_meta != nullptr);
                std::atomic<uint64_t>& meta = *reinterpret_cast<std::atomic<uint64_t>*>(next_meta);
                bool lock_success = false;
                write_lock(meta, next_data, table->value_size(), lock_success);
                if (lock_success == true) {
                    next_row_meta = &meta;

                    // update the next key information for the previous key
                    if (prev_lmeta != nullptr) {
                        prev_lmeta->lock();
                        if (prev_lmeta->is_migrated == true) {
                            auto prev_smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(
                                prev_lmeta->migrated_row);

                            prev_smeta->lock();
                            prev_smeta->clear_next_key_real_bit();
                            prev_smeta->unlock();
                        }
                        prev_lmeta->unlock();
                    }

                    // update the previous key information for the next key
                    if (next_lmeta != nullptr) {
                        next_lmeta->lock();
                        if (next_lmeta->is_migrated == true) {
                            auto next_smeta = reinterpret_cast<TwoPLPashaMetadataShared*>(
                                next_lmeta->migrated_row);

                            next_smeta->lock();
                            next_smeta->clear_prev_key_real_bit();
                            next_smeta->unlock();
                        }
                        next_lmeta->unlock();
                    }
                }
                return lock_success;
            } else {
                // update the next key information for the previous key
                if (prev_lmeta != nullptr) {
                    prev_lmeta->lock();
                    if (prev_lmeta->is_migrated == true) {
                        auto prev_smeta =
                            reinterpret_cast<TwoPLPashaMetadataShared*>(prev_lmeta->migrated_row);

                        prev_smeta->lock();
                        prev_smeta->clear_next_key_real_bit();
                        prev_smeta->unlock();
                    }
                    prev_lmeta->unlock();
                }

                // update the previous key information for the next key
                if (next_lmeta != nullptr) {
                    next_lmeta->lock();
                    if (next_lmeta->is_migrated == true) {
                        auto next_smeta =
                            reinterpret_cast<TwoPLPashaMetadataShared*>(next_lmeta->migrated_row);

                        next_smeta->lock();
                        next_smeta->clear_prev_key_real_bit();
                        next_smeta->unlock();
                    }
                    next_lmeta->unlock();
                }
                return true;
            }
        };

        // insert a placeholder and update adjacent tuple information if
        // necessary
        return table->insert_and_process_adjacent_tuples(
            key, value, adjacent_tuples_processor, true);
    }

    bool delete_and_update_next_key_info(ITable* table,
                                         const void* key,
                                         bool is_local_delete,
                                         bool& need_move_out_from_migration_tracker,
                                         void*& migration_policy_meta) {
        auto adjacent_tuples_processor = [&](const void* prev_key,
                                             void* prev_meta,
                                             void* prev_data,
                                             const void* cur_key,
                                             void* cur_meta,
                                             void* cur_data,
                                             const void* next_key,
                                             void* next_meta,
                                             void* next_data) -> bool {
                                                
            TwoPLPashaMetadataLocal *prev_lmeta = nullptr,*cur_lmeta = nullptr, *next_lmeta = nullptr;
            if (prev_meta != nullptr) {
                prev_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(prev_meta)->load());
            }
            if (cur_meta != nullptr) {
                cur_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(cur_meta)->load());
            }
            if (next_meta != nullptr) {
                next_lmeta = reinterpret_cast<TwoPLPashaMetadataLocal*>(static_cast<MetaDataType*>(next_meta)->load());
            }

            bool is_next_key_migrated = false;
            bool is_prev_key_migrated = false;
            bool need_remove_from_cxl_index = false;

            // take the latches of the previous and the next keys
            if (prev_lmeta != nullptr) {
                prev_lmeta->lock();
            }
            if (next_lmeta != nullptr) {
                next_lmeta->lock();
            }

            // update the next-key information for the previous key
            if (prev_lmeta != nullptr) {
                if (prev_lmeta->is_migrated == true) {
                    auto prev_smeta =
                        reinterpret_cast<TwoPLPashaMetadataShared*>(prev_lmeta->migrated_row);

                    prev_smeta->lock();
                    if (next_lmeta != nullptr && next_lmeta->is_migrated == false) {
                        prev_smeta->clear_next_key_real_bit();
                    } else if (next_lmeta != nullptr && next_lmeta->is_migrated == true) {
                        // We should treat migrated tuples as equal no matter
                        // they are valid or not. Since we are removing the
                        // migrated tuple but keeping the local tuple, we should
                        // mark the next key as false.
                        prev_smeta->clear_next_key_real_bit();
                    } else {
                        prev_smeta->clear_next_key_real_bit();
                    }
                    prev_smeta->unlock();
                }
            }

            // update the prev-key information for next key
            if (next_lmeta != nullptr) {
                if (next_lmeta->is_migrated == true) {
                    auto next_smeta =
                        reinterpret_cast<TwoPLPashaMetadataShared*>(next_lmeta->migrated_row);

                    next_smeta->lock();
                    if (prev_lmeta != nullptr && prev_lmeta->is_migrated == false) {
                        next_smeta->clear_prev_key_real_bit();
                    } else if (prev_lmeta != nullptr && prev_lmeta->is_migrated == true) {
                        // We should treat migrated tuples as equal no matter
                        // they are valid or not. Since we are removing the
                        // migrated tuple but keeping the local tuple, we should
                        // mark the previous key as false.
                        next_smeta->clear_prev_key_real_bit();
                    } else {
                        next_smeta->clear_prev_key_real_bit();
                    }
                    next_smeta->unlock();
                }
            }

            // release the latches of the previous and the next keys
            if (prev_lmeta != nullptr) {
                prev_lmeta->unlock();
            }
            if (next_lmeta != nullptr) {
                next_lmeta->unlock();
            }

            // mark both the local and the migrated tuples as invalid
            DCHECK(cur_lmeta != nullptr);
            cur_lmeta->lock();
            if (cur_lmeta->is_migrated == true) {
                auto cur_smeta =
                    reinterpret_cast<TwoPLPashaMetadataShared*>(cur_lmeta->migrated_row);
                auto cur_scc_data = cur_smeta->get_scc_data();

                cur_smeta->lock();
                if (is_local_delete == true) {
                    DCHECK(cur_scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index)
                           == true);
                    cur_scc_data->clear_flag(TwoPLPashaSharedDataSCC::valid_flag_index);
                } else {
                    DCHECK(cur_scc_data->get_flag(TwoPLPashaSharedDataSCC::valid_flag_index)
                           == false);
                }
                migration_policy_meta = cur_scc_data->migration_policy_meta;
                cur_smeta->unlock();

                need_remove_from_cxl_index = true;
                need_move_out_from_migration_tracker = true;

                cur_lmeta->is_migrated = false;
            }

            // local tuple might be invalid here because it can be moved back
            // after being marked as invalid by a remote host
            cur_lmeta->is_valid = false;
            cur_lmeta->unlock();

            // remove the migrated row from the CXL index
            if (need_remove_from_cxl_index) {
                bool remove_success =
                    remove_migrated_row(table->tableID(), table->partitionID(), key);
                DCHECK(remove_success == true);
            }

            return true;
        };

        // update next key info, mark both the local and the migrated tuples as
        // invalid, and remove the migrated tuple
        bool success = table->remove_and_process_adjacent_tuples(key, adjacent_tuples_processor);
        DCHECK(success == true);

        return true;
    }

  public:
    static constexpr int LOCK_BIT_OFFSET = 58;
    static constexpr uint64_t LOCK_BIT_MASK = 0x3full;

    static constexpr int READ_LOCK_BIT_OFFSET = 58;
    static constexpr uint64_t READ_LOCK_BIT_MASK = 0x1full;

    static constexpr int WRITE_LOCK_BIT_OFFSET = 63;
    static constexpr uint64_t WRITE_LOCK_BIT_MASK = 0x1ull;

  private:
    std::size_t coordinator_id;

    Context context;

    std::vector<std::vector<CXLTableBase*>>& cxl_tbl_vecs;
    TwoPLPashaLogSharedLog* shared_log = nullptr;
    uint64_t log_cursor = 0;

    struct LocalKey {
        std::size_t table_id;
        std::size_t partition_id;
        std::string key;
        bool operator==(const LocalKey& other) const {
            return table_id == other.table_id && partition_id == other.partition_id && key == other.key;
        }
    };
    struct LocalKeyHash {
        std::size_t operator()(const LocalKey& value) const {
            std::size_t h = std::hash<std::string>{}(value.key);
            h ^= std::hash<std::size_t>{}(value.table_id) + 0x9e3779b9 + (h << 6) + (h >> 2);
            h ^= std::hash<std::size_t>{}(value.partition_id) + 0x9e3779b9 + (h << 6) + (h >> 2);
            return h;
        }
    };
    phmap::flat_hash_map<LocalKey, void*, LocalKeyHash> local_index;
    phmap::flat_hash_map<std::size_t, std::size_t> key_sizes;
    std::mutex local_index_mutex;

    std::atomic<uint64_t> init_finished;
};

inline TwoPLPashaLogHelper* twopl_pasha_log_global_helper = nullptr;

} // namespace star
