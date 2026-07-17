//
// Created by Yi Lu on 7/22/18.
//

#pragma once

#include "glog/logging.h"

#include "benchmark/tatp/Database.h"
#include "benchmark/tatp/Query.h"
#include "benchmark/tatp/Schema.h"
#include "benchmark/tatp/Storage.h"
#include "common/Operation.h"
#include "core/Defs.h"
#include "core/Partitioner.h"
#include "core/Table.h"

namespace star {
namespace tatp {
static thread_local std::vector<Storage*> storage_cache;

inline Storage* get_storage() {
    if (storage_cache.empty()) {
        for (size_t i = 0; i < 10; ++i) {
            storage_cache.push_back(new Storage());
        }
    }
    Storage* last = storage_cache.back();
    storage_cache.pop_back();
    return last;
}

inline void put_storage(Storage* s) {
    storage_cache.push_back(s);
}

template <class Transaction> class GetSubsciberData : public Transaction {
  public:
    using DatabaseType = Database;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using StorageType = Storage;

    GetSubsciberData(std::size_t coordinator_id,
                     std::size_t partition_id,
                     DatabaseType& db,
                     const ContextType& context,
                     RandomType& random,
                     Partitioner& partitioner,
                     std::size_t ith_replica = 0)
        : Transaction(coordinator_id, partition_id, partitioner, ith_replica), db(db),
          context(context), random(random), partition_id(partition_id),
          query(makeGetSubsciberDataQuery()(context, partition_id, random)) {
        storage = get_storage();
    }

    virtual ~GetSubsciberData() {
        put_storage(storage);
        storage = nullptr;
    }

    virtual int32_t get_partition_count() override { return query.number_of_parts(); }

    virtual int32_t get_partition(int ith_partition) override {
        return query.get_part(ith_partition);
    }
    virtual bool is_single_partition() override { return query.cross_partition == false; }

    virtual const std::string serialize(std::size_t ith_replica = 0) override {
        std::string res;
        Encoder encoder(res);
        encoder << this->transaction_id << this->straggler_wait_time << ith_replica
                << this->txn_random_seed_start << partition_id;
        encoder << get_partition_count();
        Transaction::serialize_lock_status(encoder);
        return res;
    }

    TransactionResult execute(std::size_t worker_id) override {
        storage->cleanup();
        ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

        uint32_t subscriber_id = query.S_ID;

        CHECK(context.getPartitionID(subscriber_id) == query.get_part(0));

        int subscriberTableID = subscriber::tableID;
        storage->subscriber_key.S_ID = subscriber_id;
        this->search_for_read(subscriberTableID,
                              context.getPartitionID(subscriber_id),
                              storage->subscriber_key,
                              storage->subscriber_value);

        t_local_work.end();
        if (this->process_requests(worker_id)) {
            return TransactionResult::ABORT;
        }
        t_local_work.reset();

        // read the data - already did

        return TransactionResult::READY_TO_COMMIT;
    }

    void reset_query() override {
        query = makeGetSubsciberDataQuery()(context, partition_id, random);
    }

  private:
    DatabaseType& db;
    const ContextType& context;
    RandomType random;
    Storage* storage = nullptr;
    std::size_t partition_id;
    GetSubsciberDataQuery query;
};

template <class Transaction> class GetAccessData : public Transaction {
  public:
    using DatabaseType = Database;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using StorageType = Storage;

    GetAccessData(std::size_t coordinator_id,
                  std::size_t partition_id,
                  DatabaseType& db,
                  const ContextType& context,
                  RandomType& random,
                  Partitioner& partitioner,
                  std::size_t ith_replica = 0)
        : Transaction(coordinator_id, partition_id, partitioner, ith_replica), db(db),
          context(context), random(random), partition_id(partition_id),
          query(makeGetAccessDataQuery()(context, partition_id, random)) {
        storage = get_storage();
    }

    virtual ~GetAccessData() {
        put_storage(storage);
        storage = nullptr;
    }

    virtual int32_t get_partition_count() override { return query.number_of_parts(); }

    virtual int32_t get_partition(int ith_partition) override {
        return query.get_part(ith_partition);
    }
    virtual bool is_single_partition() override { return query.cross_partition == false; }

    virtual const std::string serialize(std::size_t ith_replica = 0) override {
        std::string res;
        Encoder encoder(res);
        encoder << this->transaction_id << this->straggler_wait_time << ith_replica
                << this->txn_random_seed_start << partition_id;
        encoder << get_partition_count();
        Transaction::serialize_lock_status(encoder);
        return res;
    }

    TransactionResult execute(std::size_t worker_id) override {
        storage->cleanup();
        ScopedTimer t_local_work([&, this](uint64_t us) { this->record_local_work_time(us); });

        uint32_t subscriber_id = query.S_ID;
        uint8_t ai_type = query.AI_TYPE;

        CHECK(context.getPartitionID(subscriber_id) == query.get_part(0));

        int accessInfoTableID = access_info::tableID;
        storage->access_info_key.S_ID = subscriber_id;
        storage->access_info_key.AI_TYPE = ai_type;
        this->search_for_read(accessInfoTableID,
                              context.getPartitionID(subscriber_id),
                              storage->access_info_key,
                              storage->access_info_value);

        t_local_work.end();
        if (this->process_requests(worker_id)) {
            return TransactionResult::ABORT_NORETRY;
        }
        t_local_work.reset();

        // read the data - already did

        return TransactionResult::READY_TO_COMMIT;
    }

    void reset_query() override {
        query = makeGetAccessDataQuery()(context, partition_id, random);
    }

  private:
    DatabaseType& db;
    const ContextType& context;
    RandomType random;
    Storage* storage = nullptr;
    std::size_t partition_id;
    GetAccessDataQuery query;
};

} // namespace tatp

} // namespace star
