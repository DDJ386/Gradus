#pragma once

#include "common/Message.h"
#include "core/Partitioner.h"
#include "protocol/MoccPasha/MoccPashaMessage.h"
#include "protocol/MoccPasha/MoccPashaTransaction.h"

namespace star {

template <class Database> class MoccPasha {
  public:
    using DatabaseType = Database;
    using MetaDataType = std::atomic<uint64_t>;
    using ContextType = typename DatabaseType::ContextType;
    using MessageType = MoccPashaMessage;
    using TransactionType = MoccPashaTransaction;
    using MessageFactoryType = MoccPashaMessageFactory;
    using MessageHandlerType = MoccPashaMessageHandler;

    MoccPasha(DatabaseType &db, const ContextType &context, Partitioner &partitioner)
        : db(db), context(context), partitioner(partitioner) {}

    void abort(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages) {}

    bool commit(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages) { return true; }

  private:
    DatabaseType &db;
    const ContextType &context;
    Partitioner &partitioner;
    uint64_t max_tid = 0;
};
} // namespace star