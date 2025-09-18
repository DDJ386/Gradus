#pragma once

#include "protocol/TwoPLPasha/TwoPLPashaMessage.h"
#include "protocol/TwoPLPasha/TwoPLPashaTransaction.h"
#include <atomic>
namespace star {

template <class Database> class MoccPasha {
  public:
    using DatabaseType = Database;
    using MetaDataType = std::atomic<uint64_t>;
    using ContextType = typename DatabaseType::ContextType;
    using MessageType = TwoPLPashaMessage;
    using TransactionType = TwoPLPashaTransaction;

    using MessageFactoryType = TwoPLPashaMessageFactory;
    using MessageHandlerType = TwoPLPashaMessageHandler;

    MoccPasha(DatabaseType &db, const ContextType &context, Partitioner &partitioner)
        : db(db), context(context), partitioner(partitioner) {}

    void abort(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages){

    }

    bool commit(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages){
        return true;
    }

  private:
    DatabaseType &db;
    const ContextType &context;
    Partitioner &partitioner;
    uint64_t max_tid = 0;
};
} // namespace star