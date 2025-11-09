#pragma once

#include "common/Message.h"
#include "core/Partitioner.h"
#include "protocol/Gradus/GradusMessage.h"
#include "protocol/Gradus/GradusTransaction.h"


#include <glog/logging.h>

// HACK: include boost stacktrace for debugging
#include <boost/stacktrace.hpp>
#include <thread>
#include <chrono>

namespace star {

template <class Database> class Gradus {
  public:
    using DatabaseType = Database;
    using ContextType = typename DatabaseType::ContextType;
    using MessageType = GradusMessage;
    using TransactionType = GradusTransaction;

    using MessageFactoryType = GradusMessageFactory;
    using MessageHandlerType = GradusMessageHandler;

    Gradus(DatabaseType &db, const ContextType &context, const Partitioner &partitioner)
        : db(db), context(context), partitioner(partitioner) {}

    void abort(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages) {
        // TODO
        LOG(INFO) << "Gradus abort called";
    }
    bool commit(TransactionType &txn, std::vector<std::unique_ptr<Message>> &messages) {
        // TODO
        LOG(INFO) << "Gradus commit called";
        return true;
    }

  private:
    const DatabaseType &db;
    const ContextType &context;
    const Partitioner &partitioner;
};

} // namespace star