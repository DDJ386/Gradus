#pragma once

#include "core/Executor.h"
#include "protocol/Gradus/Gradus.h"

#include <glog/logging.h>
namespace star {

template <class Workload>
class GradusExecutor : public Executor<Workload, Gradus<typename Workload::DatabaseType>> {
  public:
    using base_type = Executor<Workload, Gradus<typename Workload::DatabaseType>>;

    using WorkloadType = Workload;
    using ProtocolType = Gradus<typename WorkloadType::DatabaseType>;
    using DatabaseType = typename WorkloadType::DatabaseType;
    using TransactionType = typename WorkloadType::TransactionType;
    using ContextType = typename DatabaseType::ContextType;
    using RandomType = typename DatabaseType::RandomType;
    using MessageType = typename ProtocolType::MessageType;
    using MessageFactoryType = typename ProtocolType::MessageFactoryType;
    using MessageHandlerType = typename ProtocolType::MessageHandlerType;

    using StorageType = typename WorkloadType::StorageType;

    GradusExecutor(std::size_t coordinator_id,
                   std::size_t id,
                   DatabaseType& db,
                   const ContextType& context,
                   std::atomic<uint32_t>& worker_status,
                   std::atomic<uint32_t>& n_complete_workers,
                   std::atomic<uint32_t>& n_started_workers)
        : base_type(
            coordinator_id, id, db, context, worker_status, n_complete_workers, n_started_workers) {
    }

    void setupHandlers(TransactionType& txn) override {
        // TODO
        LOG(INFO) << "Setting up handlers for GradusExecutor";
    }
};

} // namespace star