//
// Created by Yi Lu on 9/7/18.
//

#pragma once

#include "core/Defs.h"
#include "core/Executor.h"
#include "core/Manager.h"

#include "benchmark/smallbank/Workload.h"
#include "benchmark/tatp/Workload.h"
#include "benchmark/tpcc/Workload.h"
#include "benchmark/ycsb/Workload.h"

#include "protocol/Silo/Silo.h"
#include "protocol/Silo/SiloExecutor.h"

#include "protocol/Sundial/Sundial.h"
#include "protocol/Sundial/SundialExecutor.h"

#include "protocol/TwoPLPasha/TwoPLPasha.h"
#include "protocol/TwoPLPasha/TwoPLPashaExecutor.h"

#include "protocol/Gradus/GradusExecutor.h"
#include "protocol/Gradus/GradusTransaction.h"

#include <unordered_set>

namespace star {

template <class Context> class InferType {};

template <> class InferType<star::tpcc::Context> {
  public:
    template <class Transaction> using WorkloadType = star::tpcc::Workload<Transaction>;
};

template <> class InferType<star::ycsb::Context> {
  public:
    template <class Transaction> using WorkloadType = star::ycsb::Workload<Transaction>;
};

template <> class InferType<star::smallbank::Context> {
  public:
    template <class Transaction> using WorkloadType = star::smallbank::Workload<Transaction>;
};

template <> class InferType<star::tatp::Context> {
  public:
    template <class Transaction> using WorkloadType = star::tatp::Workload<Transaction>;
};

class WorkerFactory {
  public:
    template <class Database, class Context>
    static std::vector<std::shared_ptr<Worker>> create_workers(std::size_t coordinator_id,
                                                               Database& db,
                                                               const Context& context,
                                                               std::atomic<bool>& stop_flag) {
        std::unordered_set<std::string> protocols = {"Silo", "Sundial", "TwoPLPasha", "Gradus"};
        CHECK(protocols.count(context.protocol) == 1);

        std::vector<std::shared_ptr<Worker>> workers;

        if (context.protocol == "Silo") {
            using TransactionType = star::SiloTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<SiloExecutor<WorkloadType>>(coordinator_id,
                                                                 i,
                                                                 db,
                                                                 context,
                                                                 manager->worker_status,
                                                                 manager->n_completed_workers,
                                                                 manager->n_started_workers));
            }

            workers.push_back(manager);

        } else if (context.protocol == "Sundial") {
            using TransactionType = star::SundialTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<SundialExecutor<WorkloadType>>(coordinator_id,
                                                                    i,
                                                                    db,
                                                                    context,
                                                                    manager->worker_status,
                                                                    manager->n_completed_workers,
                                                                    manager->n_started_workers));
            }

            workers.push_back(manager);
        } else if (context.protocol == "TwoPLPasha") {
            using TransactionType = star::TwoPLPashaTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<TwoPLPashaExecutor<WorkloadType>>(coordinator_id,
                                                                       i,
                                                                       db,
                                                                       context,
                                                                       manager->worker_status,
                                                                       manager->n_completed_workers,
                                                                       manager->n_started_workers));
            }

            workers.push_back(manager);
        } else if (context.protocol == "Gradus") {
            using TransactionType = star::GradusTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<GradusExecutor<WorkloadType>>(coordinator_id,
                                                                   i,
                                                                   db,
                                                                   context,
                                                                   manager->worker_status,
                                                                   manager->n_completed_workers,
                                                                   manager->n_started_workers));
            }

            workers.push_back(manager);
        }

        return workers;
    }
};
} // namespace star
