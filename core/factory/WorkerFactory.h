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
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLExecutor.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLTransaction.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLExecutor.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLTransaction.h"
#include "protocol/GradusHot2PLColdOcc/GradusHot2PLColdOccExecutor.h"
#include "protocol/GradusHot2PLColdOcc/GradusHot2PLColdOccTransaction.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLExecutor.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLTransaction.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccExecutor.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccTransaction.h"

#include <string>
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
    static bool is_supported_protocol(const std::string& protocol) {
        static const std::unordered_set<std::string> protocols = {
            "Silo",
            "Sundial",
            "TwoPLPasha",
            "Gradus",
            "hot_occ-cold_occ",
            "hot_occ-cold_2pl",
            "hot_2pl-cold_2pl",
            "hot_wait_die_2pl-cold_2pl",
            "hot_2pl-cold_occ",
        };
        return protocols.count(protocol) == 1;
    }

    template <class Database, class Context>
    static std::vector<std::shared_ptr<Worker>> create_workers(std::size_t coordinator_id,
                                                               Database& db,
                                                               const Context& context,
                                                               std::atomic<bool>& stop_flag) {
        CHECK(is_supported_protocol(context.protocol));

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
        } else if (context.protocol == "hot_occ-cold_occ") {
            using TransactionType = star::GradusHotOccColdOccTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<GradusHotOccColdOccExecutor<WorkloadType>>(coordinator_id,
                                                                                i,
                                                                                db,
                                                                                context,
                                                                                manager->worker_status,
                                                                                manager->n_completed_workers,
                                                                                manager->n_started_workers));
            }

            workers.push_back(manager);
        } else if (context.protocol == "hot_occ-cold_2pl") {
            using TransactionType = star::GradusHotOccCold2PLTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<GradusHotOccCold2PLExecutor<WorkloadType>>(coordinator_id,
                                                                                i,
                                                                                db,
                                                                                context,
                                                                                manager->worker_status,
                                                                                manager->n_completed_workers,
                                                                                manager->n_started_workers));
            }

            workers.push_back(manager);
        } else if (context.protocol == "hot_2pl-cold_2pl") {
            using TransactionType = star::GradusHot2PLCold2PLTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<GradusHot2PLCold2PLExecutor<WorkloadType>>(coordinator_id,
                                                                                i,
                                                                                db,
                                                                                context,
                                                                                manager->worker_status,
                                                                                manager->n_completed_workers,
                                                                                manager->n_started_workers));
            }

            workers.push_back(manager);
        } else if (context.protocol == "hot_wait_die_2pl-cold_2pl") {
            using TransactionType = star::GradusHotWaitDie2PLCold2PLTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<GradusHotWaitDie2PLCold2PLExecutor<WorkloadType>>(coordinator_id,
                                                                                       i,
                                                                                       db,
                                                                                       context,
                                                                                       manager->worker_status,
                                                                                       manager->n_completed_workers,
                                                                                       manager->n_started_workers));
            }

            workers.push_back(manager);
        } else if (context.protocol == "hot_2pl-cold_occ") {
            using TransactionType = star::GradusHot2PLColdOccTransaction;
            using WorkloadType =
                typename InferType<Context>::template WorkloadType<TransactionType>;

            auto manager =
                std::make_shared<Manager>(coordinator_id, context.worker_num, context, stop_flag);

            for (auto i = 0u; i < context.worker_num; i++) {
                workers.push_back(
                    std::make_shared<GradusHot2PLColdOccExecutor<WorkloadType>>(coordinator_id,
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
