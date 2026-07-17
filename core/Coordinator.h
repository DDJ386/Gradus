//
// Created by Yi Lu on 7/24/18.
//

#pragma once

#include "common/CXLMemory.h"
#include "common/CXLTransport.h"
#include "common/CXL_EBR.h"
#include "common/LockfreeQueue.h"
#include "common/MPSCRingBuffer.h"
#include "common/Message.h"
#include "common/Socket.h"
#include "core/Checkpoint.h"
#include "core/ControlMessage.h"
#include "core/Dispatcher.h"
#include "core/Executor.h"
#include "core/Worker.h"
#include "core/factory/WorkerFactory.h"
#include "protocol/Gradus/GradusHot.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLHot.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLHot.h"
#include "protocol/GradusHot2PLColdOcc/GradusHot2PLColdOccHot.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLHot.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHot.h"

#include <atomic>
#include <boost/algorithm/string/classification.hpp>
#include <boost/algorithm/string/split.hpp>
#include <cstdint>
#include <glog/logging.h>

#include <chrono>
#include <memory>
#include <thread>
#include <utility>
#include <vector>

namespace star {
inline bool warmed_up = false;

class GradusHotRebuildThreadHandle {
  public:
    virtual ~GradusHotRebuildThreadHandle() = default;
    virtual void start() = 0;
    virtual void stop() = 0;
    virtual void join() = 0;
    virtual std::thread& native_thread() = 0;
};

template <class RebuildThread> class GradusHotRebuildThreadAdapter : public GradusHotRebuildThreadHandle {
  public:
    template <class... Args> explicit GradusHotRebuildThreadAdapter(Args&&... args) : thread(std::forward<Args>(args)...) {}

    void start() override { thread.start(); }
    void stop() override { thread.stop(); }
    void join() override { thread.join(); }
    std::thread& native_thread() override { return thread.native_thread(); }

  private:
    RebuildThread thread;
};

class Coordinator {
  public:
    template <class Database, class Context>
    Coordinator(std::size_t id, Database& db, Context& context)
        : id(id), coordinator_num(context.coordinator_num), peers(context.peers), context(context) {
        // init flags
        // stop flag reused: start-phase is signaled when workerStopFlag becomes false
        workerStopFlag.store(true);
        ioStopFlag.store(false);

        // init CXL transport
        initCXLTransport(context);

        // init CXL EBR
        initCXLEBR(context);

        // init Hotset
        initHotsetRuntime(context);
        initHotsetRebuildThread(db, context);

        // init logger
        initLogger(context);

        // init workers
        initWorkers(db, context);

        // init sockets vector
        initSockets(context);

        // init dispatchers
        initDispatchers(context);
    }

    ~Coordinator() = default;

    void sendMessage(Message* message, Socket& dest_socket) {
        auto dest_node_id = message->get_dest_node_id();
        DCHECK(message->get_message_length() == message->data.length());

        dest_socket.write_n_bytes(message->get_raw_ptr(), message->get_message_length());
    }

    void measure_round_trip() {
        auto init_message = [](Message* message, std::size_t coordinator_id, std::size_t dest_node_id) {
            message->set_source_node_id(coordinator_id);
            message->set_dest_node_id(dest_node_id);
            message->set_worker_id(0);
        };
        Percentile<uint64_t> round_trip_latency;
        if (id == 0) {
            int i = 0;
            BufferedReader reader(inSockets[0][1]);
            while (i < 1000) {
                ++i;
                auto r_start = std::chrono::steady_clock::now();
                // LOG(INFO) << "Message " << i << " to";
                auto message = std::make_unique<Message>();
                init_message(message.get(), 0, 1);
                ControlMessageFactory::new_statistics_message(*message, id, 0, 0, 0, 0, 0, 0, 0);
                sendMessage(message.get(), outSockets[0][1]);
                while (true) {
                    auto message = reader.next_message();
                    if (message == nullptr) {
                        std::this_thread::yield();
                        continue;
                    }
                    break;
                }
                auto ltc =
                    std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - r_start)
                        .count();
                round_trip_latency.add(ltc);
                // LOG(INFO) << "Message " << i << " back";
            }
            LOG(INFO) << "round_trip_latency " << round_trip_latency.nth(50) << " (50th) " << round_trip_latency.nth(75)
                      << " (75th) " << round_trip_latency.nth(95) << " (95th) " << round_trip_latency.nth(95)
                      << " (99th) ";
        } else if (id == 1) {
            BufferedReader reader(inSockets[0][0]);
            int i = 0;
            while (i < 1000) {
                while (true) {
                    auto message = reader.next_message();
                    if (message == nullptr) {
                        std::this_thread::yield();
                        continue;
                    }
                    break;
                }
                auto message = std::make_unique<Message>();
                init_message(message.get(), 1, 0);
                ControlMessageFactory::new_statistics_message(*message, id, 0, 0, 0, 0, 0, 0, 0);
                sendMessage(message.get(), outSockets[0][0]);
                ++i;
            }
        }
    }

    void start() {

        // start dispatcher threads
        std::vector<std::thread> iDispatcherThreads, oDispatcherThreads;

        for (auto i = 0u; i < context.io_thread_num; i++) {

            // the input thread is always needed
            iDispatcherThreads.emplace_back(&IncomingDispatcher::start, iDispatchers[i].get());
            pin_thread_to_core(iDispatcherThreads[i]);

            // but the output thread is optional
            if (context.use_output_thread == true) {
                oDispatcherThreads.emplace_back(&OutgoingDispatcher::start, oDispatchers[i].get());
                pin_thread_to_core(oDispatcherThreads[i]);
            } else {
                CHECK(context.use_cxl_transport == true);
            }
        }

        std::vector<std::thread> logger_threads;
        if (context.log_path != "" && context.wal_group_commit_time != 0
            && context.lotus_checkpoint != static_cast<int>(LotusCheckpointScheme::COW_ON_CHECKPOINT_ON_LOGGING_OFF)) {
            logger_threads.emplace_back(&PashaGroupCommitLogger::start,
                                        reinterpret_cast<PashaGroupCommitLogger*>(context.master_logger));
            pin_thread_to_core(logger_threads[0]);
        }

        std::vector<std::thread> threads;

        LOG(INFO) << "Coordinator starts to run " << workers.size() << " workers.";

        for (auto i = 0u; i < workers.size(); i++) {
            threads.emplace_back(&Worker::start, workers[i].get());

            if (i != workers.size() - 1) {
                pin_thread_to_core(threads[i]);
            }
        }

        // wait for start signal: workerStopFlag transitions from true -> false
        LOG(INFO) << "Coordinator waiting for start signal.";
        while (workerStopFlag.load()) {
            std::this_thread::yield();
        }
        LOG(INFO) << "Start signal received, begin collecting stats.";
        if (gradus_hot_rebuild_thread != nullptr) {
            gradus_hot_rebuild_thread->start();
            pin_thread_to_core(gradus_hot_rebuild_thread->native_thread());
        }

        // run timeToRun seconds
        auto timeToRun = context.time_to_run, warmup = context.time_to_warmup, cooldown = context.time_to_cooldown;
        auto startTime = std::chrono::steady_clock::now();

        uint64_t total_commit = 0, total_abort_no_retry = 0, total_abort_lock = 0, total_abort_read_validation = 0,
                 total_abort_insert = 0, total_abort_delete = 0, total_abort_ownership = 0, total_local = 0,
                 total_si_in_serializable = 0, total_local_access = 0, total_local_cxl_access = 0,
                 total_remote_access = 0, total_remote_access_with_req = 0, total_data_move_in = 0,
                 total_data_move_out = 0, total_distributed_transaction = 0, total_local_work_time = 0,
                 total_local_process_time = 0, total_remote_work_time = 0;
        uint64_t total_gradus_commit_acquire_lock_time = 0, total_gradus_read_validation_time = 0,
                 total_gradus_insert_prepare_time = 0, total_gradus_commit_work_time = 0,
                 total_gradus_commit_write_back_time_ns = 0, total_gradus_commit_unlock_time_ns = 0,
                 total_gradus_commit_prepare_time = 0, total_gradus_commit_persistence_time = 0,
                 total_gradus_commit_replication_time = 0, total_gradus_stall_time = 0,
                 total_gradus_handle_request_time = 0, total_gradus_allocate_value_buffer_time_ns = 0;
        int count = 0;

        do {
            std::this_thread::sleep_for(std::chrono::seconds(1));

            uint64_t n_commit = 0, n_abort_no_retry = 0, n_abort_lock = 0, n_abort_insert = 0, n_abort_delete = 0,
                     n_abort_ownership = 0, n_abort_read_validation = 0, n_local = 0, n_si_in_serializable = 0,
                     n_distributed_transaction = 0;
            uint64_t total_persistence_latency = 0;
            uint64_t total_txn_latency = 0;
            uint64_t window_local_work_time = 0;
            uint64_t window_local_process_time = 0;
            uint64_t window_remote_work_time = 0;
            uint64_t window_gradus_commit_acquire_lock_time = 0;
            uint64_t window_gradus_read_validation_time = 0;
            uint64_t window_gradus_insert_prepare_time = 0;
            uint64_t window_gradus_commit_work_time = 0;
            uint64_t window_gradus_commit_write_back_time_ns = 0;
            uint64_t window_gradus_commit_unlock_time_ns = 0;
            uint64_t window_gradus_commit_prepare_time = 0;
            uint64_t window_gradus_commit_persistence_time = 0;
            uint64_t window_gradus_commit_replication_time = 0;
            uint64_t window_gradus_stall_time = 0;
            uint64_t window_gradus_handle_request_time = 0;
            uint64_t window_gradus_allocate_value_buffer_time_ns = 0;
            uint64_t n_local_access = 0, n_local_cxl_access = 0, n_remote_access = 0, n_remote_access_with_req = 0;
            uint64_t n_data_move_in = 0, n_data_move_out = 0;
            uint64_t n_gradus_abort_lock_hotset_read = 0, n_gradus_abort_lock_hotset_write = 0,
                     n_gradus_abort_lock_hotset_insert = 0, n_gradus_abort_lock_commit_local = 0,
                     n_gradus_abort_lock_commit_remote = 0, n_gradus_abort_lock_write_response = 0,
                     n_gradus_abort_lock_delete_response = 0, n_gradus_abort_lock_invalidate_response = 0,
                     n_gradus_abort_lock_acquire_ownership = 0, n_gradus_abort_lock_acquire_unknown = 0,
                     n_gradus_abort_lock_unknown = 0;
            for (auto i = 0u; i < workers.size(); i++) {
                workers[i]->n_failed_read_lock.store(0);

                workers[i]->n_failed_write_lock.store(0);

                workers[i]->n_failed_no_cmd.store(0);

                workers[i]->n_failed_cmd_not_ready.store(0);

                n_commit += workers[i]->n_commit.load();
                workers[i]->n_commit.store(0);

                n_abort_no_retry += workers[i]->n_abort_no_retry.load();
                workers[i]->n_abort_no_retry.store(0);

                n_abort_lock += workers[i]->n_abort_lock.load();
                workers[i]->n_abort_lock.store(0);

                n_gradus_abort_lock_hotset_read += workers[i]->n_gradus_abort_lock_hotset_read.load();
                workers[i]->n_gradus_abort_lock_hotset_read.store(0);

                n_gradus_abort_lock_hotset_write += workers[i]->n_gradus_abort_lock_hotset_write.load();
                workers[i]->n_gradus_abort_lock_hotset_write.store(0);

                n_gradus_abort_lock_hotset_insert += workers[i]->n_gradus_abort_lock_hotset_insert.load();
                workers[i]->n_gradus_abort_lock_hotset_insert.store(0);

                n_gradus_abort_lock_commit_local += workers[i]->n_gradus_abort_lock_commit_local.load();
                workers[i]->n_gradus_abort_lock_commit_local.store(0);

                n_gradus_abort_lock_commit_remote += workers[i]->n_gradus_abort_lock_commit_remote.load();
                workers[i]->n_gradus_abort_lock_commit_remote.store(0);

                n_gradus_abort_lock_write_response += workers[i]->n_gradus_abort_lock_write_response.load();
                workers[i]->n_gradus_abort_lock_write_response.store(0);

                n_gradus_abort_lock_delete_response += workers[i]->n_gradus_abort_lock_delete_response.load();
                workers[i]->n_gradus_abort_lock_delete_response.store(0);

                n_gradus_abort_lock_invalidate_response += workers[i]->n_gradus_abort_lock_invalidate_response.load();
                workers[i]->n_gradus_abort_lock_invalidate_response.store(0);

                n_gradus_abort_lock_acquire_ownership += workers[i]->n_gradus_abort_lock_acquire_ownership.load();
                workers[i]->n_gradus_abort_lock_acquire_ownership.store(0);

                n_gradus_abort_lock_acquire_unknown += workers[i]->n_gradus_abort_lock_acquire_unknown.load();
                workers[i]->n_gradus_abort_lock_acquire_unknown.store(0);

                n_gradus_abort_lock_unknown += workers[i]->n_gradus_abort_lock_unknown.load();
                workers[i]->n_gradus_abort_lock_unknown.store(0);

                n_abort_read_validation += workers[i]->n_abort_read_validation.load();
                workers[i]->n_abort_read_validation.store(0);

                n_abort_insert += workers[i]->n_abort_insert.load();
                workers[i]->n_abort_insert.store(0);

                n_abort_delete += workers[i]->n_abort_delete.load();
                workers[i]->n_abort_delete.store(0);

                n_abort_ownership += workers[i]->n_abort_ownership.load();
                workers[i]->n_abort_ownership.store(0);

                n_local += workers[i]->n_local.load();
                workers[i]->n_local.store(0);

                n_si_in_serializable += workers[i]->n_si_in_serializable.load();
                workers[i]->n_si_in_serializable.store(0);

                workers[i]->n_network_size.store(0);

                n_distributed_transaction += workers[i]->n_distributed_transaction.load();
                workers[i]->n_distributed_transaction.store(0);

                total_persistence_latency += workers[i]->last_window_persistence_latency.load();
                total_txn_latency += workers[i]->last_window_txn_latency.load();
                workers[i]->last_window_txn_latency.store(0);
                workers[i]->last_window_queued_lock_req_latency.store(0);
                workers[i]->last_window_lock_req_latency.store(0);
                workers[i]->last_window_active_txns.store(0);

                window_local_work_time += workers[i]->last_window_local_work_time.load();
                workers[i]->last_window_local_work_time.store(0);

                window_local_process_time += workers[i]->last_window_local_process_time.load();
                workers[i]->last_window_local_process_time.store(0);

                window_remote_work_time += workers[i]->last_window_remote_work_time.load();
                workers[i]->last_window_remote_work_time.store(0);

                window_gradus_commit_acquire_lock_time +=
                    workers[i]->last_window_gradus_commit_acquire_lock_time.load();
                workers[i]->last_window_gradus_commit_acquire_lock_time.store(0);

                window_gradus_read_validation_time += workers[i]->last_window_gradus_read_validation_time.load();
                workers[i]->last_window_gradus_read_validation_time.store(0);

                window_gradus_insert_prepare_time += workers[i]->last_window_gradus_insert_prepare_time.load();
                workers[i]->last_window_gradus_insert_prepare_time.store(0);

                window_gradus_commit_work_time += workers[i]->last_window_gradus_commit_work_time.load();
                workers[i]->last_window_gradus_commit_work_time.store(0);

                window_gradus_commit_write_back_time_ns +=
                    workers[i]->last_window_gradus_commit_write_back_time_ns.load();
                workers[i]->last_window_gradus_commit_write_back_time_ns.store(0);

                window_gradus_commit_unlock_time_ns += workers[i]->last_window_gradus_commit_unlock_time_ns.load();
                workers[i]->last_window_gradus_commit_unlock_time_ns.store(0);

                window_gradus_commit_prepare_time += workers[i]->last_window_gradus_commit_prepare_time.load();
                workers[i]->last_window_gradus_commit_prepare_time.store(0);

                window_gradus_commit_persistence_time += workers[i]->last_window_gradus_commit_persistence_time.load();
                workers[i]->last_window_gradus_commit_persistence_time.store(0);

                window_gradus_commit_replication_time += workers[i]->last_window_gradus_commit_replication_time.load();
                workers[i]->last_window_gradus_commit_replication_time.store(0);

                window_gradus_stall_time += workers[i]->last_window_gradus_stall_time.load();
                workers[i]->last_window_gradus_stall_time.store(0);

                window_gradus_handle_request_time += workers[i]->last_window_gradus_handle_request_time.load();
                workers[i]->last_window_gradus_handle_request_time.store(0);

                window_gradus_allocate_value_buffer_time_ns +=
                    workers[i]->last_window_gradus_allocate_value_buffer_time_ns.load();
                workers[i]->last_window_gradus_allocate_value_buffer_time_ns.store(0);

                n_local_access += workers[i]->n_local_access.load();
                workers[i]->n_local_access.store(0);

                n_local_cxl_access += workers[i]->n_local_cxl_access.load();
                workers[i]->n_local_cxl_access.store(0);

                n_remote_access += workers[i]->n_remote_access.load();
                workers[i]->n_remote_access.store(0);

                n_remote_access_with_req += workers[i]->n_remote_access_with_req.load();
                workers[i]->n_remote_access_with_req.store(0);
            }

            n_data_move_out += num_data_move_out;
            n_data_move_in += num_data_move_in;
            num_data_move_out.store(0);
            num_data_move_in.store(0);

            const auto n_total_txn = n_commit + n_abort_no_retry + n_abort_lock + n_abort_read_validation
                                     + n_abort_insert + n_abort_delete + n_abort_ownership;
            const auto avg_local_work_time = n_commit == 0 ? 0.0 : 1.0 * window_local_work_time / n_commit;
            const auto avg_local_process_time = n_commit == 0 ? 0.0 : 1.0 * window_local_process_time / n_commit;
            const auto avg_remote_work_time = n_commit == 0 ? 0.0 : 1.0 * window_remote_work_time / n_commit;
            const auto avg_gradus_commit_acquire_lock_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_acquire_lock_time / n_commit;
            const auto avg_gradus_read_validation_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_read_validation_time / n_commit;
            const auto avg_gradus_insert_prepare_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_insert_prepare_time / n_commit;
            const auto avg_gradus_commit_work_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_work_time / n_commit;
            const auto avg_gradus_commit_write_back_time_us =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_write_back_time_ns / n_commit / 1000;
            const auto avg_gradus_commit_unlock_time_us =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_unlock_time_ns / n_commit / 1000;
            const auto avg_gradus_commit_prepare_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_prepare_time / n_commit;
            const auto avg_gradus_commit_persistence_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_persistence_time / n_commit;
            const auto avg_gradus_commit_replication_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_commit_replication_time / n_commit;
            const auto avg_gradus_stall_time = n_commit == 0 ? 0.0 : 1.0 * window_gradus_stall_time / n_commit;
            const auto avg_gradus_handle_request_time =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_handle_request_time / n_commit;
            const auto avg_gradus_allocate_value_buffer_time_us =
                n_commit == 0 ? 0.0 : 1.0 * window_gradus_allocate_value_buffer_time_ns / n_commit / 1000;
            const auto avg_txn_latency = n_commit == 0 ? 0.0 : 1.0 * total_txn_latency / n_commit;
            const auto distributed_transaction_rate =
                n_commit == 0 ? 0.0 : 100.0 * n_distributed_transaction / n_commit;

            LOG(INFO) << "commit: " << n_commit << " abort: "
                      << n_total_txn - n_commit
                      << " (" << n_abort_no_retry << "/" << n_abort_lock << "/" << n_abort_read_validation << "/"
                      << n_abort_insert << "/" << n_abort_delete << "/" << n_abort_ownership
                      << "), abort rate: " << 1.0 * (n_total_txn - n_commit) / n_total_txn
                      << ", persistence latency " << total_persistence_latency / (workers.size() - 1)
                      << ", txn latency " << avg_txn_latency << " us"
                      << ", avg local_work: " << avg_local_work_time << " us"
                      << ", avg local_process: " << avg_local_process_time << " us"
                      << ", avg message_wait: " << avg_remote_work_time << " us"
                      << ", commit acquire_lock: " << avg_gradus_commit_acquire_lock_time << " us"
                      << ", commit read_validation: " << avg_gradus_read_validation_time << " us"
                      << ", commit insert_prepare: " << avg_gradus_insert_prepare_time << " us"
                      << ", commit_prepare: " << avg_gradus_commit_prepare_time << " us"
                      << ", commit_work: " << avg_gradus_commit_work_time << " us"
                      << ", write_back: " << avg_gradus_commit_write_back_time_us << " us"
                      << ", unlock: " << avg_gradus_commit_unlock_time_us << " us"
                      << ", persistence: " << avg_gradus_commit_persistence_time << " us"
                      << ", replication: " << avg_gradus_commit_replication_time << " us"
                      << ", handle_request: " << avg_gradus_handle_request_time << " us"
                      << ", allocate_value_buffer: " << avg_gradus_allocate_value_buffer_time_us << " us"
                      << ", stall: " << avg_gradus_stall_time << " us"
                      << ", distributed_transaction: " << n_distributed_transaction << " ("
                      << distributed_transaction_rate << "%)"
                      << ", si_in_serializable: " << n_si_in_serializable << " "
                      << 100.0 * n_si_in_serializable / n_commit << " %"
                      << ", local: " << 100.0 * n_local / n_commit << " %"
                      << ", local_access: " << n_local_access << ", local_cxl_access: " << n_local_cxl_access << " ("
                      << 100.0 * n_local_cxl_access / n_local_access << "%)"
                      << ", remote_access: " << n_remote_access
                      << ", remote_access_with_req: " << n_remote_access_with_req << " ("
                      << 100.0 * n_remote_access_with_req / n_remote_access << "%)"
                      << ", data_move_in: " << n_data_move_in << ", data_move_out: " << n_data_move_out
                      << ", gradus_abort_lock_sources hot_read/hot_write/hot_insert/commit_local/commit_remote/"
                         "write_resp/delete_resp/inval_resp/acquire_ownership/acquire_unknown/unknown: "
                      << n_gradus_abort_lock_hotset_read << "/" << n_gradus_abort_lock_hotset_write << "/"
                      << n_gradus_abort_lock_hotset_insert << "/" << n_gradus_abort_lock_commit_local << "/"
                      << n_gradus_abort_lock_commit_remote << "/" << n_gradus_abort_lock_write_response << "/"
                      << n_gradus_abort_lock_delete_response << "/" << n_gradus_abort_lock_invalidate_response << "/"
                      << n_gradus_abort_lock_acquire_ownership << "/" << n_gradus_abort_lock_acquire_unknown << "/"
                      << n_gradus_abort_lock_unknown;
            count++;
            if (count > warmup && count <= timeToRun - cooldown) {
                warmed_up = true;
                total_commit += n_commit;
                total_abort_no_retry += n_abort_no_retry;
                total_abort_lock += n_abort_lock;
                total_abort_read_validation += n_abort_read_validation;
                total_abort_insert += n_abort_insert;
                total_abort_delete += n_abort_delete;
                total_abort_ownership += n_abort_ownership;
                total_local += n_local;
                total_si_in_serializable += n_si_in_serializable;
                total_distributed_transaction += n_distributed_transaction;
                total_local_access += n_local_access;
                total_local_cxl_access += n_local_cxl_access;
                total_remote_access += n_remote_access;
                total_remote_access_with_req += n_remote_access_with_req;
                total_data_move_in += n_data_move_in;
                total_data_move_out += n_data_move_out;
                total_local_work_time += window_local_work_time;
                total_local_process_time += window_local_process_time;
                total_remote_work_time += window_remote_work_time;
                total_gradus_commit_acquire_lock_time += window_gradus_commit_acquire_lock_time;
                total_gradus_read_validation_time += window_gradus_read_validation_time;
                total_gradus_insert_prepare_time += window_gradus_insert_prepare_time;
                total_gradus_commit_work_time += window_gradus_commit_work_time;
                total_gradus_commit_write_back_time_ns += window_gradus_commit_write_back_time_ns;
                total_gradus_commit_unlock_time_ns += window_gradus_commit_unlock_time_ns;
                total_gradus_commit_prepare_time += window_gradus_commit_prepare_time;
                total_gradus_commit_persistence_time += window_gradus_commit_persistence_time;
                total_gradus_commit_replication_time += window_gradus_commit_replication_time;
                total_gradus_stall_time += window_gradus_stall_time;
                total_gradus_handle_request_time += window_gradus_handle_request_time;
                total_gradus_allocate_value_buffer_time_ns += window_gradus_allocate_value_buffer_time_ns;
            }

        } while (std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - startTime).count()
                 < timeToRun);

        count = timeToRun - warmup - cooldown;
        double total_abort = total_abort_no_retry + total_abort_lock + total_abort_read_validation + total_abort_insert
                             + total_abort_delete + total_abort_ownership;
        double abort_rate = (total_abort) / (total_commit + total_abort + 0.0);
        const auto average_distributed_transaction = 1.0 * total_distributed_transaction / count;
        const auto distributed_transaction_rate =
            total_commit == 0 ? 0.0 : 100.0 * total_distributed_transaction / total_commit;
        const auto total_avg_local_work_time =
            total_commit == 0 ? 0.0 : 1.0 * total_local_work_time / total_commit;
        const auto total_avg_local_process_time =
            total_commit == 0 ? 0.0 : 1.0 * total_local_process_time / total_commit;
        const auto total_avg_remote_work_time =
            total_commit == 0 ? 0.0 : 1.0 * total_remote_work_time / total_commit;
        const auto total_avg_gradus_commit_acquire_lock_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_acquire_lock_time / total_commit;
        const auto total_avg_gradus_read_validation_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_read_validation_time / total_commit;
        const auto total_avg_gradus_insert_prepare_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_insert_prepare_time / total_commit;
        const auto total_avg_gradus_commit_work_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_work_time / total_commit;
        const auto total_avg_gradus_commit_write_back_time_us =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_write_back_time_ns / total_commit / 1000;
        const auto total_avg_gradus_commit_unlock_time_us =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_unlock_time_ns / total_commit / 1000;
        const auto total_avg_gradus_commit_prepare_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_prepare_time / total_commit;
        const auto total_avg_gradus_commit_persistence_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_persistence_time / total_commit;
        const auto total_avg_gradus_commit_replication_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_commit_replication_time / total_commit;
        const auto total_avg_gradus_stall_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_stall_time / total_commit;
        const auto total_avg_gradus_handle_request_time =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_handle_request_time / total_commit;
        const auto total_avg_gradus_allocate_value_buffer_time_us =
            total_commit == 0 ? 0.0 : 1.0 * total_gradus_allocate_value_buffer_time_ns / total_commit / 1000;
        LOG(INFO) << "Summary: " << "average commit: " << 1.0 * total_commit / count << " abort: " << total_abort / count << " ("
                  << 1.0 * total_abort_no_retry / count << "/" << 1.0 * total_abort_lock / count << "/"
                  << 1.0 * total_abort_read_validation / count << "/" << 1.0 * total_abort_insert / count << "/"
                  << 1.0 * total_abort_delete / count << "/" << 1.0 * total_abort_ownership / count
                  << "), abort_rate: " << abort_rate
                  << ", avg local_work: " << total_avg_local_work_time << " us"
                  << ", avg local_process: " << total_avg_local_process_time << " us"
                  << ", avg message_wait: " << total_avg_remote_work_time << " us"
                  << ", distributed_transaction: " << average_distributed_transaction << " ("
                  << distributed_transaction_rate << "%)"
                  << ", si_in_serializable: " << total_si_in_serializable << " "
                  << 100.0 * total_si_in_serializable / total_commit << " %"
                  << ", local: " << 100.0 * total_local / total_commit << " %"
                  << ", local_access: " << total_local_access << ", local_cxl_access: " << total_local_cxl_access
                  << " (" << 100.0 * total_local_cxl_access / total_local_access << "%)"
                  << ", remote_access: " << total_remote_access
                  << ", remote_access_with_req: " << total_remote_access_with_req << " ("
                  << 100.0 * total_remote_access_with_req / total_remote_access << "%)"
                  << ", data_move_in: " << total_data_move_in << ", data_move_out: " << total_data_move_out
                  << ", commit acquire_lock: " << total_avg_gradus_commit_acquire_lock_time << " us"
                  << ", commit read_validation: " << total_avg_gradus_read_validation_time << " us"
                  << ", commit insert_prepare: " << total_avg_gradus_insert_prepare_time << " us"
                  << ", commit_prepare: " << total_avg_gradus_commit_prepare_time << " us"
                  << ", commit_work: " << total_avg_gradus_commit_work_time << " us"
                  << ", write_back: " << total_avg_gradus_commit_write_back_time_us << " us"
                  << ", unlock: " << total_avg_gradus_commit_unlock_time_us << " us"
                  << ", persistence: " << total_avg_gradus_commit_persistence_time << " us"
                  << ", replication: " << total_avg_gradus_commit_replication_time << " us"
                  << ", handle_request: " << total_avg_gradus_handle_request_time << " us"
                  << ", allocate_value_buffer: " << total_avg_gradus_allocate_value_buffer_time_us << " us"
                  << ", stall: " << total_avg_gradus_stall_time << " us";

        if (gradus_hot_rebuild_thread != nullptr) {
            gradus_hot_rebuild_thread->stop();
            gradus_hot_rebuild_thread->join();
        }

        workerStopFlag.store(true);

        for (auto i = 0u; i < threads.size(); i++) {
            workers[i]->onExit();
            threads[i].join();
        }

        // print CXL memory usage
        // cxl_memory.print_stats();
        LOG(INFO) << "CXL HWcc total usage(peak usage): " << (HWcc->peak_usage) / 1024.0 / 1024.0 << " MB"
                  << " SWcc total usage(peak usage): " << (SWcc->peak_usage) / 1024.0 / 1024.0 << " MB";

        // // print software cache-coherence stats
        // if (scc_manager != nullptr)
        //     scc_manager->print_stats();

        // gather throughput
        // gather_and_print(1.0 * total_commit / count,
        //                  cxl_memory.get_stats(CXLMemory::INDEX_USAGE),
        //                  cxl_memory.get_stats(CXLMemory::METADATA_USAGE),
        //                  cxl_memory.get_stats(CXLMemory::DATA_USAGE),
        //                  cxl_memory.get_stats(CXLMemory::TRANSPORT_USAGE),
        //                  cxl_memory.get_stats(CXLMemory::MISC_USAGE),
        //                  cxl_memory.get_stats(CXLMemory::TOTAL_HW_CC_USAGE));

        // make sure all messages are sent
        std::this_thread::sleep_for(std::chrono::seconds(1));

        ioStopFlag.store(true);

        for (auto i = 0u; i < context.io_thread_num; i++) {
            iDispatcherThreads[i].join();
            if (context.use_output_thread == true) {
                oDispatcherThreads[i].join();
            } else {
                CHECK(context.use_cxl_transport == true);
            }
        }

        if (context.log_path != "" && context.wal_group_commit_time != 0
            && context.lotus_checkpoint != static_cast<int>(LotusCheckpointScheme::COW_ON_CHECKPOINT_ON_LOGGING_OFF)) {
            logger_threads[0].join();
        }

        if (context.master_logger != nullptr) {
            context.master_logger->print_sync_stats();
        }

        // measure_round_trip();
        close_sockets();

        LOG(INFO) << "Coordinator exits.";
    }

    template <class Context> void initCXLTransport(Context& context) {
        if (id == 0) {
            cxl_ringbuffers = CXLHWccAllocator<MPSCRingBuffer>::allocate(coordinator_num).get();

            auto entry_struct_size = context.cxl_trans_entry_struct_size;
            auto entry_num = context.cxl_trans_entry_num;
            for (auto i = 0u; i < coordinator_num; ++i) {
                new (&cxl_ringbuffers[i]) MPSCRingBuffer(entry_struct_size, entry_num);
            }

            context.cxl_transport = new CXLTransport(cxl_ringbuffers);
            commit_shared_data_initialization(cxl_transport_root_index, cxl_ringbuffers);

            LOG(INFO) << "Coordinator " << id << " initializes CXL transport metadata (" << coordinator_num
                      << " ringbuffers each with " << cxl_ringbuffers[0].get_entry_num() << " entries (each "
                      << cxl_ringbuffers[0].get_entry_size() << " Bytes)";
        } else {
            cxl_ringbuffers =
                reinterpret_cast<MPSCRingBuffer*>(wait_and_retrieve_cxl_shared_data(cxl_transport_root_index));
            context.cxl_transport = new CXLTransport(cxl_ringbuffers);

            LOG(INFO) << "Coordinator " << id << " retrieves CXL transport metadata (" << coordinator_num
                      << " ringbuffers each with " << cxl_ringbuffers[0].get_entry_num() << " entries (each "
                      << cxl_ringbuffers[0].get_entry_size() << " Bytes)";
        }
    }

    template <class Context> void initCXLEBR(Context& context) {
        if (id == 0) {
            context.global_ebr_meta = CXLHWccAllocator<CXL_EBR>::allocate(1).get();
            new (context.global_ebr_meta) CXL_EBR(context.coordinator_num, context.worker_num);
            commit_shared_data_initialization(cxl_global_ebr_meta_root_index, context.global_ebr_meta);

            LOG(INFO) << "created global CXL EBR metadata";
        } else {
            context.global_ebr_meta =
                reinterpret_cast<CXL_EBR*>(wait_and_retrieve_cxl_shared_data(cxl_global_ebr_meta_root_index));

            LOG(INFO) << "retrieved global CXL EBR metadata";
        }
    }

    template <class SharedState, class Runtime, class Context> void initHotsetRuntimeFor(Context& context) {
        if (context.gradus_hotset_sample_probability <= 0 || context.gradus_hotset_heap_capacity == 0
            || context.gradus_hotset_size == 0) {
            return;
        }

        const auto metadata_capacity = context.gradus_hotset_size / context.coordinator_num;
        if (context.coordinator_id == 0) {
            auto* state = CXLHWccAllocator<SharedState>::allocate(1).get();
            new (state) SharedState(context.coordinator_num, context.gradus_hotset_heap_capacity, metadata_capacity);
            commit_shared_data_initialization(cxl_gradus_hot_state_root_index, state);
            context.gradus_hot_runtime =
                new Runtime(context.worker_num, context.gradus_hotset_heap_capacity, context.gradus_hotset_sketch_width,
                            context.gradus_hotset_sketch_depth, context.gradus_hotset_sample_ring_capacity, state,
                            context.coordinator_id);
        } else {
            auto* state = reinterpret_cast<SharedState*>(wait_and_retrieve_cxl_shared_data(cxl_gradus_hot_state_root_index));
            context.gradus_hot_runtime =
                new Runtime(context.worker_num, context.gradus_hotset_heap_capacity, context.gradus_hotset_sketch_width,
                            context.gradus_hotset_sketch_depth, context.gradus_hotset_sample_ring_capacity, state,
                            context.coordinator_id);
        }

        LOG(INFO) << "Hotset in Coordinator " << id << " initialized.";
    }

    template <class Context> void initHotsetRuntime(Context& context) {
        if (context.protocol == "Gradus") {
            initHotsetRuntimeFor<GradusHotSharedState, GradusHotRuntime>(context);
        } else if (context.protocol == "hot_occ-cold_occ") {
            initHotsetRuntimeFor<GradusHotOccColdOccHotSharedState, GradusHotOccColdOccHotRuntime>(context);
        } else if (context.protocol == "hot_occ-cold_2pl") {
            initHotsetRuntimeFor<GradusHotOccCold2PLHotSharedState, GradusHotOccCold2PLHotRuntime>(context);
        } else if (context.protocol == "hot_2pl-cold_2pl") {
            initHotsetRuntimeFor<GradusHot2PLCold2PLHotSharedState, GradusHot2PLCold2PLHotRuntime>(context);
        } else if (context.protocol == "hot_wait_die_2pl-cold_2pl") {
            initHotsetRuntimeFor<GradusHotWaitDie2PLCold2PLHotSharedState, GradusHotWaitDie2PLCold2PLHotRuntime>(context);
        } else if (context.protocol == "hot_2pl-cold_occ") {
            initHotsetRuntimeFor<GradusHot2PLColdOccHotSharedState, GradusHot2PLColdOccHotRuntime>(context);
        }
    }

    template <class Database, class Context> void initHotsetRebuildThread(Database& db, Context& context) {
        if (context.gradus_hot_runtime == nullptr) {
            return;
        }
        if (context.protocol == "Gradus") {
            gradus_hot_rebuild_thread =
                std::make_unique<GradusHotRebuildThreadAdapter<GradusHotRebuildThread>>(id, db, context);
        } else if (context.protocol == "hot_occ-cold_occ") {
            gradus_hot_rebuild_thread =
                std::make_unique<GradusHotRebuildThreadAdapter<GradusHotOccColdOccHotRebuildThread>>(id, db, context);
        } else if (context.protocol == "hot_occ-cold_2pl") {
            gradus_hot_rebuild_thread =
                std::make_unique<GradusHotRebuildThreadAdapter<GradusHotOccCold2PLHotRebuildThread>>(id, db, context);
        } else if (context.protocol == "hot_2pl-cold_2pl") {
            gradus_hot_rebuild_thread =
                std::make_unique<GradusHotRebuildThreadAdapter<GradusHot2PLCold2PLHotRebuildThread>>(id, db, context);
        } else if (context.protocol == "hot_wait_die_2pl-cold_2pl") {
            gradus_hot_rebuild_thread =
                std::make_unique<GradusHotRebuildThreadAdapter<GradusHotWaitDie2PLCold2PLHotRebuildThread>>(id, db, context);
        } else if (context.protocol == "hot_2pl-cold_occ") {
            gradus_hot_rebuild_thread =
                std::make_unique<GradusHotRebuildThreadAdapter<GradusHot2PLColdOccHotRebuildThread>>(id, db, context);
        }
    }

    template <class Context> void initLogger(Context& context) {
        if (context.log_path != "" && context.wal_group_commit_time != 0) {
            std::string redo_filename = context.log_path + "_group_commit.txt";
            std::string logger_type;
            if (context.lotus_checkpoint == static_cast<int>(LotusCheckpointScheme::COW_ON_CHECKPOINT_ON_LOGGING_OFF)) {
                // Logging is off so that logging and checkpoint threads will not compete for
                // bandwidth.
                logger_type = "Blackhole Logger";
                context.master_logger = new star::BlackholeLogger(redo_filename, context.emulated_persist_latency);
            } else {
                logger_type = "GroupCommit Logger";

                // Initialize CXL global epoch (std::atomic<uint64_t>).
                std::atomic<uint64_t>* cxl_global_epoch = nullptr;
                if (context.coordinator_id == 0) {
                    cxl_global_epoch = CXLHWccAllocator<std::atomic_uint64_t>::allocate(1).get();
                    commit_shared_data_initialization(cxl_global_epoch_root_index, cxl_global_epoch);
                } else {
                    cxl_global_epoch = reinterpret_cast<std::atomic<uint64_t>*>(
                        wait_and_retrieve_cxl_shared_data(cxl_global_epoch_root_index));
                }

                std::vector<star::LockfreeLogBufferQueue*>* log_buffer_queues =
                    new std::vector<star::LockfreeLogBufferQueue*>();
                CHECK(log_buffer_queues != nullptr);
                for (auto i = 0; i < context.worker_num; i++) {
                    LockfreeLogBufferQueue* log_buffer_queue = new LockfreeLogBufferQueue();
                    log_buffer_queues->push_back(log_buffer_queue);
                    context.slave_loggers.push_back(
                        new PashaGroupCommitLoggerSlave(log_buffer_queue, cxl_global_epoch));
                }
                context.master_logger = new PashaGroupCommitLogger(
                    redo_filename, log_buffer_queues, cxl_global_epoch, ioStopFlag, context.group_commit_batch_size,
                    context.wal_group_commit_time, context.emulated_persist_latency);
            }
            LOG(INFO) << "WAL Group Commiting to file [" << redo_filename << "]"
                      << " using " << logger_type;
        } else {
            std::string redo_filename = context.log_path + "_non_group_commit.txt";
            std::string logger_type;
            if (context.lotus_checkpoint
                == static_cast<int>(LotusCheckpointScheme::COW_OFF_CHECKPOINT_OFF_LOGGING_OFF)) {
                logger_type = "Blackhole Logger";
                context.master_logger = new BlackholeLogger(redo_filename, context.emulated_persist_latency);
            } else {
                logger_type = "SimpleWAL Logger";
                context.master_logger = new SimpleWALLogger(redo_filename, context.emulated_persist_latency);
            }
            LOG(INFO) << "WAL Group Commiting off. Log to file " << redo_filename << " using " << logger_type;
        }
    }

    template <class Database, class Context> void initWorkers(Database& db, Context& context) {
        LOG(INFO) << "Coordinator initializes " << context.worker_num << " workers.";
        workers = WorkerFactory::create_workers(context.coordinator_id, db, context, workerStopFlag);
    }

    template <class Context> void initSockets(Context& context) {
        inSockets.resize(context.io_thread_num);
        outSockets.resize(context.io_thread_num);

        for (auto i = 0u; i < context.io_thread_num; i++) {
            inSockets[i].resize(peers.size());
            outSockets[i].resize(peers.size());
        }
    }

    template <class Context> void initDispatchers(Context& context) {
        connectToPeers();
        // init dispatcher vector
        iDispatchers.resize(context.io_thread_num);
        oDispatchers.resize(context.io_thread_num);

        for (auto i = 0u; i < context.io_thread_num; i++) {
            iDispatchers[i] =
                std::make_unique<IncomingDispatcher>(id, i, context.io_thread_num, inSockets[i], cxl_ringbuffers,
                                                     workers, in_queue, out_to_in_queue, ioStopFlag, context);
            oDispatchers[i] = std::make_unique<OutgoingDispatcher>(id, i, context.io_thread_num, outSockets[i], workers,
                                                                   out_queue, out_to_in_queue, ioStopFlag, context);
        }
    }

    void connectToPeers() {
        // single node test mode
        if (peers.size() == 1) {
            return;
        }

        auto getAddressPort = [](const std::string& addressPort) {
            std::vector<std::string> result;
            boost::algorithm::split(result, addressPort, boost::is_any_of(":"));
            return result;
        };

        // start some listener threads

        std::vector<std::thread> listenerThreads;

        for (auto i = 0u; i < context.io_thread_num; i++) {
            listenerThreads.emplace_back(
                [id = this->id, peers = this->peers, &inSockets = this->inSockets[i], &getAddressPort,
                 tcp_quick_ack = context.tcp_quick_ack, tcp_no_delay = context.tcp_no_delay](std::size_t listener_id) {
                    std::vector<std::string> addressPort = getAddressPort(peers[id]);

                    Listener l(addressPort[0].c_str(), atoi(addressPort[1].c_str()) + listener_id, 100);
                    LOG(INFO) << "Listener " << listener_id << " on coordinator " << id << " listening on " << peers[id]
                              << " tcp_no_delay " << tcp_no_delay << " tcp_quick_ack " << tcp_quick_ack;

                    auto n = peers.size();

                    for (std::size_t i = 0; i < n - 1; i++) {
                        Socket socket = l.accept();
                        std::size_t c_id;
                        socket.read_number(c_id);
                        // set quick ack flag
                        if (tcp_no_delay) {
                            socket.disable_nagle_algorithm();
                        }
                        socket.set_quick_ack_flag(tcp_quick_ack);
                        inSockets[c_id] = std::move(socket);
                        LOG(INFO) << "Listener accepted connection from coordinator " << c_id;
                    }

                    LOG(INFO) << "Listener " << listener_id << " on coordinator " << id << " exits.";
                },
                i);
        }

        // connect to peers
        auto n = peers.size();
        constexpr std::size_t retryLimit = 50;

        // connect to multiple remote coordinators
        for (auto i = 0u; i < n; i++) {
            if (i == id)
                continue;
            std::vector<std::string> addressPort = getAddressPort(peers[i]);
            // connnect to multiple remote listeners
            for (auto listener_id = 0u; listener_id < context.io_thread_num; listener_id++) {
                for (auto k = 0u; k < retryLimit; k++) {
                    Socket socket;

                    int ret = socket.connect(addressPort[0].c_str(), atoi(addressPort[1].c_str()) + listener_id);
                    if (ret == -1) {
                        socket.close();
                        if (k == retryLimit - 1) {
                            LOG(FATAL) << "failed to connect to peers, exiting ...";
                            exit(1);
                        }

                        // listener on the other side has not been set up.
                        LOG(INFO) << "Coordinator " << id << " failed to connect " << i << "(" << peers[i]
                                  << ")'s listener " << listener_id << ", retry in 5 seconds.";
                        std::this_thread::sleep_for(std::chrono::seconds(5));
                        continue;
                    }
                    if (context.tcp_no_delay) {
                        socket.disable_nagle_algorithm();
                    }

                    LOG(INFO) << "Coordinator " << id << " connected to " << i;
                    socket.write_number(id);
                    outSockets[listener_id][i] = std::move(socket);
                    break;
                }
            }
        }

        for (auto i = 0u; i < listenerThreads.size(); i++) {
            listenerThreads[i].join();
        }

        LOG(INFO) << "Coordinator " << id << " connected to all peers.";
    }

    void gather_and_print(double commit, uint64_t size_index_usage, uint64_t size_metadata_usage,
                          uint64_t size_data_usage, uint64_t size_transport_usage, uint64_t size_misc_usage,
                          uint64_t size_hwcc_usage) {
        auto init_message = [](Message* message, std::size_t coordinator_id, std::size_t dest_node_id) {
            message->set_source_node_id(coordinator_id);
            message->set_dest_node_id(dest_node_id);
            message->set_worker_id(0);
        };

        double replica_sum = 0;

        if (id == 0) {
            auto partitioner = PartitionerFactory::create_partitioner(context.partitioner, id, context.coordinator_num);
            for (std::size_t i = 0; i < coordinator_num - 1; i++) {
                in_queue.wait_till_non_empty();
                std::unique_ptr<Message> message(in_queue.front());
                bool ok = in_queue.pop();
                CHECK(ok);
                CHECK(message->get_message_count() == 1);

                MessagePiece messagePiece = *(message->begin());

                CHECK(messagePiece.get_message_type() == static_cast<uint32_t>(ControlMessage::STATISTICS));
                CHECK(messagePiece.get_message_length()
                      == MessagePiece::get_header_size() + sizeof(int) + sizeof(double) + 6 * sizeof(uint64_t));
                Decoder dec(messagePiece.toStringPiece());
                int coordinator_id;
                double r_commit;
                uint64_t r_size_index_usage, r_size_metadata_usage, r_size_data_usage, r_size_transport_usage,
                    r_size_misc_usage, r_size_hwcc_usage;
                dec >> coordinator_id >> r_commit >> r_size_index_usage >> r_size_metadata_usage >> r_size_data_usage
                    >> r_size_transport_usage >> r_size_misc_usage >> r_size_hwcc_usage;
                if (context.partitioner == "hpb") {
                    if (coordinator_id < (int)partitioner->num_coordinator_for_one_replica()) {
                        commit += r_commit;
                    } else {
                        replica_sum += r_commit;
                    }
                } else {
                    commit += r_commit;
                }
                size_index_usage += r_size_index_usage;
                size_metadata_usage += r_size_metadata_usage;
                size_data_usage += r_size_data_usage;
                size_transport_usage += r_size_transport_usage;
                size_misc_usage += r_size_misc_usage;
                size_hwcc_usage += r_size_hwcc_usage;
            }

        } else {
            auto message = std::make_unique<Message>();
            init_message(message.get(), id, 0);
            ControlMessageFactory::new_statistics_message(*message, id, commit, size_index_usage, size_metadata_usage,
                                                          size_data_usage, size_transport_usage, size_misc_usage,
                                                          size_hwcc_usage);
            if (context.use_output_thread == true) {
                out_queue.push(message.release());
                // message is reclaimed by the output thread
            } else {
                context.cxl_transport->send(message.get());
                // must reclaim the message here - otherwise memory leakage
                // would occur we do it by not releasing it
            }
        }
        if (context.partitioner == "hpb") {
            LOG(INFO) << "replica total commit " << replica_sum;
        }

        // print stats
        if (id == 0) {
            LOG(INFO) << "Global Stats:"
                      << " total_commit: " << commit << " total_size_index_usage: " << size_index_usage
                      << " total_size_metadata_usage: " << size_metadata_usage
                      << " total_size_data_usage: " << size_data_usage
                      << " total_size_transport_usage: " << size_transport_usage
                      << " total_size_misc_usage: " << size_misc_usage << " total_hw_cc_usage: " << size_hwcc_usage
                      << " total_usage: "
                      << size_index_usage + size_metadata_usage + size_data_usage + size_transport_usage
                             + size_misc_usage;
        }
    }

  private:
    void close_sockets() {
        for (auto i = 0u; i < inSockets.size(); i++) {
            for (auto j = 0u; j < inSockets[i].size(); j++) {
                inSockets[i][j].close();
            }
        }
        for (auto i = 0u; i < outSockets.size(); i++) {
            for (auto j = 0u; j < outSockets[i].size(); j++) {
                outSockets[i][j].close();
            }
        }
    }

    void pin_thread_to_core(std::thread& t) {
        static std::atomic<uint64_t> core_id{0 + context.coordinator_id * (context.worker_num + context.io_thread_num + 1)};
        LOG(INFO) << "pinned thread to core " << core_id;
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(core_id++, &cpuset);
        int rc = pthread_setaffinity_np(t.native_handle(), sizeof(cpu_set_t), &cpuset);
        CHECK(rc == 0) << "Failed to set thread affinity, error code: " << rc;
    }

  private:
    /*
     * A coordinator may have multilpe inSockets and outSockets, connected to
     * one remote coordinator to fully utilize the network
     *
     * inSockets[0][i] receives w_id % io_threads from coordinator i
     */

    std::size_t id, coordinator_num;
    const std::vector<std::string>& peers;
    Context& context;
    std::vector<std::vector<Socket>> inSockets, outSockets;
    std::atomic<bool> workerStopFlag, ioStopFlag;
    std::vector<std::shared_ptr<Worker>> workers;
    std::unique_ptr<GradusHotRebuildThreadHandle> gradus_hot_rebuild_thread;
    std::vector<std::unique_ptr<IncomingDispatcher>> iDispatchers;
    std::vector<std::unique_ptr<OutgoingDispatcher>> oDispatchers;
    LockfreeQueue<Message*> in_queue, out_queue;
    // Side channel that connects oDispatcher to iDispatcher for local messages.
    LockfreeQueue<Message*> out_to_in_queue;

    MPSCRingBuffer* cxl_ringbuffers;
};
} // namespace star
