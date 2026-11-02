//
// Created by Yi Lu on 7/24/18.
//

#pragma once

#include "common/CXLMemory.h"
#include "common/CXL_EBR.h"
#include "common/Message.h"
#include "common/MessageBuffers.h"
#include "core/Checkpoint.h"
#include "core/ControlMessage.h"
#include "core/Executor.h"
#include "core/Worker.h"
#include "core/factory/WorkerFactory.h"
#include "protocol/GradusHot2PLCold2PL/GradusHot2PLCold2PLHot.h"
#include "protocol/GradusHotWaitDie2PLCold2PL/GradusHotWaitDie2PLCold2PLHot.h"
#include "protocol/GradusHotOccCold2PL/GradusHotOccCold2PLHot.h"
#include "protocol/GradusHotOccColdOcc/GradusHotOccColdOccHot.h"
#include "protocol/Gradus/GradusPromotionRuntime.h"

#include <atomic>
#include <cstdint>
#include <glog/logging.h>

#include <chrono>
#include <memory>
#include <thread>
#include <vector>

namespace star {
inline bool warmed_up = false;

class Coordinator {
  public:
    template <class Database, class Context>
    Coordinator(std::size_t id, Database& db, Context& context)
        : id(id), context(context) {
        // init flags
        // stop flag reused: start-phase is signaled when workerStopFlag becomes false
        workerStopFlag.store(true);
        ioStopFlag.store(false);

        // init CXL message buffers
        initMessageBuffers(context);

        // init CXL EBR
        initCXLEBR(context);

        // init Hotset
        initHotsetRuntime(context);
        initPromotionRuntime(db, context);
        initHotsetRebuildThread(db, context);

        // init logger
        initLogger(context);

        // init workers
        initWorkers(db, context);

    }

    ~Coordinator() = default;

    void start() {
        // Record the allocator high-water marks after message queue setup.  The
        // final usage log emitted by start() can be compared with this baseline
        // to isolate protocol allocations from the fixed message-buffer cost.
        LOG(INFO) << "CXL HWcc usage after message queue initialization (peak usage): "
                  << HWcc->peak_usage.load() / 1024.0 / 1024.0 << " MB"
                  << " SWcc usage after message queue initialization (peak usage): "
                  << SWcc->peak_usage.load() / 1024.0 / 1024.0 << " MB";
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
        context.on_benchmark_start();
        if (gradus_hot_rebuild_thread != nullptr) {
            gradus_hot_rebuild_thread->start();
            pin_thread_to_core(gradus_hot_rebuild_thread->native_thread());
        }

        // run timeToRun seconds
        auto timeToRun = context.time_to_run, warmup = context.time_to_warmup, cooldown = context.time_to_cooldown;
        auto startTime = std::chrono::steady_clock::now();

        uint64_t total_commit = 0, total_abort_no_retry = 0, total_abort_lock = 0, total_abort_read_validation = 0,
                 total_abort_insert = 0, total_abort_delete = 0, total_abort_ownership = 0, total_access = 0,
                 total_access_with_req = 0, total_data_move_in = 0,
                 total_data_move_out = 0, total_distributed_transaction = 0, total_txn_latency = 0,
                 total_local_work_time = 0, total_local_process_time = 0, total_remote_work_time = 0,
                 total_commit_acquire_lock_time = 0, total_read_validation_time = 0,
                 total_insert_prepare_time = 0, total_commit_prepare_time = 0, total_commit_work_time = 0,
                 total_commit_write_back_time = 0, total_commit_unlock_time = 0,
                 total_commit_persistence_time = 0, total_commit_replication_time = 0,
                 total_handle_request_time = 0, total_received_messages = 0,
                 total_cxl_table_lookups = 0, total_cxl_table_hits = 0;
        int count = 0;

        do {
            std::this_thread::sleep_for(std::chrono::seconds(1));

            uint64_t n_commit = 0, n_abort_no_retry = 0, n_abort_lock = 0, n_abort_insert = 0, n_abort_delete = 0,
                     n_abort_ownership = 0, n_abort_read_validation = 0, n_distributed_transaction = 0;
            uint64_t window_txn_latency = 0;
            uint64_t window_local_work_time = 0;
            uint64_t window_local_process_time = 0;
            uint64_t window_remote_work_time = 0;
            uint64_t window_commit_acquire_lock_time = 0;
            uint64_t window_read_validation_time = 0;
            uint64_t window_insert_prepare_time = 0;
            uint64_t window_commit_prepare_time = 0;
            uint64_t window_commit_work_time = 0;
            uint64_t window_commit_write_back_time = 0;
            uint64_t window_commit_unlock_time = 0;
            uint64_t window_commit_persistence_time = 0;
            uint64_t window_commit_replication_time = 0;
            uint64_t window_handle_request_time = 0;
            uint64_t n_access = 0, n_access_with_req = 0, n_received_messages = 0,
                     n_cxl_table_lookups = 0, n_cxl_table_hits = 0;
            uint64_t n_data_move_in = 0, n_data_move_out = 0;
            for (auto i = 0u; i < workers.size(); i++) {
                auto* worker = workers[i].get();

                worker->n_failed_read_lock.store(0);
                worker->n_failed_write_lock.store(0);
                worker->n_failed_no_cmd.store(0);
                worker->n_failed_cmd_not_ready.store(0);

                n_commit += worker->n_commit.load();
                worker->n_commit.store(0);

                n_abort_no_retry += worker->n_abort_no_retry.load();
                worker->n_abort_no_retry.store(0);

                n_abort_lock += worker->n_abort_lock.load();
                worker->n_abort_lock.store(0);

                n_abort_read_validation += worker->n_abort_read_validation.load();
                worker->n_abort_read_validation.store(0);

                n_abort_insert += worker->n_abort_insert.load();
                worker->n_abort_insert.store(0);

                n_abort_delete += worker->n_abort_delete.load();
                worker->n_abort_delete.store(0);

                n_abort_ownership += worker->n_abort_ownership.load();
                worker->n_abort_ownership.store(0);

                worker->n_network_size.store(0);

                n_distributed_transaction += worker->n_distributed_transaction.load();
                worker->n_distributed_transaction.store(0);

                window_txn_latency += worker->last_window_txn_latency.load();
                worker->last_window_txn_latency.store(0);

                window_local_work_time += worker->last_window_local_work_time.load();
                worker->last_window_local_work_time.store(0);

                window_local_process_time += worker->last_window_local_process_time.load();
                worker->last_window_local_process_time.store(0);

                window_remote_work_time += worker->last_window_remote_work_time.load();
                worker->last_window_remote_work_time.store(0);

                window_commit_acquire_lock_time += worker->last_window_commit_acquire_lock_time.load();
                worker->last_window_commit_acquire_lock_time.store(0);

                window_read_validation_time += worker->last_window_read_validation_time.load();
                worker->last_window_read_validation_time.store(0);

                window_insert_prepare_time += worker->last_window_insert_prepare_time.load();
                worker->last_window_insert_prepare_time.store(0);

                window_commit_prepare_time += worker->last_window_commit_prepare_time.load();
                worker->last_window_commit_prepare_time.store(0);

                window_commit_work_time += worker->last_window_commit_work_time.load();
                worker->last_window_commit_work_time.store(0);

                window_commit_write_back_time += worker->last_window_commit_write_back_time.load();
                worker->last_window_commit_write_back_time.store(0);

                window_commit_unlock_time += worker->last_window_commit_unlock_time.load();
                worker->last_window_commit_unlock_time.store(0);

                window_commit_persistence_time += worker->last_window_commit_persistence_time.load();
                worker->last_window_commit_persistence_time.store(0);

                window_commit_replication_time += worker->last_window_commit_replication_time.load();
                worker->last_window_commit_replication_time.store(0);

                window_handle_request_time += worker->last_window_handle_request_time.load();
                worker->last_window_handle_request_time.store(0);

                n_access += worker->n_access.load();
                worker->n_access.store(0);

                n_access_with_req += worker->n_access_with_req.load();
                worker->n_access_with_req.store(0);

                n_received_messages += worker->n_received_messages.exchange(0);
                n_cxl_table_lookups += worker->n_cxl_table_lookups.exchange(0);
                n_cxl_table_hits += worker->n_cxl_table_hits.exchange(0);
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
            const auto avg_commit_acquire_lock_time =
                n_commit == 0 ? 0.0 : 1.0 * window_commit_acquire_lock_time / n_commit;
            const auto avg_read_validation_time =
                n_commit == 0 ? 0.0 : 1.0 * window_read_validation_time / n_commit;
            const auto avg_insert_prepare_time =
                n_commit == 0 ? 0.0 : 1.0 * window_insert_prepare_time / n_commit;
            const auto avg_commit_prepare_time = n_commit == 0 ? 0.0 : 1.0 * window_commit_prepare_time / n_commit;
            const auto avg_commit_work_time = n_commit == 0 ? 0.0 : 1.0 * window_commit_work_time / n_commit;
            const auto avg_commit_write_back_time_us =
                n_commit == 0 ? 0.0 : 1.0 * window_commit_write_back_time / n_commit;
            const auto avg_commit_unlock_time_us =
                n_commit == 0 ? 0.0 : 1.0 * window_commit_unlock_time / n_commit;
            const auto avg_commit_persistence_time =
                n_commit == 0 ? 0.0 : 1.0 * window_commit_persistence_time / n_commit;
            const auto avg_commit_replication_time =
                n_commit == 0 ? 0.0 : 1.0 * window_commit_replication_time / n_commit;
            const auto avg_handle_request_time =
                n_commit == 0 ? 0.0 : 1.0 * window_handle_request_time / n_commit;
            const auto avg_txn_latency = n_commit == 0 ? 0.0 : 1.0 * window_txn_latency / n_commit;
            const auto distributed_transaction_rate =
                n_commit == 0 ? 0.0 : 100.0 * n_distributed_transaction / n_commit;
            const auto access_with_req_rate =
                n_access == 0 ? 0.0 : 100.0 * n_access_with_req / n_access;

            LOG(INFO) << "commit: " << n_commit << " abort: "
                      << n_total_txn - n_commit << " (" << n_abort_no_retry << "/" << n_abort_lock << "/"
                      << n_abort_read_validation << "/" << n_abort_insert << "/" << n_abort_delete << "/"
                      << n_abort_ownership << "), abort rate: "
                      << (n_total_txn == 0 ? 0.0 : 1.0 * (n_total_txn - n_commit) / n_total_txn)
                      << ", txn latency " << avg_txn_latency << " us"
                      << ", avg local_work: " << avg_local_work_time << " us"
                      << ", avg local_process: " << avg_local_process_time << " us"
                      << ", avg message_wait: " << avg_remote_work_time << " us"
                      << ", commit acquire_lock: " << avg_commit_acquire_lock_time << " us"
                      << ", commit read_validation: " << avg_read_validation_time << " us"
                      << ", commit insert_prepare: " << avg_insert_prepare_time << " us"
                      << ", commit_prepare: " << avg_commit_prepare_time << " us"
                      << ", commit_work: " << avg_commit_work_time << " us"
                      << ", write_back: " << avg_commit_write_back_time_us << " us"
                      << ", unlock: " << avg_commit_unlock_time_us << " us"
                      << ", persistence: " << avg_commit_persistence_time << " us"
                      << ", replication: " << avg_commit_replication_time << " us"
                      << ", handle_request: " << avg_handle_request_time << " us"
                      << ", distributed_transaction: " << n_distributed_transaction << " ("
                      << distributed_transaction_rate << "%)"
                      << ", access: " << n_access << ", access_with_req: " << n_access_with_req << " ("
                      << access_with_req_rate << "%)"
                      << ", received_messages: " << n_received_messages
                      << ", cxl_table_lookups: " << n_cxl_table_lookups
                      << ", cxl_table_hits: " << n_cxl_table_hits
                      << ", data_move_in: " << n_data_move_in << ", data_move_out: " << n_data_move_out;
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
                total_distributed_transaction += n_distributed_transaction;
                total_access += n_access;
                total_access_with_req += n_access_with_req;
                total_received_messages += n_received_messages;
                total_cxl_table_lookups += n_cxl_table_lookups;
                total_cxl_table_hits += n_cxl_table_hits;
                total_data_move_in += n_data_move_in;
                total_data_move_out += n_data_move_out;
                total_txn_latency += window_txn_latency;
                total_local_work_time += window_local_work_time;
                total_local_process_time += window_local_process_time;
                total_remote_work_time += window_remote_work_time;
                total_commit_acquire_lock_time += window_commit_acquire_lock_time;
                total_read_validation_time += window_read_validation_time;
                total_insert_prepare_time += window_insert_prepare_time;
                total_commit_prepare_time += window_commit_prepare_time;
                total_commit_work_time += window_commit_work_time;
                total_commit_write_back_time += window_commit_write_back_time;
                total_commit_unlock_time += window_commit_unlock_time;
                total_commit_persistence_time += window_commit_persistence_time;
                total_commit_replication_time += window_commit_replication_time;
                total_handle_request_time += window_handle_request_time;
            }

        } while (std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - startTime).count()
                 < timeToRun);

        count = timeToRun - warmup - cooldown;
        double total_abort = total_abort_no_retry + total_abort_lock + total_abort_read_validation + total_abort_insert
                             + total_abort_delete + total_abort_ownership;
        double abort_rate = (total_commit + total_abort) == 0 ? 0.0 : (total_abort) / (total_commit + total_abort + 0.0);
        const auto average_distributed_transaction = count == 0 ? 0.0 : 1.0 * total_distributed_transaction / count;
        const auto distributed_transaction_rate =
            total_commit == 0 ? 0.0 : 100.0 * total_distributed_transaction / total_commit;
        const auto total_access_with_req_rate =
            total_access == 0 ? 0.0 : 100.0 * total_access_with_req / total_access;
        const auto received_messages_per_second =
            count == 0 ? 0.0 : 1.0 * total_received_messages / count;
        const auto cxl_table_hit_rate =
            total_cxl_table_lookups == 0 ? 0.0 : 100.0 * total_cxl_table_hits / total_cxl_table_lookups;
        const auto total_avg_local_work_time =
            total_commit == 0 ? 0.0 : 1.0 * total_local_work_time / total_commit;
        const auto total_avg_local_process_time =
            total_commit == 0 ? 0.0 : 1.0 * total_local_process_time / total_commit;
        const auto total_avg_remote_work_time =
            total_commit == 0 ? 0.0 : 1.0 * total_remote_work_time / total_commit;
        const auto total_avg_commit_acquire_lock_time =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_acquire_lock_time / total_commit;
        const auto total_avg_read_validation_time =
            total_commit == 0 ? 0.0 : 1.0 * total_read_validation_time / total_commit;
        const auto total_avg_insert_prepare_time =
            total_commit == 0 ? 0.0 : 1.0 * total_insert_prepare_time / total_commit;
        const auto total_avg_txn_latency = total_commit == 0 ? 0.0 : 1.0 * total_txn_latency / total_commit;
        const auto total_avg_commit_prepare_time =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_prepare_time / total_commit;
        const auto total_avg_commit_work_time =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_work_time / total_commit;
        const auto total_avg_commit_write_back_time_us =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_write_back_time / total_commit;
        const auto total_avg_commit_unlock_time_us =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_unlock_time / total_commit;
        const auto total_avg_commit_persistence_time =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_persistence_time / total_commit;
        const auto total_avg_commit_replication_time =
            total_commit == 0 ? 0.0 : 1.0 * total_commit_replication_time / total_commit;
        const auto total_avg_handle_request_time =
            total_commit == 0 ? 0.0 : 1.0 * total_handle_request_time / total_commit;
        LOG(INFO) << "Summary: " << "average commit: " << (count == 0 ? 0.0 : 1.0 * total_commit / count)
                  << " abort: " << (count == 0 ? 0.0 : total_abort / count) << " ("
                  << (count == 0 ? 0.0 : 1.0 * total_abort_no_retry / count) << "/"
                  << (count == 0 ? 0.0 : 1.0 * total_abort_lock / count) << "/"
                  << (count == 0 ? 0.0 : 1.0 * total_abort_read_validation / count) << "/"
                  << (count == 0 ? 0.0 : 1.0 * total_abort_insert / count) << "/"
                  << (count == 0 ? 0.0 : 1.0 * total_abort_delete / count) << "/"
                  << (count == 0 ? 0.0 : 1.0 * total_abort_ownership / count)
                  << "), abort_rate: " << abort_rate
                  << ", avg local_work: " << total_avg_local_work_time << " us"
                  << ", avg local_process: " << total_avg_local_process_time << " us"
                  << ", avg message_wait: " << total_avg_remote_work_time << " us"
                  << ", txn latency: " << total_avg_txn_latency << " us"
                  << ", distributed_transaction: " << average_distributed_transaction << " ("
                      << distributed_transaction_rate << "%)"
                  << ", access: " << total_access << ", access_with_req: " << total_access_with_req << " ("
                  << total_access_with_req_rate << "%)"
                  << ", received_messages_per_second: " << received_messages_per_second
                  << ", cxl_table_lookups: " << total_cxl_table_lookups
                  << ", cxl_table_hits: " << total_cxl_table_hits << " (" << cxl_table_hit_rate << "%)"
                  << ", data_move_in: " << total_data_move_in << ", data_move_out: " << total_data_move_out
                  << ", commit acquire_lock: " << total_avg_commit_acquire_lock_time << " us"
                  << ", commit read_validation: " << total_avg_read_validation_time << " us"
                  << ", commit insert_prepare: " << total_avg_insert_prepare_time << " us"
                  << ", commit_prepare: " << total_avg_commit_prepare_time << " us"
                  << ", commit_work: " << total_avg_commit_work_time << " us"
                  << ", write_back: " << total_avg_commit_write_back_time_us << " us"
                  << ", unlock: " << total_avg_commit_unlock_time_us << " us"
                  << ", persistence: " << total_avg_commit_persistence_time << " us"
                  << ", replication: " << total_avg_commit_replication_time << " us"
                  << ", handle_request: " << total_avg_handle_request_time << " us";

        if (gradus_hot_rebuild_thread != nullptr) {
            gradus_hot_rebuild_thread->stop();
            gradus_hot_rebuild_thread->join();
        }

        workerStopFlag.store(true);

        for (auto i = 0u; i < threads.size(); i++) {
            workers[i]->onExit();
            threads[i].join();
        }

        if (gradus_promotion_runtime != nullptr) {
            const auto promotion_stats = gradus_promotion_runtime->stats_snapshot();
            gradus_promotion_runtime->shutdown();
            LOG(INFO) << "Gradus promotion summary: promotion_count=" << promotion_stats.promotion_count
                      << " promoted_bytes=" << promotion_stats.promoted_bytes
                      << " demotion_count=" << promotion_stats.demotion_count
                      << " demoted_bytes=" << promotion_stats.demoted_bytes
                      << " local_value_accesses=" << promotion_stats.local_value_accesses
                      << " cxl_value_accesses=" << promotion_stats.cxl_value_accesses;
            context.gradus_promotion_runtime = nullptr;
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

        if (context.log_path != "" && context.wal_group_commit_time != 0
            && context.lotus_checkpoint != static_cast<int>(LotusCheckpointScheme::COW_ON_CHECKPOINT_ON_LOGGING_OFF)) {
            logger_threads[0].join();
        }

        if (context.master_logger != nullptr) {
            context.master_logger->print_sync_stats();
        }

        LOG(INFO) << "Coordinator exits.";
    }

    template <class Context> void initMessageBuffers(Context& context) {
        CHECK_GT(context.cxl_worker_group_size, 0);
        const auto transaction_group_count =
            (context.worker_num + context.cxl_worker_group_size - 1) / context.cxl_worker_group_size;
        const auto group_num_per_coordinator = transaction_group_count + 1;
        const auto public_buffer_count = context.coordinator_num * group_num_per_coordinator;
        const auto buffer_stride =
            message_buffer_storage_size(context.cxl_trans_entry_size, context.cxl_trans_entry_num);
        const auto public_storage_size = public_buffer_count * buffer_stride;

        if (id == 0) {
            public_message_storage = CXLHWccAllocator<std::byte>::allocate(public_storage_size).get();
            public_message_buffers.resize(context.coordinator_num);
            for (std::size_t coordinator = 0; coordinator < context.coordinator_num; ++coordinator) {
                auto& coordinator_buffers = public_message_buffers[coordinator];
                coordinator_buffers.reserve(group_num_per_coordinator);
                for (std::size_t group = 0; group < group_num_per_coordinator; ++group) {
                    const auto buffer_index = coordinator * group_num_per_coordinator + group;
                    auto* buffer_storage =
                        static_cast<std::byte*>(public_message_storage) + buffer_index * buffer_stride;
                    coordinator_buffers.push_back(
                        construct_message_buffer(buffer_storage, message_buffer_slots(buffer_storage),
                                                 context.cxl_trans_entry_size, context.cxl_trans_entry_num));
                }
            }
            commit_shared_data_initialization(cxl_message_buffers_root_index, public_message_storage);
        } else {
            public_message_storage = wait_and_retrieve_cxl_shared_data(cxl_message_buffers_root_index);
            public_message_buffers.resize(context.coordinator_num);
            for (std::size_t coordinator = 0; coordinator < context.coordinator_num; ++coordinator) {
                auto& coordinator_buffers = public_message_buffers[coordinator];
                coordinator_buffers.reserve(group_num_per_coordinator);
                for (std::size_t group = 0; group < group_num_per_coordinator; ++group) {
                    const auto buffer_index = coordinator * group_num_per_coordinator + group;
                    auto* buffer_storage =
                        static_cast<std::byte*>(public_message_storage) + buffer_index * buffer_stride;
                    coordinator_buffers.push_back(
                        attach_message_buffer(buffer_storage, message_buffer_slots(buffer_storage),
                                              context.cxl_trans_entry_size, context.cxl_trans_entry_num));
                }
            }
        }

        const auto private_buffer_count = context.worker_num + 1;
        private_message_storage =
            ::operator new (private_buffer_count* buffer_stride, std::align_val_t{alignof(MessageBufferControl)});
        private_message_buffers.reserve(context.worker_num + 1);
        for (std::size_t worker = 0; worker < private_buffer_count; ++worker) {
            auto* buffer_storage = static_cast<std::byte*>(private_message_storage) + worker * buffer_stride;
            private_message_buffers.push_back(
                construct_message_buffer(buffer_storage, message_buffer_slots(buffer_storage),
                                         context.cxl_trans_entry_size, context.cxl_trans_entry_num));
        }

        message_endpoints.reserve(context.worker_num + 1);
        for (std::size_t worker = 0; worker <= context.worker_num; ++worker) {
            message_endpoints.emplace_back(static_cast<HostId>(context.coordinator_id), static_cast<WorkerId>(worker),
                                           context.worker_num, context.cxl_worker_group_size, public_message_buffers,
                                           private_message_buffers);
        }
        context.message_buffers = message_endpoints.data();

        LOG(INFO) << "Coordinator " << id << (id == 0 ? " constructs " : " attaches ") << public_buffer_count
                  << " public CXL message buffers and constructs " << private_message_buffers.size()
                  << " private message buffers";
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
        if (context.protocol == "hot_occ-cold_occ") {
            initHotsetRuntimeFor<GradusHotOccColdOccHotSharedState, GradusHotOccColdOccHotRuntime>(context);
        } else if (context.protocol == "hot_occ-cold_2pl") {
            initHotsetRuntimeFor<GradusHotOccCold2PLHotSharedState, GradusHotOccCold2PLHotRuntime>(context);
        } else if (context.protocol == "hot_2pl-cold_2pl") {
            initHotsetRuntimeFor<GradusHot2PLCold2PLHotSharedState, GradusHot2PLCold2PLHotRuntime>(context);
        } else if (context.protocol == "hot_wait_die_2pl-cold_2pl") {
            initHotsetRuntimeFor<GradusHotWaitDie2PLCold2PLHotSharedState, GradusHotWaitDie2PLCold2PLHotRuntime>(context);
        }
    }

    template <class MetadataLocal, class MetadataRemote, class Database, class Context>
    void initPromotionRuntimeFor(Database& db, Context& context) {
        GradusPromotionValueSizes value_sizes{};
        const auto table_count = db.get_table_num_per_partition();
        CHECK(table_count <= value_sizes.size());
        for (std::size_t table_id = 0; table_id < table_count; ++table_id) {
            std::size_t value_size = 0;
            for (std::size_t partition_id = 0; partition_id < context.partition_num; ++partition_id) {
                auto* table = db.find_table(table_id, partition_id);
                CHECK(table != nullptr);
                if (value_size == 0) {
                    value_size = table->value_size();
                } else {
                    CHECK_EQ(value_size, table->value_size())
                        << "Gradus promotion requires one value size per table_id; table " << table_id
                        << " differs at partition " << partition_id;
                }
            }
            CHECK_GT(value_size, 0);
            value_sizes[table_id] = value_size;
        }

        GradusPromotionConfig config;
        config.host_id = context.coordinator_id;
        config.local_memory_bytes = context.gradus_promotion_local_memory_bytes;
        config.max_slots = context.gradus_promotion_max_slots;
        config.clock_scan_limit = context.gradus_promotion_clock_scan_limit;

        gradus_promotion_runtime =
            std::make_unique<GradusPromotionRuntime<MetadataLocal, MetadataRemote>>(config, value_sizes);
        context.gradus_promotion_runtime = gradus_promotion_runtime->runtime();
        LOG(INFO) << "Gradus promotion runtime in Coordinator " << id << " initialized with "
                  << config.local_memory_bytes << " local bytes and " << config.max_slots << " CLOCK slots.";
    }

    template <class Database, class Context> void initPromotionRuntime(Database& db, Context& context) {
        if (context.gradus_promotion_local_memory_bytes == 0 || context.gradus_promotion_sample_probability <= 0) {
            return;
        }
        if (context.protocol == "hot_occ-cold_occ") {
            initPromotionRuntimeFor<GradusHotOccColdOccMetadataLocal, GradusHotOccColdOccMetadataRemote>(db, context);
        } else if (context.protocol == "hot_occ-cold_2pl") {
            initPromotionRuntimeFor<GradusHotOccCold2PLMetadataLocal, GradusHotOccCold2PLMetadataRemote>(db, context);
        } else if (context.protocol == "hot_2pl-cold_2pl") {
            initPromotionRuntimeFor<GradusHot2PLCold2PLMetadataLocal, GradusHot2PLCold2PLMetadataRemote>(db, context);
        } else if (context.protocol == "hot_wait_die_2pl-cold_2pl") {
            initPromotionRuntimeFor<GradusHotWaitDie2PLCold2PLMetadataLocal,
                                    GradusHotWaitDie2PLCold2PLMetadataRemote>(db, context);
        }
    }

    template <class Database, class Context> void initHotsetRebuildThread(Database& db, Context& context) {
        if (context.gradus_hot_runtime == nullptr) {
            return;
        }
        if (context.protocol == "hot_occ-cold_occ") {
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

  private:
    void pin_thread_to_core(std::thread& t) {
        static std::atomic<uint64_t> core_id{0 + context.coordinator_id * (context.worker_num + 1)};
        LOG(INFO) << "pinned thread to core " << core_id;
        cpu_set_t cpuset;
        CPU_ZERO(&cpuset);
        CPU_SET(core_id++, &cpuset);
        int rc = pthread_setaffinity_np(t.native_handle(), sizeof(cpu_set_t), &cpuset);
        CHECK(rc == 0) << "Failed to set thread affinity, error code: " << rc;
    }

  private:
    std::size_t id;
    Context& context;
    std::atomic<bool> workerStopFlag, ioStopFlag;
    std::vector<std::shared_ptr<Worker>> workers;
    std::unique_ptr<GradusHotRebuildThreadHandle> gradus_hot_rebuild_thread;
    std::unique_ptr<GradusPromotionRuntimeHandle> gradus_promotion_runtime;
    void* public_message_storage = nullptr;
    void* private_message_storage = nullptr;
    std::vector<std::vector<MessageBuffer>> public_message_buffers;
    std::vector<MessageBuffer> private_message_buffers;
    std::vector<MessageBuffers> message_endpoints;
};
} // namespace star
