# Gradus UC and WC experiments

Run as the normal benchmark user on an isolated Linux 5.15 x86-64 test machine with matching kernel headers, NUMA node 2, sudo and module loading enabled. The updated driver has been compile-tested. Loading a new kernel module carries a risk of system instability.

    ./scripts/run_gradus_uc.sh --check
    ./scripts/run_gradus_uc.sh --rounds 1
    ./scripts/run_gradus_uc.sh

The first command only builds the kernel module and bench_ycsb. The second runs one trial per workload and mode. The third runs three trials. To run only the original and the fully optimized variants, use the following command.

    ./scripts/run_gradus_uc.sh --rounds 1 --modes original uc-opt wc-opt

| Default mode | SWCC memory | Hotset calculation | Cold publication |
| --- | --- | --- | --- |
| original | WB | original | original |
| uc | UC-minus | shared, paused | commit |
| uc-local | UC-minus | DRAM, background | commit |
| uc-opt | UC-minus | DRAM, background | ownership handoff |
| wc-opt | WC | DRAM, background | ownership handoff |

The comparison between uc and uc-local includes both moving hotset data into DRAM and computing the replacement in the background. The background phase uses the retained slot IDs to plan new assignments. Only after workers quiesce does the rebuild thread move replicas, look up inserted rows and publish new metadata. Cold writeback requires EXCLUSIVE ownership and publishes dirty values on downgrade, invalidation and promotion to hot. Hot writes still publish before unlock. The experiment uses volatile YCSB data and does not provide persistence or crash recovery.

The script loads the driver with a read-only wc parameter per device mode, checks that parameter, grants the current user access, probes shared reads and writes at three cxlalloc offsets, then unloads the driver before changing memory type. It leaves an already loaded device alone. If interrupted, check for remaining benchmark processes and verify that the module unloaded. The runner requires exclusive use of the benchmark heap and removes /dev/shm/cxl_pod-* before each trial.

The device uses a sparse 96 GiB mapping because cxlalloc uses offsets starting at 0, 32 and 64 GiB. Pages are allocated in 1 MiB groups on NUMA node 2 up to 8 GiB and stay pinned until unload. Ensure sufficient memory for the device, shared heap and DRAM replicas. The probe verifies shared offsets. The effective PAT type requires separate platform verification. The driver applies the same requested memory type to both the kernel direct map and the user mapping. This local DRAM test cannot reproduce CXL fabric latency or demonstrate clean writeback protection on a particular device.

The default YCSB RMW workload uses 8 processes with 3 workers each, 24 partitions of 100000 keys, Zipf 0.99, 100% cross-partition, 50% or 100% reads and 15 seconds including 5 seconds warmup. The runner reverses mode order on alternate rounds. It writes host logs, trials.csv and summary.csv under results/logs/ycsb/swcc-<timestamp>. Negative change_vs_original_pct indicates a throughput drop. Mean pause in trials.csv covers every rebuild including warmup.

For functional testing on ordinary cacheable shared memory, use the following command.

    python3 -m scripts.run_gradus_swcc --rounds 1 --modes original copy copy-local copy-opt

Replica allocation can be selected with --gradus_replica_allocator=malloc (default) or --gradus_replica_allocator=arena. Arena mode uses one thread-local bump pointer over 2 MiB malloc chunks, falling back to a larger dedicated chunk for unusually large records. It performs no per-replica free and does not reuse holes. Chunks are returned to the OS only when each benchmark host process exits. This intentionally measures a low-allocation-overhead upper-bound experiment, with unbounded resident memory over the lifetime of a process.

WB allocator comparison:

    python3 -m scripts.run_gradus_swcc --rounds 3 --modes original copy-opt copy-opt-arena

For UC/WC, the mode matrix also accepts uc-arena, uc-local-arena, uc-opt-arena, and wc-opt-arena. Do not combine arena variants with long workloads until peak host memory is checked.

Matched WC-opt versus Tigon comparison for the same 30 MiB HCR and YCSB topology:

    ./scripts/run_gradus_uc.sh --rounds 3 --modes wc-opt tigon --hcr-size-mib 30 --hotset-window-ms 120000 --warmup-seconds 135 --run-seconds 195

The 30 MiB HCR is non-binding for 2.4 million YCSB records at the experiment's 8-byte-per-record budget convention. The runner sets Gradus hotset capacity to HCR bytes divided by 8 and gives Tigon the same byte budget. Tigon runs without the UC/WC module. `--run-seconds` is the total process duration, including warmup, so this command measures 60 seconds after the 135-second warmup. The 120-second hotset window leaves time after the initial Gradus hotset build, which can pause workers while creating a large HCR, and avoids another rebuild during measurement. The test covers 50% and 100% reads, 100% cross-partition access, Zipf 0.99, 8 hosts, 3 workers per host, and 24 partitions. It takes about 39 minutes for three rounds, plus build and setup time.
