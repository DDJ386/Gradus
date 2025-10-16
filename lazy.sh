#!/bin/bash
ACTION=$1
BENCH=TPCC
PROTOCOL=TwoPLPasha
HOST_NUM=2
HOST_CPUS=5
WORKER_NUM=3
QUERY_TYPE="mixed"
REMOTE_NEWORDER_PERC=10
REMOTE_PAYMENT_PERC=15
USE_CXL_TRANS=1
USE_OUTPUT_THREAD=0
ENABLE_MIGRATION_OPTIMIZATION=1
MIGRATION_POLICY=Clock
WHEN_TO_MOVE_OUT=OnDemand
HW_CC_BUDGET=200000000
ENABLE_SCC=1
SCC_MECH=WriteThrough
PRE_MIGRATE=None
TIME_TO_RUN=15
TIME_TO_WARMUP=5
LOGGING_TYPE=BLACKHOLE
EPOCH_LEN=20000
MODEL_CXL_SEARCH=0
GATHER_OUTPUTS=0

function clean {
    sudo ./emulation/kill_vms.sh
}

function start_vm {
    ./emulation/start_vms.sh --using-old-img --cxl 0 $HOST_CPUS $HOST_NUM 1 1 && ./scripts/setup.sh VMS $HOST_NUM && ./scripts/run.sh COMPILE_SYNC $HOST_NUM
}

function sync_file {
    ./scripts/run.sh COMPILE_SYNC $HOST_NUM
}

function run {
    ./scripts/run.sh $BENCH $PROTOCOL $HOST_NUM $WORKER_NUM $QUERY_TYPE $REMOTE_NEWORDER_PERC $REMOTE_PAYMENT_PERC $USE_CXL_TRANS $USE_OUTPUT_THREAD $ENABLE_MIGRATION_OPTIMIZATION $MIGRATION_POLICY $WHEN_TO_MOVE_OUT $HW_CC_BUDGET $ENABLE_SCC $SCC_MECH $PRE_MIGRATE $TIME_TO_RUN $TIME_TO_WARMUP $LOGGING_TYPE $EPOCH_LEN $MODEL_CXL_SEARCH $GATHER_OUTPUTS
}

source scripts/utilities.sh

function connect {
    VM_PORT=$(expr 10022 + $1)
    PORT=$(expr 2234 + $1)
    ssh root@127.0.0.1 -p $VM_PORT -L $PORT:127.0.0.1:2345 -N -f
    if [ $BENCH = "TPCC" ]; then
        gdb build/bench_tpcc -ex "target remote 127.0.0.1:$PORT" -ex "layout src" -ex "break bench_tpcc.cpp:137" -ex "break Executor::start" -ex "break Manager::coordinator_start" -ex "continue"
    elif [ $BENCH = "YCSB" ]; then
        gdb build/bench_ycsb -ex "target remote 127.0.0.1:$PORT"
    else
        echo "Unknown benchmark: $BENCH"
        exit 1
    fi
}

if [ $ACTION = "CLEAN" ]; then
    clean
    exit 0
fi

if [ $ACTION = "RESTART_VM" ]; then
    start_vm
    exit 0
fi

if [ $ACTION = "RUN" ]; then
    run
    exit 0
fi

if [ $ACTION = "SYNC_FILE" ]; then
    sync_file
    exit 0
fi

if [ $ACTION = "RESTART_AND_RUN" ]; then
    clean && start_vm && run
    exit 0
fi

if [ $ACTION = "CONNECT" ]; then
    connect $2
    exit 0
fi
