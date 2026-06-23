#!/bin/bash

set -euo pipefail
# set -x

if [ $# != 1 ]; then
    echo "[ERROR] Wrong arguments number. Abort."
    exit 0
fi

typeset OP=$1 #set or restore

typeset SCRIPT_DIR=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
source $SCRIPT_DIR/cxl_global.sh

setup()
{
    echo "Setting up host environment..."
    sudo python3 $SCRIPT_DIR/uncore_freq.py set --freq 2400 --socket 0
    sudo python3 $SCRIPT_DIR/uncore_freq.py set --freq 800 --socket 1
    sudo python3 $SCRIPT_DIR/uncore_freq.py print
    disable_ht
    disable_ksm
    disable_numa_balancing
    disable_thp
    set_performance_mode
}

restore()
{
    echo "Restoring host environment..."
    enable_ht
    sudo python3 $SCRIPT_DIR/uncore_freq.py set --freq 2400 --socket 0
    sudo python3 $SCRIPT_DIR/uncore_freq.py set --freq 2400 --socket 1
    sudo python3 $SCRIPT_DIR/uncore_freq.py print
}

if [[ $OP == "setup" ]]; then
    setup
elif [[ $OP == "restore" ]]; then
    restore
else
    echo "Invalid operation: $OP"
    exit 1
fi