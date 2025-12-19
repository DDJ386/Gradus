#! /bin/bash

typeset PWD=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
echo ${BASH_SOURCE[0]}
source $PWD/cxl_common.sh
typeset EXECUTABLE_FILE=$BUILD_DIR/tests/cxl/cxl_mpscringbuffer_test

typeset VM_NUM=3
sync_files $EXECUTABLE_FILE /root/ $VM_NUM

set -e


ssh_command "./cxl_init --machine-count 16 --size $((2 ** 20 * 35)) -z" 0
ssh_command "./cxl_recover_meta --tot_machines 16" 1
ssh_command "./cxl_recover_meta --tot_machines 16" 2

ssh_command "./cxl_mpscringbuffer_test Producer 0" 0 2>&1 > /dev/null &
PID1=$!

sleep 0.5

ssh_command "./cxl_mpscringbuffer_test Producer 1" 1 2>&1 > /dev/null &
PID2=$!

sleep 0.5

ssh_command "./cxl_mpscringbuffer_test Consumer 2" 2 &
PID3=$!

RET1=0
RET2=0
RET3=0
# Wait for processes to finish and capture exit codes
wait $PID1 || RET1=$?
wait $PID2 || RET2=$?
wait $PID3 || RET3=$?

if [ $RET1 -ne 0 ] || [ $RET2 -ne 0 ] || [ $RET3 -ne 0 ]; then
    echo "Test failed. Producer1: $RET1, Producer2: $RET2, Consumer: $RET3"
    exit 1
fi

echo "CXL Memory tests completed."