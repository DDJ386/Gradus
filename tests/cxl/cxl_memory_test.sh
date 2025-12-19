#! /bin/bash

typeset PWD=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
echo ${BASH_SOURCE[0]}
source $PWD/cxl_common.sh
typeset EXECUTABLE_FILE=$BUILD_DIR/tests/cxl/cxl_memory_test

typeset VM_NUM=2
sync_files $EXECUTABLE_FILE /root/ $VM_NUM

set -e

ssh_command "./cxl_init --machine-count 16 --size $((2 ** 20 * 35)) -z" 0
ssh_command "./cxl_recover_meta --tot_machines 16" 1

ssh_command "./cxl_memory_test Producer" 0 &
PID1=$!

sleep 0.5

ssh_command "./cxl_memory_test Consumer" 1 &
PID2=$!

RET1=0
RET2=0
# Wait for processes to finish and capture exit codes
wait $PID1 || RET1=$?
wait $PID2 || RET2=$?

if [ $RET1 -ne 0 ] || [ $RET2 -ne 0 ]; then
    echo "Test failed. Producer: $RET1, Consumer: $RET2"
    exit 1
fi

echo "CXL Memory tests completed."