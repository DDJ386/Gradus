#! /bin/bash

typeset PWD=$( cd -- "$( dirname -- "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )
typeset VM_NUM=1
source $PWD/cxl_common.sh
typeset EXECUTABLE_FILE=$BUILD_DIR/tests/cxl/cxl_allocator_test

set -e
sync_files $EXECUTABLE_FILE /root/ $VM_NUM
for (( i=0; i < $VM_NUM; ++i ))
do
        echo ......running test on VM $i......
        ssh_command "cd /root && ./cxl_init --machine-count 16 --size $((2 ** 20 * 35)) -z && chmod +x cxl_allocator_test && ./cxl_allocator_test" $i
done

echo "CXL Allocator tests completed."