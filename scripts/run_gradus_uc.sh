#!/usr/bin/env bash
# Run from a normal user account. Only module/device management needs sudo.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ ${1:-} == --help ]]; then
    echo "Usage: $0 [--check | --rounds N] [--output DIRECTORY]"
    exit 0
fi
if [[ -e /sys/module/gradus_uc || -e /dev/gradus_uc ]]; then
    echo "gradus_uc already exists. Refusing to replace or unload another run's device." >&2
    exit 1
fi
if [[ $(cat /proc/sys/kernel/modules_disabled) != 0 ]]; then
    echo "Kernel module loading is disabled." >&2
    exit 1
fi
build=$(mktemp -d)
cleanup() {
    rm -rf -- "$build"
}
trap cleanup EXIT
cp dependencies/kernel_module/gradus_uc/{Makefile,gradus_uc.c} "$build/"
make -C "/lib/modules/$(uname -r)/build" M="$build" modules
if [[ ! -f build/CMakeCache.txt ]]; then
    cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -G Ninja
fi
cmake --build build --target bench_ycsb -j4
if [[ ${1:-} == --check ]]; then
    echo "Build passed. No module loaded or benchmark started."
    exit 0
fi
if pgrep -x 'bench_(ycsb|tpcc|smallbank|tatp)' >/dev/null; then
    echo "Another benchmark is running. Shared heap left untouched." >&2
    exit 1
fi
python3 -u -m scripts.run_gradus_swcc "$@" --module "$build/gradus_uc.ko"
