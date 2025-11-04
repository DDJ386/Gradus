cmake_minimum_required(VERSION 3.22)
project(tigon)

set(CMAKE_C_COMPILER clang-15)
set(CMAKE_CXX_COMPILER clang++-15)

set(CMAKE_C_COMPILER_LAUNCHER ccache)
set(CMAKE_CXX_COMPILER_LAUNCHER ccache)

set(CMAKE_C_INCLUDE_WHAT_YOU_USE iwyu)
set(CMAKE_CXX_INCLUDE_WHAT_YOU_USE iwyu)

set(CMAKE_CXX_STANDARD_REQUIRED True)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(tigon_build_options INTERFACE)

target_include_directories(tigon_build_options INTERFACE
        ${CMAKE_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc
)

target_compile_options(tigon_build_options INTERFACE
    -pthread
    -Wall -Werror -fno-omit-frame-pointer -pedantic
    -O3 -march=native -DNDEBUG -g3
    -Wno-long-long -Wno-unused-variable -Wno-unused-but-set-variable
    -Wno-unused-lambda-capture -Wno-c99-extensions
    -Wno-zero-length-array -Wno-deprecated-declarations
    -fno-inline
)

target_link_options(tigon_build_options INTERFACE
    -no-pie -fuse-ld=lld -pthread
)

target_link_libraries(tigon_build_options INTERFACE
    ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a jemalloc glog gflags
)

target_compile_features(tigon_build_options INTERFACE cxx_std_20)

# TPCC benchmark
add_executable(bench_tpcc bench_tpcc.cpp)
target_link_libraries(bench_tpcc PRIVATE tigon_build_options)

# YCSB benchmark
add_executable(bench_ycsb bench_ycsb.cpp)
target_link_libraries(bench_ycsb PRIVATE tigon_build_options)

# # SmallBank benchmark
# add_executable(bench_smallbank bench_smallbank.cpp)
# target_link_libraries(bench_smallbank misc_cpp ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a ${jemalloc_lib} glog gflags)

# # TATP benchmark
# add_executable(bench_tatp bench_tatp.cpp)
# target_link_libraries(bench_tatp misc_cpp ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a ${jemalloc_lib} glog gflags)

file(GLOB_RECURSE ALL_SOURCE_FILES *.cpp *.h)

add_custom_target(
    format
    COMMAND clang-format
    -style=file
    -i
    -sort-includes
    ${ALL_SOURCE_FILES}
)

add_executable(playground playground.cpp)
target_link_libraries(playground PRIVATE tigon_build_options)
