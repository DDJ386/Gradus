cmake_minimum_required(VERSION 3.22)
project(tigon)

set(CMAKE_C_COMPILER /usr/bin/clang)
set(CMAKE_CXX_COMPILER /usr/bin/clang++)

set(CMAKE_C_STANDARD 20)
set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED True)
set(CMAKE_CXX_EXTENSIONS OFF)

# Centralize build options and include paths in an INTERFACE target
add_library(tigon_build_options INTERFACE)

# include path (target-based)
target_include_directories(tigon_build_options INTERFACE
        ${CMAKE_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc
)

# compile options (target-based)
target_compile_options(tigon_build_options INTERFACE
        -pthread
        -Wall -Werror -fno-omit-frame-pointer -pedantic
        -O3 -march=native -DNDEBUG -g3
        -Wno-long-long -Wno-unused-variable -Wno-unused-but-set-variable
        -Wno-variadic-macros -Wno-unused-lambda-capture -Wno-c99-extensions
        -Wno-zero-length-array -Wno-deprecated-declarations
)

# link options (target-based)
target_link_options(tigon_build_options INTERFACE
        -O3 -march=native -no-pie -fuse-ld=lld
)

# TPCC benchmark
add_executable(bench_tpcc bench_tpcc.cpp)
file(GLOB COMMON_FILES ${CMAKE_SOURCE_DIR}/common/*.h)
target_compile_features(bench_tpcc PRIVATE cxx_std_20)
target_precompile_headers(bench_tpcc PRIVATE ${COMMON_FILES})
target_link_libraries(bench_tpcc PRIVATE tigon_build_options ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a jemalloc glog gflags)

# YCSB benchmark
add_executable(bench_ycsb bench_ycsb.cpp)
target_compile_features(bench_ycsb PRIVATE cxx_std_20)
target_precompile_headers(bench_ycsb PRIVATE ${COMMON_FILES})
target_link_libraries(bench_ycsb PRIVATE tigon_build_options ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc/libcxlalloc_static.a jemalloc glog gflags)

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