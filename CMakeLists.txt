cmake_minimum_required(VERSION 3.22)

if("${CMAKE_SOURCE_DIR}" STREQUAL "${CMAKE_BINARY_DIR}")
  message(FATAL_ERROR "In-source builds are not allowed.")
endif()

project(tigon)

enable_testing()

set(CMAKE_C_COMPILER clang-15)
set(CMAKE_CXX_COMPILER clang++-15)

set(CMAKE_CXX_STANDARD_REQUIRED True)
set(CMAKE_CXX_EXTENSIONS OFF)

find_program(CCACHE "ccache")
if(CCACHE)
    set(CMAKE_C_COMPILER_LAUNCHER ${CCACHE})
    set(CMAKE_CXX_COMPILER_LAUNCHER ${CCACHE})
endif(CCACHE)

add_library(tigon_build_options INTERFACE)

target_include_directories(tigon_build_options INTERFACE
        ${CMAKE_SOURCE_DIR}
        ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc
)

target_sources(tigon_build_options INTERFACE
    ${CMAKE_SOURCE_DIR}/core/Context.cpp
)

target_compile_options(tigon_build_options INTERFACE
    -march=native
    -Wall -pedantic
    -Wno-unused-variable -Wno-unused-but-set-variable
    -Wno-unused-lambda-capture -Wno-c99-extensions
    -Wno-zero-length-array
    -fno-omit-frame-pointer
)

if (CMAKE_BUILD_TYPE STREQUAL "Debug")
    target_compile_options(tigon_build_options INTERFACE -O0 -g3 -fno-inline -fno-omit-frame-pointer)
elseif( CMAKE_BUILD_TYPE STREQUAL "Release")
    target_compile_options(tigon_build_options INTERFACE -O2 -g3 -DNDEBUG)
endif()

target_link_options(tigon_build_options INTERFACE
    -no-pie -fuse-ld=lld -pthread
)

# thread
find_package(Threads REQUIRED)

# glog
find_library(glog_lib NAMES glog REQUIRED)

# gflags
find_library(gflags_lib NAMES gflags REQUIRED)

# pkg-config
find_package(PkgConfig REQUIRED)

# jemalloc
pkg_check_modules(jemalloc REQUIRED IMPORTED_TARGET jemalloc)

# profiler
find_library(profiler profiler REQUIRED)

# cxlalloc
find_library(cxlalloc NAMES cxlalloc_static PATHS ${CMAKE_SOURCE_DIR}/dependencies/cxlalloc NO_DEFAULT_PATH)

target_link_libraries(
    tigon_build_options
    INTERFACE
        ${profiler}
        ${cxlalloc}
        ${glog_lib}
        ${gflags_lib}
        PkgConfig::jemalloc
        Threads::Threads
)
target_compile_features(tigon_build_options INTERFACE cxx_std_20)

# TPCC benchmark
add_executable(bench_tpcc bench_tpcc.cpp)
target_link_libraries(bench_tpcc PRIVATE tigon_build_options)

# YCSB benchmark
add_executable(bench_ycsb bench_ycsb.cpp)
target_link_libraries(bench_ycsb PRIVATE tigon_build_options)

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

add_subdirectory(tests)
