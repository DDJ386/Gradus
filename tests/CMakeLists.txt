# Tests CMakeLists

add_executable(cxl_allocator_test cxl_allocator_test.cpp)
# Link to the global build options and dependencies
target_link_libraries(cxl_allocator_test PRIVATE tigon_build_options)

add_executable(cxl_mpscringbuffer_test cxl_mpscringbuffer_test.cpp)
# Link to the global build options and dependencies
target_link_libraries(cxl_mpscringbuffer_test PRIVATE tigon_build_options)