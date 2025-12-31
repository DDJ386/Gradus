add_executable(cxl_allocator_test cxl_allocator_test.cpp)
target_link_libraries(cxl_allocator_test PRIVATE tigon_build_options)
add_test(
    NAME cxl_allocator_test
    COMMAND /home/ddj/tigon/tests/cxl/cxl_allocator_test.sh
)

add_executable(cxl_memory_test cxl_memory_test.cpp)
target_link_libraries(cxl_memory_test PRIVATE tigon_build_options)
add_test(
    NAME cxl_memory_test
    COMMAND /home/ddj/tigon/tests/cxl/cxl_memory_test.sh
)

add_executable(cxl_mpscringbuffer_test cxl_mpscringbuffer_test.cpp)
target_link_libraries(cxl_mpscringbuffer_test PRIVATE tigon_build_options)
add_test(
    NAME cxl_mpscringbuffer_test
    COMMAND /home/ddj/tigon/tests/cxl/cxl_mpscringbuffer_test.sh
)

add_executable(cxl_btree_olc_table_test cxl_btree_olc_table_test.cpp)
target_link_libraries(cxl_btree_olc_table_test PRIVATE tigon_build_options)
add_test(
    NAME cxl_btree_olc_table_test
    COMMAND /home/ddj/tigon/tests/cxl/cxl_btree_olc_table_test.sh
)

add_custom_target(cxl_tests)
add_dependencies(cxl_tests
    cxl_allocator_test
    cxl_memory_test
    cxl_mpscringbuffer_test
)