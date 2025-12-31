add_executable(btree_olc_test btree_olc_test.cpp)
target_link_libraries(btree_olc_test PRIVATE tigon_build_options)

add_test(
    NAME btree_olc_test
    COMMAND $<TARGET_FILE:btree_olc_test>
)

add_custom_target(btree_olc_tests)
add_dependencies(btree_olc_tests
    btree_olc_test
)
