# add_executable(test main.cpp catch_amalgamated.cpp)

add_executable(test task_test.cpp)

target_link_libraries(test PRIVATE vexio::vexio)

target_compile_definitions(test PRIVATE
LOG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/logs/")