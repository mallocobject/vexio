# add_executable(test main.cpp catch_amalgamated.cpp)

add_executable(test expected_await_test.cpp)

target_link_libraries(test PRIVATE vexio::vexio)

target_compile_definitions(test PRIVATE
LOG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/logs/")

find_package(Threads REQUIRED)
add_executable(cancel_test cancel_test.cpp)
target_link_libraries(cancel_test PRIVATE vexio::vexio Threads::Threads)

add_executable(when_any_test when_any_test.cpp)
target_link_libraries(when_any_test PRIVATE vexio::vexio)

add_executable(expected_await_test expected_await_test.cpp)
target_link_libraries(expected_await_test PRIVATE vexio::vexio)

add_executable(logger_test logger_test.cpp)
target_link_libraries(logger_test PRIVATE vexio::vexio Threads::Threads)
