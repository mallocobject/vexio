#include "catch_amalgamated.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <iostream>
#include <print>
#include <type_traits>

using namespace std::chrono_literals;

TEST_CASE() {
    // set_log_path(LOG_PATH, "vexio", 100 * 1000 * 1000, 3s, 1024);
    set_log_threshold(vexio::LogLevel::TRACE);

    LOG_TRACE("hello world");
    LOG_DEBUG("hello world");
    LOG_INFO("hello world");
    LOG_WARN("hello world");
    LOG_ERROR("hello world");
    LOG_FATAL("hello world");
}

class Task : vexio::noncopyable {
  public:
    Task() = default;
    ~Task() = default;

    Task(Task &&);
    Task &operator=(Task &&);
};

TEST_CASE() {
    STATIC_CHECK(std::is_default_constructible_v<Task>);
    STATIC_CHECK_FALSE(std::is_copy_constructible_v<Task>);
    STATIC_CHECK_FALSE(std::is_copy_assignable_v<Task>);
    STATIC_CHECK(std::is_move_constructible_v<Task>);
    STATIC_CHECK(std::is_move_assignable_v<Task>);
}

TEST_CASE() {
    vexio::detail::TaskPromise<int> tp;

    tp.return_value(65);
    CHECK(tp.result() == 65);

    vexio::detail::TaskPromise<> tp2;

    tp2.return_void();
    tp2.result();

    STATIC_CHECK(std::is_lvalue_reference_v<decltype(tp.result())>);
    STATIC_CHECK(std::is_rvalue_reference_v<decltype(std::move(tp).result())>);
}
