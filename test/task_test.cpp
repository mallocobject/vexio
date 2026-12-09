#include "vexio/async/expected.hpp"
#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/logger.hpp"
#include <chrono>
#include <cstddef>
#include <iostream>
#include <system_error>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;

enum class Error : int {
    Empty = -1,
    Success = 0,
};

inline const std::error_category &error_category() {
    static const struct : std::error_category {
        const char *name() const noexcept override {
            return "NetXCoreError";
        }

        std::string message(int ev) const override {
            switch (static_cast<Error>(ev)) {
                using enum Error;
            case Empty:
                return "Empty value";
            default:
                return "Unknown core error";
            }
        }
    } instance;
    return instance;
}

vexio::Task<vexio::Expected<int>> task3() {
    // co_return std::unexpected{
    //     std::error_code{static_cast<int>(Error::Empty), error_category()}};
    co_return 42;
}

vexio::Task<vexio::Expected<int>> task2() {
    int a = co_await co_await task3();
    std::cout << "when happen error, need skip" << std::endl;
    std::cout << a << std::endl;

    co_return a;
}

vexio::Task<vexio::Expected<>> task1() {
    auto task = task2();
    auto exp = co_await task;

    LOG_DEBUG("Task2 has finished: {}", task.handle().done());

    auto _ = exp.transform_error([](std::error_code ec) {
        LOG_ERROR("{}", ec.message());
        return ec;
    });

    co_await vexio::sleep_for(2s);

    std::cout << "finish" << std::endl;
}

vexio::Task<> sleep_task3() {
    LOG_INFO("sleep_task3 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await vexio::sleep_for(3s);
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    LOG_INFO("sleep_task3 end: {}", delta_time);
}

vexio::Task<> sleep_task2() {
    LOG_INFO("sleep_task2 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await vexio::sleep_for(2s);
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    LOG_INFO("sleep_task2 end: {}", delta_time);
}

vexio::Task<> sleep_task1() {
    LOG_INFO("sleep_task1 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await sleep_task2();
    co_await sleep_task3();
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    LOG_INFO("sleep_task1 end: {}", delta_time);
}

int main() {
    auto task2 = sleep_task1().take();
    task2.resume();
    // auto task3 = sleep_task3().take();
    // task3.resume();
    while (true) {
        vexio::Loop::loop().run_once();
        std::this_thread::sleep_for(500ms);
    }
}