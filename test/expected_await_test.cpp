#include "vexio/async/sleep.hpp"
#include "vexio/vexio.hpp"
#include <chrono>
#include <memory>
#include <stdexcept>
#include <system_error>
#include <utility>

using namespace std::chrono_literals;

namespace {
void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

struct FrameGuard {
    bool &destroyed;

    ~FrameGuard() {
        destroyed = true;
    }
};

struct BranchState {
    bool continued{false};
    bool destroyed{false};
};

vexio::Task<vexio::Expected<>> await_ready_values(bool &finished) {
    vexio::Expected<int> value{7};
    auto &reference = co_await value;
    reference = 9;
    const auto &const_reference = co_await std::as_const(value);
    check(&reference == &const_reference && const_reference == 9,
          "co_await did not preserve the Expected lvalue");
    co_await vexio::Expected<>{};
    finished = true;
    co_return vexio::Expected<>{};
}

vexio::Task<vexio::Expected<std::unique_ptr<int>>> make_value() {
    co_return std::make_unique<int>(42);
}

vexio::Task<vexio::Expected<int>> await_child_value() {
    auto value = co_awaits make_value();
    co_return *value;
}

vexio::Task<vexio::Expected<int>> fail(BranchState &state,
                                      std::error_code error) {
    const FrameGuard guard{state.destroyed};
    co_await vexio::Expected<>{vexio::Unexpected{error}};
    state.continued = true;
    co_return 0;
}

vexio::Task<vexio::Expected<int>> return_failure(std::error_code error) {
    co_return vexio::Unexpected{error};
}

vexio::Task<vexio::Expected<>>
forward_failure(BranchState &parent, vexio::Task<vexio::Expected<int>> child) {
    const FrameGuard guard{parent.destroyed};
    (void)co_await co_await std::move(child);
    parent.continued = true;
    co_return vexio::Expected<>{};
}

vexio::Task<vexio::Expected<>> wait_indefinitely(BranchState &state) {
    const FrameGuard guard{state.destroyed};
    co_await co_await vexio::sleep_for(1h);
    state.continued = true;
    co_return vexio::Expected<>{};
}

vexio::Task<> test_short_circuit() {
    const auto value = co_await await_child_value();
    check(value && *value == 42, "double co_await lost a move-only result");

    const auto error = std::make_error_code(std::errc::permission_denied);
    BranchState ordinary_return;
    const auto forwarded =
        co_await forward_failure(ordinary_return, return_failure(error));
    check(!forwarded && forwarded.error() == error &&
              !ordinary_return.continued && ordinary_return.destroyed,
          "double co_await did not short circuit after a normal error return");

    BranchState child;
    BranchState parent;
    const auto result = co_await forward_failure(parent, fail(child, error));
    check(!result && result.error() == error, "short circuit changed the error");
    check(!child.continued && !parent.continued,
          "a short-circuited task continued executing");
    check(child.destroyed && parent.destroyed,
          "short-circuited frames outlived their awaiting task");

    BranchState winner;
    BranchState loser;
    const auto race = co_await vexio::when_any(
        wait_indefinitely(loser), fail(winner, error));
    check(!race && race.error() == error && !winner.continued,
          "when_any did not collect the short-circuited winner's error");
    check(winner.destroyed && loser.destroyed && !loser.continued,
          "when_any did not clean up both short-circuited branches");
}
} // namespace

int main() {
    auto &loop = vexio::Loop::current();
    bool finished = false;
    vexio::spawn(loop, await_ready_values(finished));
    loop.run_once();
    check(finished, "awaiting a successful Expected suspended the task");
    vexio::spawn(loop, test_short_circuit());
    loop.run();
}
