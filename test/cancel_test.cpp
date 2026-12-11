#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/async/task.hpp"
#include <array>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <stdexcept>
#include <stop_token>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <unordered_set>

using namespace std::chrono_literals;

namespace {
void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
bool cancelled(const vexio::Expected<T> &result) {
    return !result &&
           result.error() == vexio::make_error_code(vexio::Error::Cancelled);
}

struct SocketPair {
    int fds[2];

    SocketPair() {
        check(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fds) == 0,
              "socketpair failed");
    }

    ~SocketPair() {
        ::close(fds[0]);
        ::close(fds[1]);
    }
};

vexio::Task<vexio::Expected<int>> mark_started(bool &started) {
    started = true;
    co_return 42;
}

void test_task_ids_are_unique_across_loops() {
    constexpr std::size_t thread_count = 4;
    constexpr std::size_t tasks_per_thread = 256;
    std::array<std::array<vexio::TaskId, tasks_per_thread>, thread_count> ids{};
    std::barrier start{static_cast<std::ptrdiff_t>(thread_count)};
    std::array<std::jthread, thread_count> threads;

    for (std::size_t i = 0; i < thread_count; ++i) {
        threads[i] = std::jthread([&start, &thread_ids = ids[i]] {
            auto &loop = vexio::Loop::current();
            bool started = false;
            start.arrive_and_wait();
            for (auto &id : thread_ids) {
                id = vexio::spawn(loop, mark_started(started));
            }
            loop.run();
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }

    std::unordered_set<vexio::TaskId> seen;
    for (const auto &thread_ids : ids) {
        for (const auto id : thread_ids) {
            check(id != vexio::TaskId::null && seen.insert(id).second,
                  "task ID is null or repeated across loops");
        }
    }
}

vexio::Task<> cancel_before_child(vexio::Loop &loop,
                                  const vexio::TaskId &id,
                                  bool &child_started) {
    check(loop.cancel(id), "running task could not request cancellation");
    check(cancelled(co_await mark_started(child_started)),
          "unstarted child did not return cancellation");
}

vexio::Task<> long_timer(vexio::Expected<> &result) {
    result = co_await vexio::sleep_for(1h);
}

vexio::Task<> read_branch(int fd, char &byte, vexio::Expected<size_t> &result) {
    result = co_await vexio::read(fd, &byte, 1);
}

vexio::Task<> write_branch(int fd, vexio::Expected<size_t> &result) {
    result = co_await vexio::write(fd, "v", 1);
}

vexio::Task<> cancel_other(vexio::Loop &loop, vexio::TaskId id) {
    check(loop.cancel(id), "could not cancel ready reader");
    co_return;
}

void test_large_first_ready_batch(vexio::Loop &loop) {
    constexpr std::size_t count = 65;
    std::array<SocketPair, count> sockets;
    std::array<char, count> bytes{};
    std::array<vexio::Expected<size_t>, count> results;
    for (std::size_t i = 0; i < count; ++i) {
        vexio::spawn(loop, read_branch(sockets[i].fds[0], bytes[i], results[i]));
    }
    loop.run_once(); // Start the parents.
    loop.run_once(); // Register the fd waits.

    for (auto &pair : sockets) {
        check(::write(pair.fds[1], "v", 1) == 1, "socket write failed");
    }
    loop.run();
    for (std::size_t i = 0; i < count; ++i) {
        check(results[i] && *results[i] == 1 && bytes[i] == 'v',
              "large ready batch lost a read");
    }
}

void test_queued_and_nested_cancellation(vexio::Loop &loop) {
    check(!loop.cancel(vexio::TaskId::null), "null task ID was cancelled");
    bool started = false;
    const auto queued = vexio::spawn(loop, mark_started(started));
    check(loop.cancel(queued), "queued task could not be cancelled");
    check(!loop.cancel(queued), "repeated cancellation was accepted");
    loop.run();
    check(!started, "cancelled root task ran");
    check(!loop.cancel(queued), "finished task could still be cancelled");

    vexio::TaskId parent = vexio::TaskId::null;
    parent = vexio::spawn(loop, cancel_before_child(loop, parent, started));
    loop.run();
    check(!started, "child of cancelled parent ran");
}

void test_timer_cancellation(vexio::Loop &loop) {
    vexio::Expected<> result;
    const auto timer = vexio::spawn(loop, long_timer(result));
    loop.run_once();
    check(loop.cancel(timer), "waiting timer could not be cancelled");
    loop.run();
    check(cancelled(result), "timer did not return cancellation");
}

vexio::Task<> consecutive_timers(bool &first_finished,
                                  vexio::Expected<> &second) {
    first_finished = (co_await vexio::sleep_for(0ns)).has_value();
    second = co_await vexio::sleep_for(1h);
}

void test_cancel_second_wait(vexio::Loop &loop) {
    bool first_finished = false;
    vexio::Expected<> second;
    const auto task =
        vexio::spawn(loop, consecutive_timers(first_finished, second));
    loop.run_once(); // Register the first timer.
    loop.run_once(); // Complete the first wait and register the second.
    check(first_finished, "first wait did not complete");
    check(loop.cancel(task), "could not cancel the second wait");
    loop.run();
    check(cancelled(second), "cancellation did not target the current wait");
}

vexio::Task<> request_stop_later(std::stop_source &source) {
    auto elapsed = co_await vexio::sleep_for(1ms);
    check(elapsed.has_value(), "stop timer did not finish");
    check(source.request_stop(), "stop request was not accepted");
}

void test_stop_source_cancellation(vexio::Loop &loop) {
    SocketPair sockets;
    std::stop_source source;
    vexio::Expected<size_t> result;
    char byte{};
    vexio::spawn(
        loop, read_branch(sockets.fds[0], byte, result), source.get_token());
    loop.run_once(); // Start the parent.
    loop.run_once(); // Register the child's fd wait.

    vexio::spawn(loop, request_stop_later(source));
    loop.run();
    check(cancelled(result), "stop source did not cancel the fd wait");
}

void test_cancel_in_ready_batch(vexio::Loop &loop) {
    SocketPair sockets;
    std::stop_source source;
    vexio::Expected<size_t> result;
    char byte{};
    vexio::spawn(
        loop, read_branch(sockets.fds[0], byte, result), source.get_token());
    loop.run_once();
    loop.run_once();

    check(::write(sockets.fds[1], "v", 1) == 1, "socket write failed");
    source.request_stop();
    loop.run();
    check(cancelled(result), "cancel and fd readiness did not resolve once");

    vexio::spawn(loop, read_branch(sockets.fds[0], byte, result));
    loop.run();
    check(result && *result == 1 && byte == 'v',
          "fd registration was not released after cancellation");
}

void test_cancel_after_io_ready(vexio::Loop &loop) {
    SocketPair sockets;
    vexio::Expected<size_t> result;
    char byte{};
    const auto reader =
        vexio::spawn(loop, read_branch(sockets.fds[0], byte, result));
    loop.run_once();
    loop.run_once();

    // The canceller is already queued when epoll makes the reader ready.
    vexio::spawn(loop, cancel_other(loop, reader));
    check(::write(sockets.fds[1], "v", 1) == 1, "socket write failed");
    loop.run();
    check(cancelled(result), "ready reader did not observe cancellation");
    check(::read(sockets.fds[0], &byte, 1) == 1 && byte == 'v',
          "reader consumed data after cancellation");
}

void test_write_cancellation(vexio::Loop &loop) {
    SocketPair sockets;
    std::array<char, 8192> fill{};
    while (::write(sockets.fds[0], fill.data(), fill.size()) > 0) {
    }
    check(errno == EAGAIN || errno == EWOULDBLOCK,
          "socket send buffer did not fill");

    vexio::Expected<size_t> result;
    const auto writer =
        vexio::spawn(loop, write_branch(sockets.fds[0], result));
    loop.run_once();
    loop.run_once();
    check(loop.cancel(writer), "blocked writer could not be cancelled");
    loop.run();
    check(cancelled(result), "blocked writer did not return cancellation");
}
} // namespace

int main() {
    test_task_ids_are_unique_across_loops();
    auto &loop = vexio::Loop::current();
    test_large_first_ready_batch(loop);
    test_queued_and_nested_cancellation(loop);
    test_timer_cancellation(loop);
    test_cancel_second_wait(loop);
    test_stop_source_cancellation(loop);
    test_cancel_in_ready_batch(loop);
    test_cancel_after_io_ready(loop);
    test_write_cancellation(loop);
}
