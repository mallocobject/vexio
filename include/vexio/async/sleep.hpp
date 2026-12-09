#pragma once

#include "vexio/async/loop.hpp"
#include <chrono>
#include <coroutine>
#include <utility>
namespace vexio {
namespace detail {
template <typename Dura>
struct TimerAwaiter {
    Dura duration_;

    explicit TimerAwaiter(Dura duration) : duration_(duration) {
    }

    auto await_ready() const noexcept {
        return false;
    }

    template <typename P>
    void await_suspend(std::coroutine_handle<P> handle) {
        const auto &task = handle.promise();
        task.loop->call_after(duration_, task.id);
    }

    void await_resume() noexcept {
    }
};
} // namespace detail

template <typename Rep, typename Period>
inline auto sleep_for(std::chrono::duration<Rep, Period> duration) {
    return detail::TimerAwaiter{std::move(duration)};
}
} // namespace vexio
