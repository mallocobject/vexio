#pragma once

#include "vexio/async/context.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <coroutine>
#include <utility>
namespace vexio {
namespace detail {
template <typename Dura>
struct SleepAwaiter {
    Dura duration_;
    ResumeContext *ctx_;

    explicit SleepAwaiter(Dura duration) : duration_(duration) {
    }

    auto await_ready() const noexcept {
        return false;
    }

    void await_suspend(std::coroutine_handle<> handle) noexcept {
        ctx_ = ResumeContext::create(handle);
        Loop::loop().call_after(std::move(duration_), ctx_);
    }

    void await_resume() noexcept {
        delete ctx_;
        ctx_ = nullptr;
    }
};
} // namespace detail

template <typename Rep, typename Period>
inline auto sleep_for(std::chrono::duration<Rep, Period> duration) {
    return detail::SleepAwaiter{std::move(duration)};
}
} // namespace vexio