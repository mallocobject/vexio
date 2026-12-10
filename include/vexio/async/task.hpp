#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <cassert>
#include <coroutine>
#include <exception>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <type_traits>
#include <utility>
#include <variant>

#define co_awaits co_await co_await

namespace vexio {
template <typename T>
class Task;

namespace detail {
template <typename T>
Expected<Loop::TaskId>
submit_task(Loop &loop,
            Task<T> &&task,
            std::stop_token token,
            TaskCompletion completion);

template <typename T>
inline constexpr bool is_expected_result = false;

template <typename T>
inline constexpr bool is_expected_result<Expected<T>> = true;

struct TaskPromiseBase : public TaskContext {
    std::exception_ptr ep_{nullptr};

    constexpr auto initial_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    constexpr auto final_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    auto unhandled_exception() noexcept {
        ep_ = std::current_exception();
        assert(ep_);
    }
};

template <typename T = void>
struct TaskPromise final : public TaskPromiseBase {
    auto get_return_object() noexcept -> Task<T>;

    template <typename Awaitable>
    decltype(auto) await_transform(Awaitable &&awaitable) noexcept {
        if constexpr (is_expected_result<std::remove_cvref_t<Awaitable>>) {
            static_assert(is_expected_result<T>,
                          "co_await Expected requires Task<Expected<T>>");
            return ExpectedAwaiter<Awaitable>{
                std::forward<Awaitable>(awaitable)};
        } else {
            return std::forward<Awaitable>(awaitable);
        }
    }

    template <typename U>
        requires std::is_constructible_v<T, U>
    void return_value(U &&val) {
        val_.emplace(std::forward<U>(val));
    }

    template <typename Self>
    auto &&result(this Self &&self) {
        if (self.ep_) [[unlikely]] {
            std::rethrow_exception(self.ep_);
        }
        VEXIO_ASSERT(self.val_.has_value(), "has no value!");

        return std::forward<Self>(self).val_.value();
    }

    std::optional<T> val_{std::nullopt};

  private:
    template <typename Result>
    struct ExpectedAwaiter {
        Result &&result;

        bool await_ready() const noexcept {
            return result.has_value();
        }

        void await_suspend(
            std::coroutine_handle<TaskPromise> caller) const noexcept {
            auto &promise = caller.promise();
            promise.val_.emplace(std::unexpect, result.error());
            // Loop collects the error and destroys the suspended frame.
            promise.loop->mark_short_circuited(promise.id);
        }

        decltype(auto) await_resume() const noexcept {
            return *std::forward<Result>(result);
        }
    };
};

template <>
struct TaskPromise<void> final : public TaskPromiseBase {
    auto get_return_object() noexcept -> Task<void>;

    constexpr void return_void() const noexcept {
    }

    void result() const {
        if (ep_) [[unlikely]] {
            std::rethrow_exception(ep_);
        }
    }
};
} // namespace detail

template <typename T = void>
class [[nodiscard]] Task : noncopyable {
  public:
    using promise_type = detail::TaskPromise<T>;

    Task() = default;
    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    Task(Task &&other) noexcept
        : handle_(std::exchange(other.handle_, nullptr)) {
    }

    Task &operator=(Task &&other) noexcept {
        if (&other != this) {
            if (handle_) {
                handle_.destroy();
            }
            handle_ = std::exchange(other.handle_, nullptr);
        }

        return *this;
    }

    auto operator co_await() && {
        return TaskAwaiter{release()};
    }

  private:
    friend promise_type;
    friend Expected<Loop::TaskId>
    detail::submit_task<T>(Loop &,
                           Task<T> &&,
                           std::stop_token,
                           detail::TaskCompletion);

    explicit Task(std::coroutine_handle<promise_type> handle)
        : handle_(handle) {
    }

    detail::CoroutineFrame release() noexcept {
        const auto handle = std::exchange(handle_, nullptr);
        return detail::CoroutineFrame{handle.address()};
    }

    static Expected<Loop::TaskId>
    submit(Loop &loop,
           detail::CoroutineFrame frame,
           std::stop_token token,
           detail::TaskCompletion completion) {
        if (!frame) [[unlikely]] {
            return Unexpected{make_error_code(Error::EmptyTask)};
        }
        auto handle =
            std::coroutine_handle<promise_type>::from_address(frame.get());
        return loop.submit(std::move(frame), handle.promise(), std::move(token),
                           completion);
    }

    struct TaskAwaiter {
        using Result = std::conditional_t<std::is_void_v<T>, std::monostate, T>;

        explicit TaskAwaiter(detail::CoroutineFrame frame) noexcept
            : frame_(std::move(frame)) {
        }

        auto await_ready() const noexcept -> bool {
            return false;
        }

        template <typename P>
        bool await_suspend(std::coroutine_handle<P> caller) {
            auto &parent = caller.promise();
            const auto submitted =
                submit(*parent.loop, std::move(frame_), parent.token,
                       detail::TaskCompletion{collect, this, parent.id, cancel});
            if (!submitted) [[unlikely]] {
                if constexpr (detail::is_expected_result<T>) {
                    result_.emplace(Unexpected{submitted.error()});
                    return false;
                } else {
                    throw std::logic_error(submitted.error().message());
                }
            }
            return true;
        }

        T await_resume() {
            if (exception_) {
                std::rethrow_exception(exception_);
            }
            if constexpr (!std::is_void_v<T>) {
                return std::move_if_noexcept(result_.value());
            }
        }

      private:
        static void cancel(void *destination) noexcept {
            auto &awaiter = *static_cast<TaskAwaiter *>(destination);
            const auto error = make_error_code(Error::Cancelled);
            if constexpr (detail::is_expected_result<T>) {
                awaiter.result_.emplace(Unexpected{error});
            } else {
                try {
                    throw std::system_error(error);
                } catch (...) {
                    awaiter.exception_ = std::current_exception();
                }
            }
        }

        static void collect(std::coroutine_handle<> frame,
                            void *destination) noexcept {
            auto &awaiter = *static_cast<TaskAwaiter *>(destination);
            auto handle = std::coroutine_handle<promise_type>::from_address(
                frame.address());
            auto &promise = handle.promise();
            try {
                if constexpr (std::is_void_v<T>) {
                    promise.result();
                } else {
                    awaiter.result_.emplace(
                        std::move_if_noexcept(promise.result()));
                }
            } catch (...) {
                awaiter.exception_ = std::current_exception();
            }
        }

        detail::CoroutineFrame frame_;
        std::optional<Result> result_;
        std::exception_ptr exception_;
    };

    std::coroutine_handle<promise_type> handle_{nullptr};
};

template <typename T>
Expected<Loop::TaskId>
detail::submit_task(Loop &loop,
                    Task<T> &&task,
                    std::stop_token token,
                    TaskCompletion completion) {
    return Task<T>::submit(loop, task.release(), std::move(token), completion);
}

// Submit a detached task on the loop's owner thread. Task-body exceptions
// propagate from Loop::run() or Loop::run_once().
template <typename T>
[[nodiscard]] Expected<Loop::TaskId>
try_spawn(Loop &loop, Task<T> task, std::stop_token token = {}) {
    using Promise = typename Task<T>::promise_type;
    const auto collect = [](std::coroutine_handle<> frame, void *) {
        const auto handle =
            std::coroutine_handle<Promise>::from_address(frame.address());
        if (const auto &error = handle.promise().ep_; error) {
            std::rethrow_exception(error);
        }
    };
    return detail::submit_task(loop,
                               std::move(task),
                               std::move(token),
                               detail::TaskCompletion{collect});
}

template <typename T>
Loop::TaskId spawn(Loop &loop, Task<T> task, std::stop_token token = {}) {
    const auto submitted = try_spawn(loop, std::move(task), std::move(token));
    if (!submitted) [[unlikely]] {
        throw std::logic_error(submitted.error().message());
    }
    return *submitted;
}

template <typename T>
inline auto detail::TaskPromise<T>::get_return_object() noexcept -> Task<T> {
    return Task<T>{std::coroutine_handle<TaskPromise>::from_promise(*this)};
}

inline auto
detail::TaskPromise<void>::get_return_object() noexcept -> Task<void> {
    return Task<void>{std::coroutine_handle<TaskPromise>::from_promise(*this)};
}
} // namespace vexio
