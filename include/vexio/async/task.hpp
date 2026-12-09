#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <cassert>
#include <coroutine>
#include <exception>
#include <expected>
#include <format>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace vexio {
template <typename T>
class Task;

namespace detail {
struct TaskPromiseBase {
    struct TaskFinalAwaiter {
        constexpr auto await_ready() const noexcept -> bool {
            return false;
        }

        template <typename T>
        auto await_suspend(std::coroutine_handle<T> callee) const noexcept
            -> std::coroutine_handle<> {
            if (callee.promise().caller_) {
                return callee.promise().caller_;
            } else {
                if (callee.promise().ep_) [[unlikely]] {
                    try {
                        std::rethrow_exception(callee.promise().ep_);
                    } catch (const std::exception &ec) {
                        VEXIO_ASSERT(
                            false,
                            std::format("catch exception: {}", ec.what()));
                    } catch (...) {
                        VEXIO_ASSERT(false, "catch unknown exception");
                    }
                }
            }
            callee.destroy();

            return std::noop_coroutine();
        }

        // never be called
        constexpr void await_resume() const noexcept {
        }
    };

    std::coroutine_handle<> caller_{nullptr};
    std::exception_ptr ep_{nullptr};

    constexpr auto initial_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    constexpr auto final_suspend() const noexcept -> TaskFinalAwaiter {
        return {};
    }

    auto unhandled_exception() noexcept {
        ep_ = std::move(std::current_exception());
        assert(ep_);
    }

    template <typename U>
    auto await_transform(Task<U> &task) {
        return task.operator co_await();
    }

    template <typename U>
    auto await_transform(Task<U> &&task) {
        return std::move(task).operator co_await();
    }

    template <typename A>
    auto await_transform(A &&a) noexcept -> A {
        return std::forward<A>(a);
    }
};

template <typename T = void>
struct TaskPromise final : public TaskPromiseBase {
    using TaskPromiseBase::await_transform;

    auto get_return_object() noexcept -> Task<T>;

    template <typename U>
        requires std::is_assignable_v<T &, U>
    void return_value(U &&val) {
        val_ = std::forward<U>(val);
    }

    template <typename Self>
    auto &&result(this Self &&self) {
        if (self.ep_) [[unlikely]] {
            std::rethrow_exception(self.ep_);
        }
        VEXIO_ASSERT(self.val_.has_value(), "has no value!");

        return std::forward<Self>(self).val_.value();
    }

    template <typename U>
    auto await_transform(Expected<U> exp) {
        struct {
            Expected<U> exp_{};

            bool await_ready() const noexcept {
                return exp_.has_value();
            }

            auto
            await_suspend(std::coroutine_handle<TaskPromise> handle) noexcept
                -> std::coroutine_handle<> {
                handle.promise().return_value(
                    Unexpected{std::move(exp_.error())});

                if (handle.promise().caller_) {
                    return handle.promise().caller_;
                }

                LOG_ERROR("{}", exp_.error().message());
                handle.destroy();

                return std::noop_coroutine();
            }

            U await_resume() noexcept {
                if constexpr (!std::is_same_v<U, void>) {
                    return std::move(exp_.value());
                }
            }
        } awaiter{std::move(exp)};

        return awaiter;
    }

    std::optional<T> val_{std::nullopt};
};

template <>
struct TaskPromise<void> final : public TaskPromiseBase {
    using TaskPromiseBase::await_transform;

    auto get_return_object() noexcept -> Task<void>;

    constexpr void return_void() const noexcept {
    }

    void result() const {
        if (ep_) [[unlikely]] {
            std::rethrow_exception(ep_);
        }
    }

    template <typename U>
    auto await_transform(Expected<U> exp) {
        struct {
            Expected<U> exp_{};

            bool await_ready() const noexcept {
                return exp_.has_value();
            }

            auto
            await_suspend(std::coroutine_handle<TaskPromise> handle) noexcept
                -> std::coroutine_handle<> {
                if (handle.promise().caller_) {
                    return handle.promise().caller_;
                }

                LOG_ERROR("{}", exp_.error().message());

                handle.destroy();

                return std::noop_coroutine();
            }

            U await_resume() noexcept {
                if constexpr (!std::is_same_v<U, void>) {
                    return std::move(exp_.value());
                }
            }
        } awaiter{std::move(exp)};

        return awaiter;
    }
};
} // namespace detail

template <typename T = void>
class [[nodiscard]] Task : noncopyable {
  public:
    using promise_type = detail::TaskPromise<T>;

    Task() = default;
    explicit Task(std::coroutine_handle<promise_type> handle)
        : handle_(handle) {
    }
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

    template <typename Self>
    auto operator co_await(this Self &&self) noexcept {
        return Awaitable<std::is_lvalue_reference_v<Self>>{self.handle_};
    }

    auto take() -> std::coroutine_handle<promise_type> {
        if (!handle_) [[unlikely]] {
            throw std::logic_error("handle is nullptr!");
        }

        return std::exchange(handle_, nullptr);
    }

    auto handle() const noexcept -> std::coroutine_handle<promise_type> {
        return handle_;
    }

    void resume() const {
        handle_.resume();
    }

  private:
    template <bool lvalue>
    struct Awaitable {
        std::coroutine_handle<promise_type> callee_{nullptr};

        Awaitable(std::coroutine_handle<promise_type> callee) noexcept
            : callee_(callee) {
        }

        auto await_ready() const noexcept -> bool {
            return !callee_ || callee_.done();
        }

        template <typename P>
        auto await_suspend(std::coroutine_handle<P> caller)
            -> std::coroutine_handle<> {
            callee_.promise().caller_ = caller;
            return callee_;
        }

        decltype(auto) await_resume() {
            if (!this->callee_) [[unlikely]] {
                throw std::logic_error("handle is nullptr");
            }

            if constexpr (lvalue || std::is_same_v<T, void>) {
                return this->callee_.promise().result();
            } else {
                return std::move(this->callee_.promise().result());
            }
        }
    };

    std::coroutine_handle<promise_type> handle_{nullptr};
};

template <typename T>
inline auto detail::TaskPromise<T>::get_return_object() noexcept -> Task<T> {
    return Task<T>{std::coroutine_handle<TaskPromise>::from_promise(*this)};
}

inline auto
detail::TaskPromise<void>::get_return_object() noexcept -> Task<void> {
    return Task<void>{std::coroutine_handle<TaskPromise>::from_promise(*this)};
}
} // namespace vexio