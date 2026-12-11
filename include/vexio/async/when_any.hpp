#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/task.hpp"
#include <coroutine>
#include <cstddef>
#include <exception>
#include <optional>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace vexio {
template <typename... Ts>
using WhenAnyResult = Expected<std::variant<
    std::conditional_t<std::is_void_v<Ts>, std::monostate, Ts>...>>;

namespace detail {
template <typename... Ts>
class WhenAnyAwaiter {
    using Result = WhenAnyResult<Ts...>;

    struct ForwardStop {
        std::stop_source source;

        void operator()() noexcept {
            source.request_stop();
        }
    };

  public:
    explicit WhenAnyAwaiter(Task<Expected<Ts>> &&...tasks)
        : tasks_(std::move(tasks)...) {
    }

    bool await_ready() const noexcept {
        return false;
    }

    template <typename Promise>
    bool await_suspend(std::coroutine_handle<Promise> caller) {
        const auto &parent = caller.promise();
        parent_id_ = parent.id;
        if (parent.token.stop_requested()) {
            return false;
        }
        upstream_stop_.emplace(parent.token, ForwardStop{stop_source_});

        try {
            if (!submit_children(*parent.loop,
                                 std::index_sequence_for<Ts...>{})) {
                stop_source_.request_stop();
            }
        } catch (...) {
            // Submitted tasks still borrow this awaiter until they finish.
            exception_ = std::current_exception();
            stop_source_.request_stop();
        }
        return remaining_ != 0;
    }

    Result await_resume() {
        if (exception_) {
            std::rethrow_exception(exception_);
        }
        if (!result_) {
            return Unexpected{make_error_code(Error::Cancelled)};
        }
        return std::move_if_noexcept(result_.value());
    }

  private:
    template <std::size_t... Is>
    bool submit_children(Loop &loop, std::index_sequence<Is...>) {
        return (submit_child<Is>(loop) && ...);
    }

    template <std::size_t I>
    bool submit_child(Loop &loop) {
        const auto submitted =
            submit_task(loop,
                        std::move(std::get<I>(tasks_)),
                        stop_source_.get_token(),
                        TaskCompletion{.collect = collect<I>,
                                       .result = this,
                                       .cancel = cancel<I>,
                                       .after_destroy = after_destroy<I>});
        if (!submitted) [[unlikely]] {
            result_.emplace(Unexpected{submitted.error()});
            return false;
        }
        ++remaining_;
        return true;
    }

    bool claim_winner(std::size_t index) noexcept {
        if (winner_ || stop_source_.stop_requested()) {
            return false;
        }
        winner_ = index;
        return true;
    }

    template <std::size_t I>
    static void collect(std::coroutine_handle<> frame,
                        void *destination) noexcept {
        auto &group = *static_cast<WhenAnyAwaiter *>(destination);
        if (!group.claim_winner(I)) {
            return;
        }

        using Value = std::tuple_element_t<I, std::tuple<Ts...>>;
        using Promise = typename Task<Expected<Value>>::promise_type;
        const auto handle =
            std::coroutine_handle<Promise>::from_address(frame.address());
        try {
            auto &result = handle.promise().result(); // 一定是 Expected<T>
            if (!result) {
                group.result_.emplace(Unexpected{result.error()});
            } else if constexpr (std::is_void_v<Value>) {
                group.result_.emplace(std::in_place, std::in_place_index<I>);
            } else {
                group.result_.emplace(std::in_place,
                                      std::in_place_index<I>,
                                      std::move_if_noexcept(result.value()));
            }
        } catch (...) {
            group.exception_ = std::current_exception();
        }
    }

    template <std::size_t I>
    static void cancel(void *destination) noexcept {
        auto &group = *static_cast<WhenAnyAwaiter *>(destination);
        if (group.claim_winner(I)) {
            group.result_.emplace(
                Unexpected{make_error_code(Error::Cancelled)});
        }
    }

    template <std::size_t I>
    static TaskId after_destroy(void *destination) noexcept {
        auto &group = *static_cast<WhenAnyAwaiter *>(destination);
        if (group.winner_ == I) {
            group.stop_source_.request_stop();
        }
        return --group.remaining_ == 0 ? group.parent_id_ : TaskId::null;
    }

    std::tuple<Task<Expected<Ts>>...> tasks_;
    std::stop_source stop_source_;
    std::optional<std::stop_callback<ForwardStop>> upstream_stop_;
    TaskId parent_id_{TaskId::null};
    std::size_t remaining_{0};
    std::optional<std::size_t> winner_;
    std::optional<Result> result_;
    std::exception_ptr exception_;
};
} // namespace detail

template <typename... Ts>
    requires(sizeof...(Ts) > 0)
auto when_any(Task<Expected<Ts>>... tasks)
    -> Task<WhenAnyResult<Ts...>> {
    co_return co_await detail::WhenAnyAwaiter<Ts...>{std::move(tasks)...};
}
} // namespace vexio
