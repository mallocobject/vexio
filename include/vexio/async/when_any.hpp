#pragma once

#include "vexio/async/context.hpp"
#include "vexio/async/expected.hpp"
#include "vexio/async/type_traits.hpp"
#include <atomic>
#include <cassert>
#include <coroutine>
#include <cstddef>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
namespace vexio {
namespace detail {
template <typename... Awaitables>
struct WhenAny {
    using RetType = Expected<std::variant<
        typename detail::TaskTrait<Awaitables>::ExpectedRetType...>>;

    std::atomic_flag flag_{};
    std::stop_source src_;
    std::tuple<
        Expected<typename detail::TaskTrait<Awaitables>::ExpectedRetType>...>
        outs_;
    size_t winner_{sizeof...(Awaitables)};
    ResumeContext *ctx_;

    std::tuple<Awaitables...> awaitables_;

    explicit WhenAny(Awaitables &&...awaitables)
        : awaitables_(std::forward<Awaitables>(awaitables)...) {
    }

    bool await_ready() const noexcept {
        return false;
    }

    void await_suspend(std::coroutine_handle<> handle) noexcept {
        [this, handle]<size_t... Is>(std::index_sequence<Is...>,
                                     Awaitables &&...awaitables) {
            ctx_ = ResumeContext::create(
                handle,
                [](ResumeContext *ctx) {
                    auto owner = reinterpret_cast<WhenAny *>(ctx->owner);
                    if (!owner->flag_.test_and_set(std::memory_order_relaxed)) {
                        owner->winner_ =
                    }
                },
                this);
        }(std::forward<Awaitables>(awaitables_)...);

        ctx_ = ResumeContext::create(
            handle,
            [](ResumeContext *ctx) {
                auto owner = reinterpret_cast<WhenAny *>(ctx->owner);
                if (!owner->flag_.test_and_set(std::memory_order_relaxed)) {
                    owner->winner_ =
                }
            },
            this);
    }

    auto await_resume() noexcept -> RetType {
        assert(flag_.test(std::memory_order_relaxed));

        RetType result;
        ((winner_ == Is ? (void)result.emplace(std::in_place_index<Is>,
                                               std::move(std::get<Is>(outs_)))
                        : (void)0),
         ...);
    }
};

} // namespace detail

template <typename... Awaitables>
auto when_any(Awaitables &&...awaitables)
    -> Task<Expected<std::variant<
        typename detail::TaskTrait<Awaitables>::ExpectedRetType...>>> {
    static_assert(sizeof...(Awaitables) > 0);
    static_assert(((!std::is_same_v<
                       typename detail::TaskTrait<Awaitables>::ExpectedRetType,
                       std::monostate>) &&
                   ...));

    Expected<std::variant<
        typename detail::TaskTrait<Awaitables>::ExpectedRetType...>>
        result = co_await co_await detail::WhenAny{
            std::index_sequence_for<Awaitables>{},
            std::forward<Awaitables>(awaitables)...};

    co_return result;
}

} // namespace vexio