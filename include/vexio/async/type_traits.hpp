#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/task.hpp"
#include <type_traits>
#include <variant>
namespace vexio {
namespace detail {
template <typename T>
struct TaskTrait;

template <typename U>
struct TaskTrait<Task<U>> {
    using RetType = U;
    using ExpectedRetType = std::monostate;
};

template <typename V>
struct TaskTrait<Task<Expected<V>>> {
    using RetType = Expected<V>;
    using ExpectedRetType = V;
};

static_assert(std::is_same_v<TaskTrait<Task<int>>::RetType, int>);
static_assert(
    std::is_same_v<TaskTrait<Task<Expected<int>>>::RetType, Expected<int>>);
static_assert(
    std::is_same_v<TaskTrait<Task<Expected<int>>>::ExpectedRetType, int>);
} // namespace detail
} // namespace vexio