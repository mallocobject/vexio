#pragma once

#include <cstdint>
#include <stop_token>

namespace vexio {
class Loop;

namespace detail {
struct TaskContext {
    using TaskId = std::uint64_t;

    Loop *loop{nullptr};
    TaskId id{0};
    std::stop_token token;
};
} // namespace detail
} // namespace vexio
