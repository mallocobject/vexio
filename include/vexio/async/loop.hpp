#pragma once

#include "vexio/async/poller.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <chrono>
#include <coroutine>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <unordered_map>
#include <utility>

namespace vexio {
template <typename T>
class Task;

namespace detail {
struct CoroutineFrameDeleter {
    void operator()(void *address) const noexcept {
        std::coroutine_handle<>::from_address(address).destroy();
    }
};

using CoroutineFrame = std::unique_ptr<void, CoroutineFrameDeleter>;

struct TaskCompletion {
    void (*collect)(std::coroutine_handle<>, void *);
    void *result{nullptr};
    TaskContext::TaskId parent{0};
};
} // namespace detail

class Loop : noncopyable {
    template <typename T>
    friend class Task;

    using TaskId = detail::TaskContext::TaskId;
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using Milliseconds = std::chrono::milliseconds;

    enum class TaskState { Ready, Running, Waiting };

    struct TaskRecord {
        detail::CoroutineFrame frame;
        detail::TaskCompletion completion;
        TaskState state{TaskState::Ready};
        TaskId next_ready{0};
    };

  public:
    static Loop &current() {
        thread_local Loop instance;
        return instance;
    }

    Poller &poller() noexcept {
        return poller_;
    }

    void call_after(Duration duration, TaskId id) {
        const auto now = Clock::now();
        const auto delay =
            std::clamp(duration, Duration::zero(), TimePoint::max() - now);
        timers_.emplace(now + delay, id);
    }

    void run() {
        do {
            run_once();
        } while (!tasks_.empty());
    }

    void run_once() {
        if (this != &current()) {
            throw std::logic_error("drive the event loop on its own thread");
        }
        if (resuming_) {
            throw std::logic_error(
                "a running task cannot drive its event loop");
        }
        if (tasks_.empty()) {
            return;
        }

        int timeout_ms = -1;
        if (ready_head_ != 0) {
            timeout_ms = 0;
        } else if (!timers_.empty()) {
            const auto delay = std::chrono::ceil<Milliseconds>(
                timers_.begin()->first - Clock::now());
            timeout_ms = static_cast<int>(
                std::clamp(delay,
                           Milliseconds::zero(),
                           Milliseconds{std::numeric_limits<int>::max()})
                    .count());
        }

        if (auto exp = poller_.wait(timeout_ms)) {
            for (TaskId id : *exp) {
                make_ready(id);
            }
        } else {
            LOG_ERROR("error happened: {}", exp.error().message());
        }

        const auto now = Clock::now();
        while (!timers_.empty() && timers_.begin()->first <= now) {
            const auto timer = timers_.begin();
            const auto id = timer->second;
            timers_.erase(timer);
            make_ready(id);
        }

        // Jobs submitted during this batch run after the next I/O poll.
        const TaskId last = ready_tail_;
        while (ready_head_ != 0) {
            const TaskId id = ready_head_;
            auto &task = tasks_.at(id);
            ready_head_ = std::exchange(task.next_ready, 0);
            if (ready_head_ == 0) {
                ready_tail_ = 0;
            }
            run_task(id, task);
            if (id == last) {
                break;
            }
        }
    }

  private:
    Loop() = default;

    void submit(detail::CoroutineFrame frame,
                detail::TaskContext &context,
                std::stop_token token,
                detail::TaskCompletion completion) {
        if (this != &current()) {
            throw std::logic_error("submit tasks on the event loop's thread");
        }
        if (next_task_id_ == 0) [[unlikely]] {
            throw std::overflow_error("task IDs exhausted");
        }

        const auto id = next_task_id_++;
        auto task =
            tasks_.emplace(id, TaskRecord{std::move(frame), completion});
        context = {this, id, std::move(token)};
        enqueue(id, task.first->second);
    }

    void enqueue(TaskId id, TaskRecord &task) {
        task.state = TaskState::Ready;
        if (ready_tail_ != 0) {
            tasks_.at(ready_tail_).next_ready = id;
        } else {
            ready_head_ = id;
        }
        ready_tail_ = id;
    }

    void make_ready(TaskId id) {
        auto task = tasks_.find(id);
        if (task != tasks_.end() && task->second.state == TaskState::Waiting) {
            enqueue(id, task->second);
        }
    }

    void run_task(TaskId id, TaskRecord &task) {
        task.state = TaskState::Running;
        const auto handle =
            std::coroutine_handle<>::from_address(task.frame.get());
        resuming_ = true;
        handle.resume();
        resuming_ = false;

        if (!handle.done()) {
            task.state = TaskState::Waiting;
            return;
        }

        auto finished = tasks_.extract(id);
        auto &completed = finished.mapped();
        completed.completion.collect(handle, completed.completion.result);
        completed.frame.reset();
        make_ready(completed.completion.parent);
    }

    Poller poller_{};
    std::multimap<TimePoint, TaskId> timers_;
    std::unordered_map<TaskId, TaskRecord> tasks_;
    TaskId next_task_id_{1};
    TaskId ready_head_{0};
    TaskId ready_tail_{0};
    bool resuming_{false};
};
} // namespace vexio
