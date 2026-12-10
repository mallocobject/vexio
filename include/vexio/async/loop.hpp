#pragma once

#include "vexio/async/poller.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <cassert>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

namespace vexio {
template <typename T>
class Task;

namespace detail {
template <std::uint32_t EventType>
struct FdAwaiter;

template <typename Dura>
struct TimerAwaiter;

template <typename T>
struct TaskPromise;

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
    void (*cancel)(void *) noexcept {nullptr};
    TaskContext::TaskId (*after_destroy)(void *) noexcept {nullptr};
};
} // namespace detail

class Loop : noncopyable {
  public:
    using TaskId = detail::TaskContext::TaskId;

  private:
    template <typename T>
    friend class Task;
    template <typename T>
    friend struct detail::TaskPromise;
    template <std::uint32_t EventType>
    friend struct detail::FdAwaiter;
    template <typename Dura>
    friend struct detail::TimerAwaiter;

    using WaitId = detail::WaitId;
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using Milliseconds = std::chrono::milliseconds;
    using Timers = std::multimap<TimePoint, WaitId>;

    enum class TaskState { Ready, Running, Waiting, ShortCircuited };

    struct ForwardStop {
        Loop &loop;
        TaskId id;
        std::stop_source source;

        void operator()() noexcept {
            // Stop callbacks execute on the thread requesting the stop.
            if (&Loop::current() != &loop) {
                std::terminate();
            }
            loop.request_stop(id, source);
        }
    };

    struct TaskRecord {
        TaskRecord(detail::CoroutineFrame handle,
                   detail::TaskCompletion on_completion)
            : frame(std::move(handle)), completion(on_completion) {
        }

        detail::CoroutineFrame frame;
        detail::TaskCompletion completion;
        std::stop_source stop_source;
        std::optional<std::stop_callback<ForwardStop>> upstream_stop;
        TaskState state{TaskState::Ready};
        TaskId next_ready{0};
        WaitId active_wait{};
        bool started{false};
    };

    struct WaitRecord {
        TaskId task;
        Expected<> *result;
        std::variant<detail::FdRegistration, Timers::iterator> registration;
    };

  public:
    static Loop &current() {
        thread_local Loop instance;
        return instance;
    }

    bool cancel(TaskId id) {
        if (this != &current()) [[unlikely]] {
            throw std::logic_error("cancel tasks on the event loop's thread");
        }

        auto task = tasks_.find(id);
        if (task == tasks_.end()) {
            return false;
        }

        return request_stop(id, task->second.stop_source);
    }

    void run() {
        do {
            run_once();
        } while (!tasks_.empty());
    }

    void run_once() {
        if (this != &current()) [[unlikely]] {
            throw std::logic_error("drive the event loop on its own thread");
        }
        if (running_) [[unlikely]] {
            throw std::logic_error("the event loop is already running");
        }
        if (tasks_.empty()) {
            return;
        }

        struct ResetRunning {
            bool &running;
            ~ResetRunning() {
                running = false;
            }
        };

        running_ = true;
        const ResetRunning reset_running{running_};

        cancel_pending_waits();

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

        auto events = poller_.wait(timeout_ms);
        if (!events) [[unlikely]] {
            throw std::system_error(events.error(), "epoll_wait");
        }
        for (WaitId id : *events) {
            complete_wait(id, {});
        }

        const auto now = Clock::now();
        while (!timers_.empty() && timers_.begin()->first <= now) {
            complete_wait(timers_.begin()->second, {});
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

    TaskId submit(detail::CoroutineFrame frame,
                  detail::TaskContext &context,
                  std::stop_token token,
                  detail::TaskCompletion completion) {
        if (this != &current()) [[unlikely]] {
            throw std::logic_error("submit tasks on the event loop's thread");
        }
        if (next_task_id_ == 0) [[unlikely]] {
            throw std::overflow_error("task IDs exhausted");
        }

        // Each live task can enqueue at most one cancellation. Entries for
        // retired tasks can remain in the queue until the next poll.
        const auto needed = pending_cancellations_.size() + tasks_.size() + 1;
        const auto capacity = pending_cancellations_.capacity();
        if (needed > capacity) {
            pending_cancellations_.reserve(
                std::max(needed, capacity + capacity / 2));
        }

        const auto id = next_task_id_++;
        auto entry = tasks_.try_emplace(id, std::move(frame), completion).first;
        auto &task = entry->second;
        context = {this, id, task.stop_source.get_token()};
        if (token.stop_possible()) {
            task.upstream_stop.emplace(
                std::move(token), ForwardStop{*this, id, task.stop_source});
        }
        enqueue(id, task);
        return id;
    }

    bool wait_for_fd(const detail::TaskContext &context,
                     detail::FdRegistration registration,
                     Expected<> &result) {
        if (context.token.stop_requested()) {
            result = Unexpected{make_error_code(Error::Cancelled)};
            return false;
        }

        auto &task = tasks_.at(context.id);
        const WaitId id = allocate_wait_id();
        registration.wait_id_ = id;

        if (result = poller_.add(registration); !result) {
            return false;
        }

        waits_.emplace(id, WaitRecord{context.id, &result, registration}).first;

        task.active_wait = id;

        return true;
    }

    bool wait_for_timer(const detail::TaskContext &context,
                        Duration duration,
                        Expected<> &result) {
        if (context.token.stop_requested()) {
            result = Unexpected{make_error_code(Error::Cancelled)};
            return false;
        }

        auto &task = tasks_.at(context.id);
        const WaitId id = allocate_wait_id();
        const auto now = Clock::now();
        const auto delay =
            std::clamp(duration, Duration::zero(), TimePoint::max() - now);
        auto timer = timers_.emplace(now + delay, id);

        waits_.emplace(id, WaitRecord{context.id, &result, timer});

        task.active_wait = id;

        return true;
    }

    WaitId allocate_wait_id() {
        if (next_wait_id_ == 0) [[unlikely]] {
            throw std::overflow_error("wait IDs exhausted");
        }
        return static_cast<WaitId>(next_wait_id_++);
    }

    bool request_stop(TaskId id, std::stop_source &source) noexcept {
        if (!source.request_stop()) {
            return false;
        }
        assert(pending_cancellations_.size() <
               pending_cancellations_.capacity());
        pending_cancellations_.push_back(id);
        return true;
    }

    void cancel_pending_waits() {
        for (TaskId id : pending_cancellations_) {
            const auto task = tasks_.find(id);
            if (task != tasks_.end() && task->second.active_wait != WaitId{}) {
                complete_wait(task->second.active_wait,
                              Unexpected{make_error_code(Error::Cancelled)});
            }
        }
        pending_cancellations_.clear();
    }

    void complete_wait(WaitId id, Expected<> result) {
        auto wait = waits_.extract(id);
        if (wait.empty()) {
            return;
        }

        auto &record = wait.mapped();
        if (auto *fd =
                std::get_if<detail::FdRegistration>(&record.registration)) {
            (void)poller_.remove(*fd);
        } else {
            timers_.erase(std::get<Timers::iterator>(record.registration));
        }

        auto &task = tasks_.at(record.task);
        assert(task.state == TaskState::Waiting && task.active_wait == id);
        task.active_wait = {};
        *record.result = std::move(result);
        enqueue(record.task, task);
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
        if (id == 0) {
            return;
        }

        auto task = tasks_.find(id);
        if (task != tasks_.end() && task->second.state == TaskState::Waiting) {
            enqueue(id, task->second);
        }
    }

    void mark_short_circuited(TaskId id) noexcept {
        auto &task = tasks_.at(id);
        assert(task.state == TaskState::Running &&
               task.active_wait == WaitId{});
        task.state = TaskState::ShortCircuited;
    }

    void run_task(TaskId id, TaskRecord &task) {
        if (!task.started && task.stop_source.stop_requested()) {
            // The promise has no result until the coroutine body has run.
            finish_task(id, {});
            return;
        }

        task.started = true;
        task.state = TaskState::Running;
        const auto handle =
            std::coroutine_handle<>::from_address(task.frame.get());
        handle.resume();

        if (!handle.done() && task.state != TaskState::ShortCircuited) {
            task.state = TaskState::Waiting;
            return;
        }

        finish_task(id, handle);
    }

    void finish_task(TaskId id, std::coroutine_handle<> handle) {
        auto finished = tasks_.extract(id);
        auto &completed = finished.mapped();
        const auto &completion = completed.completion;
        completed.upstream_stop.reset();
        if (handle) {
            completion.collect(handle, completion.result);
        } else if (completion.cancel) {
            completion.cancel(completion.result);
        }
        completed.frame.reset();

        const auto parent = completion.after_destroy
                                ? completion.after_destroy(completion.result)
                                : completion.parent;
        make_ready(parent);
    }

    detail::Poller poller_{};
    // The queue outlives the stop callbacks stored in tasks_.
    std::vector<TaskId> pending_cancellations_;
    Timers timers_;
    std::unordered_map<TaskId, TaskRecord> tasks_;
    std::unordered_map<WaitId, WaitRecord> waits_;
    TaskId next_task_id_{1};
    std::uint64_t next_wait_id_{1};
    TaskId ready_head_{0};
    TaskId ready_tail_{0};
    bool running_{false};
};
} // namespace vexio
