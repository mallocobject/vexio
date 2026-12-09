#pragma once

#include "rbtree.hpp"
#include "vexio/async/context.hpp"
#include "vexio/async/poller.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <chrono>
#include <coroutine>
#include <vector>

namespace vexio {
namespace detail {
struct TimerTask : public RbTree<TimerTask>::NodeType {
    using TimePoint = std::chrono::steady_clock::time_point;

    TimePoint expire_time_;
    ResumeContext *ctx_;

    TimerTask(TimePoint expire_time, ResumeContext *ctx)
        : expire_time_(expire_time), ctx_(ctx) {
    }

    bool operator<(const TimerTask &other) const noexcept {
        if (expire_time_ == other.expire_time_) {
            return ctx_->handle < other.ctx_->handle;
        }

        return expire_time_ < other.expire_time_;
    }
};
} // namespace detail

class Loop : noncopyable {
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using ms = std::chrono::milliseconds;

  public:
    static Loop &loop() {
        thread_local Loop instance;
        return instance;
    }

    Poller &poller() noexcept {
        return poller_;
    }

    void call_after(Duration duration, ResumeContext *ctx) {
        const Clock::time_point now = Clock::now();
        const Clock::duration room = Clock::time_point::max() - now;
        const Clock::duration want =
            std::chrono::duration_cast<Clock::duration>(duration);
        call_at(now + std::min(want, room), ctx);
    }

    void run_once() {
        LOG_DEBUG("run once");

        int timeout_ms = -1;

        if (!timer_tree_.empty()) {
            timeout_ms =
                std::max(static_cast<int>(std::chrono::ceil<ms>(
                                              timer_tree_.front().expire_time_ -
                                              Clock::now())
                                              .count()),
                         0);
        }

        std::vector<ResumeContext *> ready_queue;
        if (auto exp = poller_.wait(timeout_ms)) {
            ready_queue = std::move(exp.value());
        } else {
            LOG_ERROR("error happened: {}", exp.error().message());
        }

        auto now = Clock::now();

        while (!timer_tree_.empty()) {
            auto &timer = timer_tree_.front();
            if (timer.expire_time_ > now) {
                break;
            }

            ready_queue.push_back(timer.ctx_);

            // auto erase self from timer_tree_
            delete &timer;
        }

        for (auto resume_ctx : ready_queue) {
            resume_ctx->fn(resume_ctx);
        }
    }

  private:
    Loop() = default;

    void call_at(TimePoint expire_time, ResumeContext *ctx) {
        auto *timer = new detail::TimerTask{expire_time, ctx};
        timer_tree_.insert(*timer);
    }

    Poller poller_{};
    RbTree<detail::TimerTask> timer_tree_;
};
} // namespace vexio