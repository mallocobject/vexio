#pragma once

#include "vexio/async/context.hpp"
#include "vexio/async/expected.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/logger.hpp"
#include <cassert>
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <sys/types.h>
#include <unistd.h>
namespace vexio {
namespace detail {
template <uint32_t EventType>
struct EventAwaiter {
    EventContext event_{};

    explicit EventAwaiter(int fd) {
        event_.fd_ = fd;

        if constexpr (EventType == EventContext::ReadEvent) {
            event_.flags_ |= EventContext::ReadEvent;
        } else if (EventType == EventContext::WriteEvent) {
            event_.flags_ |= EventContext::WriteEvent;
        } else {
            LOG_ERROR("unsupported event type");
        }
    }

    ~EventAwaiter() {
        (void)Loop::loop().poller().unregister_event(event_);
    }

    auto await_ready() const noexcept {
        return false;
    }

    bool await_suspend(std::coroutine_handle<> handle) noexcept {
        event_.ctx_ = ResumeContext::create(handle);
        exp_ = Loop::loop().poller().register_event(event_);
        return exp_.has_value();
    }

    Expected<> await_resume() noexcept {
        delete event_.ctx_;
        event_.ctx_ = nullptr;
        return exp_;
    }

  private:
    Expected<> exp_;
};
} // namespace detail

inline Task<Expected<size_t>> read(int fd, void *buf, size_t nbytes) {
    co_await co_await detail::EventAwaiter<EventContext::ReadEvent>{fd};

    const ssize_t n = ::read(fd, buf, nbytes);

    if (n < 0) {
        co_return Unexpected{from_errno(errno)};
    }

    co_return static_cast<size_t>(n);
}

inline Task<Expected<size_t>> write(int fd, const void *buf, size_t nbytes) {
    const char *data = reinterpret_cast<const char *>(buf);
    size_t written = 0;

    while (written < nbytes) {
        const ssize_t n = ::write(fd, data + written, nbytes - written);

        if (n > 0) {
            written += static_cast<size_t>(n);
            continue;
        }

        if (n == 0) {
            co_return Unexpected{from_errno(EIO)};
        }

        if (errno == EINTR) {
            continue;
        }

        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            co_return Unexpected{from_errno(errno)};
        }

        co_await co_await detail::EventAwaiter<EventContext::WriteEvent>{fd};
    }

    co_return written;
}
} // namespace vexio