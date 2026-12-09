#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/poller.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/logger.hpp"
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <sys/types.h>
#include <unistd.h>
namespace vexio {
namespace detail {
template <std::uint32_t EventType>
struct FdAwaiter {
    explicit FdAwaiter(int fd) {
        registration_.fd_ = fd;

        if constexpr (EventType == FdRegistration::ReadEvent) {
            registration_.flags_ |= FdRegistration::ReadEvent;
        } else if (EventType == FdRegistration::WriteEvent) {
            registration_.flags_ |= FdRegistration::WriteEvent;
        } else {
            LOG_ERROR("unsupported event type");
        }
    }

    ~FdAwaiter() {
        if (loop_ != nullptr) {
            (void)loop_->poller().remove(registration_);
        }
    }

    auto await_ready() const noexcept {
        return false;
    }

    template <typename P>
    bool await_suspend(std::coroutine_handle<P> handle) {
        const auto &task = handle.promise();
        registration_.task_id_ = task.id;
        exp_ = task.loop->poller().add(registration_);
        if (!exp_) {
            return false;
        }

        loop_ = task.loop;
        return true;
    }

    Expected<> await_resume() noexcept {
        return exp_;
    }

  private:
    FdRegistration registration_{};
    Loop *loop_{nullptr};
    Expected<> exp_;
};
} // namespace detail

inline Task<Expected<size_t>> read(int fd, void *buf, size_t nbytes) {
    if (auto ready =
            co_await detail::FdAwaiter<detail::FdRegistration::ReadEvent>{fd};
        !ready) {
        co_return Unexpected{ready.error()};
    }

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

        if (auto ready =
                co_await detail::FdAwaiter<detail::FdRegistration::WriteEvent>{
                    fd};
            !ready) {
            co_return Unexpected{ready.error()};
        }
    }

    co_return written;
}
} // namespace vexio
