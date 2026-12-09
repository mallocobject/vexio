#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/poller.hpp"
#include "vexio/async/task.hpp"
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <stop_token>
#include <sys/types.h>
#include <unistd.h>
namespace vexio {
namespace detail {
struct CurrentStopToken {
    bool await_ready() const noexcept {
        return false;
    }

    template <typename P>
    bool await_suspend(std::coroutine_handle<P> handle) noexcept {
        token_ = handle.promise().token;
        return false;
    }

    std::stop_token await_resume() const noexcept {
        return token_;
    }

  private:
    std::stop_token token_;
};

template <std::uint32_t EventType>
struct FdAwaiter {
    static_assert(EventType == FdRegistration::ReadEvent ||
                  EventType == FdRegistration::WriteEvent);

    explicit FdAwaiter(int fd) : fd_(fd) {
    }

    auto await_ready() const noexcept {
        return false;
    }

    template <typename P>
    bool await_suspend(std::coroutine_handle<P> handle) {
        const auto &task = handle.promise();
        return task.loop->wait_for_fd(
            task, FdRegistration{fd_, {}, EventType | EPOLLONESHOT}, result_);
    }

    Expected<> await_resume() noexcept {
        return result_;
    }

  private:
    int fd_;
    Expected<> result_;
};
} // namespace detail

inline Task<Expected<size_t>> read(int fd, void *buf, size_t nbytes) {
    const auto token = co_await detail::CurrentStopToken{};
    for (;;) {
        if (auto ready =
                co_await detail::FdAwaiter<detail::FdRegistration::ReadEvent>{
                    fd};
            !ready) {
            co_return Unexpected{ready.error()};
        }
        if (token.stop_requested()) {
            co_return Unexpected{make_error_code(Error::Cancelled)};
        }

        const ssize_t n = ::read(fd, buf, nbytes);
        if (n >= 0) {
            co_return static_cast<size_t>(n);
        }

        if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
            co_return Unexpected{from_errno(errno)};
        }
    }
}

inline Task<Expected<size_t>> write(int fd, const void *buf, size_t nbytes) {
    const auto token = co_await detail::CurrentStopToken{};
    const char *data = reinterpret_cast<const char *>(buf);
    size_t written = 0;

    while (written < nbytes) {
        if (token.stop_requested()) {
            co_return Unexpected{make_error_code(Error::Cancelled)};
        }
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
