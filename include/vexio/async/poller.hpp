#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <cassert>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <sys/epoll.h>
#include <unistd.h>
#include <vector>

namespace vexio {
namespace detail {
struct FdRegistration {
    inline static constexpr std::uint32_t ReadEvent{EPOLLIN};
    inline static constexpr std::uint32_t WriteEvent{EPOLLOUT};

    int fd_{-1};
    TaskContext::TaskId task_id_{0};
    std::uint32_t flags_{0};
};
} // namespace detail

class Poller : noncopyable {
  public:
    Poller() : epfd_(::epoll_create1(0)) {
    }

    ~Poller() {
        assert(epfd_);
        ::close(epfd_);
    }

    Expected<> add(const detail::FdRegistration &event) {
        if (evs_.size() <= registered_) {
            const size_t grow = evs_.size() < 1024
                                    ? evs_.size() * 2
                                    : evs_.size() + evs_.size() / 2;
            evs_.resize(std::max<size_t>(grow, 64));
        }

        return ctl(EPOLL_CTL_ADD, event).transform([this]() { ++registered_; });
    }

    Expected<> modify(const detail::FdRegistration &event) {
        return ctl(EPOLL_CTL_MOD, event);
    }

    Expected<> remove(const detail::FdRegistration &event) {
        return ctl(EPOLL_CTL_DEL, event).transform([this]() {
            this->registered_--;
        });
    }

    auto wait(int timeout_ms)
        -> Expected<std::vector<detail::TaskContext::TaskId>> {
        std::vector<detail::TaskContext::TaskId> ready;

        if (evs_.empty()) {
            evs_.resize(64);
        }
        ready.reserve(registered_);

        const int n = ::epoll_wait(
            epfd_, evs_.data(), static_cast<int>(evs_.size()), timeout_ms);

        if (n == -1) {
            if (errno == EINTR) {
                return {};
            }
            return Unexpected{from_errno(errno)};
        } else if (n == 0) {
            return {};
        }

        for (int i = 0; i < n; i++) {
            ready.push_back(evs_[i].data.u64);
        }

        return ready;
    }

  private:
    Expected<> ctl(int op, const detail::FdRegistration &event) {
        epoll_event ev{};
        ev.events = event.flags_ | EPOLLONESHOT;
        ev.data.u64 = event.task_id_;

        if (::epoll_ctl(epfd_, op, event.fd_, &ev) == -1) {
            return Unexpected{from_errno(errno)};
        }

        return {};
    }

    int epfd_{-1};
    size_t registered_{0};
    std::vector<epoll_event> evs_;
};
} // namespace vexio
