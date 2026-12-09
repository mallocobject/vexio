#pragma once

#include "vexio/async/context.hpp"
#include "vexio/async/expected.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <cassert>
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <expected>
#include <sys/epoll.h>
#include <unistd.h>
#include <vector>

namespace vexio {
class Poller : noncopyable {
  public:
    Poller() : epfd_(::epoll_create1(0)) {
    }

    ~Poller() {
        assert(epfd_);
        ::close(epfd_);
    }

    Expected<> register_event(const EventContext &event) {
        return ctl(EPOLL_CTL_ADD, event).transform([this]() {
            this->registered_++;
            if (evs_.size() < registered_) {
                const size_t grow =
                    evs_.size() < 1024 ? evs_.size() * 2
                                       : static_cast<size_t>(evs_.size() * 1.5);
                evs_.resize(std::max<size_t>(grow, 64));
            }
        });
    }

    Expected<> modify_event(const EventContext &event) {
        return ctl(EPOLL_CTL_MOD, event);
    }

    Expected<> unregister_event(const EventContext &event) {
        return ctl(EPOLL_CTL_DEL, event).transform([this]() {
            this->registered_--;
        });
    }

    auto wait(int timeout_ms) -> Expected<std::vector<ResumeContext *>> {
        std::vector<ResumeContext *> ready;

        if (evs_.empty()) {
            evs_.resize(64);
        }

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
            ready.push_back(
                reinterpret_cast<ResumeContext *>(evs_[i].data.ptr));
        }

        return ready;
    }

  private:
    Expected<> ctl(int op, const EventContext &event) {
        epoll_event ev{};
        ev.events = event.flags_ | EPOLLONESHOT;
        ev.data.ptr = reinterpret_cast<void *>(event.ctx_);

        if (::epoll_ctl(epfd_, op, event.fd_, &ev) == -1) {
            return Unexpected{from_errno(errno)};
        }

        return {};
    }

    int epfd_{-1};
    int registered_{0};
    std::vector<epoll_event> evs_;
};
} // namespace vexio