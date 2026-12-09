#pragma once

#include <coroutine>
#include <cstdint>
#include <sys/epoll.h>
namespace vexio {
struct ResumeContext {
    using fn_type = void (*)(ResumeContext *);

    std::coroutine_handle<> handle;
    fn_type fn;
    void *owner;

    static ResumeContext *create(
        std::coroutine_handle<> handle,
        fn_type fn = [](ResumeContext *ctx) { ctx->handle.resume(); },
        void *owner = nullptr) {
        return new ResumeContext{handle, fn, owner};
    }
};

struct EventContext {
    inline static constexpr std::uint32_t ReadEvent{EPOLLIN};
    inline static constexpr std::uint32_t WriteEvent{EPOLLOUT};

    int fd_{-1};
    ResumeContext *ctx_;
    std::uint32_t flags_{0};
};
} // namespace vexio