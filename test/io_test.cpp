#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include <chrono>
#include <cstdio>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;

vexio::Task<>
reader(int fd, char *buf, size_t n, vexio::Expected<size_t> &result) {
    result = co_await vexio::read(fd, buf, n);
}

int main() {
    int sv[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) == -1) {
        std::perror("socketpair");
        return 1;
    }

    char buf[128]{};
    vexio::Expected<size_t> result;
    auto &loop = vexio::Loop::current();
    vexio::spawn(loop, reader(sv[0], buf, sizeof(buf) - 1, result));

    auto th = std::thread{[&]() {
        std::this_thread::sleep_for(3s);
        auto &writer_loop = vexio::Loop::current();
        vexio::spawn(writer_loop, vexio::write(sv[1], "hello vexio!", 12));
        writer_loop.run();
    }};

    loop.run();
    th.join();
    ::close(sv[0]);
    ::close(sv[1]);

    if (!result) {
        std::fprintf(stderr, "read: %s\n", result.error().message().c_str());
        return 1;
    }
    std::printf("buf=[%s] len=%zu\n", buf, *result);
}
