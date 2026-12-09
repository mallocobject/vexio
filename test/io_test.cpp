#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include <cstdio>
#include <cstring>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;

void run_until(int &done, int target) {
    while (done < target) {
        vexio::Loop::loop().run_once();
    }
}

vexio::Task<vexio::Expected<>> reader(int fd, char *buf, size_t n, int &done) {
    co_await co_await vexio::read(fd, buf, n);
    ++done;
}

int main() {
    int sv[2];
    ::socketpair(AF_UNIX, SOCK_STREAM, 0, sv); // 双向 socket，等价于一根管道

    char buf[128]{};
    int done = 0;
    auto h = reader(sv[0], buf, sizeof(buf) - 1, done).take();
    h.resume();

    auto th = std::thread{[&]() {
        std::this_thread::sleep_for(3s);
        auto g = vexio::write(sv[1], "hello vexio!", 12).take();
        g.resume();
        // vexio::Loop::loop().run_once();
    }};

    run_until(done, 1);
    ::write(sv[1], "hello vexio!", 12);
    std::printf("buf=[%s] len=%zu\n", buf, std::strlen(buf));
    ::close(sv[0]);
    ::close(sv[1]);

    th.join();
}