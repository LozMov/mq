#include <gtest/gtest.h>

#include <unistd.h>
#include <vector>

#include "core/reactor.hpp"

using namespace mq::detail;

namespace {
struct Recorder : IoHandler {
    std::vector<int> timers;
    int reads = 0;
    int fd = -1;
    void in_event() override {
        char buf[16];
        [[maybe_unused]] auto n = ::read(fd, buf, sizeof(buf));
        ++reads;
    }
    void timer_event(int id) override { timers.push_back(id); }
};
} // namespace

TEST(Reactor, TimersFireInOrder) {
    Reactor r;
    Recorder h;
    r.add_timer(30, &h, 3);
    r.add_timer(10, &h, 1);
    r.add_timer(20, &h, 2);
    r.add_timer(25, &h, 99);
    r.cancel_timer(&h, 99);
    for (int i = 0; i < 20 && h.timers.size() < 3; ++i) r.run_once(50);
    EXPECT_EQ(h.timers, (std::vector<int>{1, 2, 3}));
}

TEST(Reactor, FdReadiness) {
    Reactor r;
    int fds[2];
    ASSERT_EQ(::pipe(fds), 0);
    Recorder h;
    h.fd = fds[0];
    auto handle = r.add_fd(fds[0], &h);
    r.set_pollin(handle);
    r.run_once(0);
    EXPECT_EQ(h.reads, 0);
    ASSERT_EQ(::write(fds[1], "x", 1), 1);
    r.run_once(100);
    EXPECT_EQ(h.reads, 1);
    r.rm_fd(handle);
    ASSERT_EQ(::write(fds[1], "x", 1), 1);
    r.run_once(10);
    EXPECT_EQ(h.reads, 1);
    ::close(fds[0]);
    ::close(fds[1]);
}
