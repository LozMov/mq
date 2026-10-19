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
};
} // namespace

TEST(Reactor, TimersFireInOrder) {
    Reactor r;
    std::vector<int> fired;
    auto record = [&](int id) { return [&fired, id] { fired.push_back(id); }; };
    r.add_timer(30, record(3));
    r.add_timer(10, record(1));
    r.add_timer(20, record(2));
    r.cancel_timer(r.add_timer(25, record(99)));
    r.cancel_timer(12345); // unknown id: no-op
    for (int i = 0; i < 20 && fired.size() < 3; ++i) r.run_once(50);
    EXPECT_EQ(fired, (std::vector<int>{1, 2, 3}));
}

TEST(Reactor, TimerCallbacksMayAddAndCancelTimers) {
    Reactor r;
    std::vector<int> fired;
    Reactor::timer_id victim = 0;
    // Both due in the same iteration; the first cancels the second.
    r.add_timer(0, [&] {
        fired.push_back(1);
        r.cancel_timer(victim);
        r.add_timer(0, [&] { fired.push_back(3); });
    });
    victim = r.add_timer(0, [&] { fired.push_back(2); });
    for (int i = 0; i < 10 && fired.size() < 2; ++i) r.run_once(10);
    EXPECT_EQ(fired, (std::vector<int>{1, 3}));
}

TEST(Reactor, DueTimerFiresWithinTheSameCall) {
    Reactor r;
    bool fired = false;
    r.add_timer(20, [&] { fired = true; });
    r.run_once(-1); // the wait is bounded by the timer, which then fires
    EXPECT_TRUE(fired);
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
