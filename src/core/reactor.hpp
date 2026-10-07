#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <vector>

namespace mq::detail {

/// Callbacks for objects registered with a Reactor.
class IoHandler {
public:
    virtual ~IoHandler() = default;
    virtual void in_event() {}
    virtual void out_event() {}
    virtual void timer_event(int /*id*/) {}
    /// EPOLLERR/EPOLLHUP; by default the error is discovered via the read path.
    virtual void error_event() { in_event(); }
};

/// Level-triggered epoll reactor with a timer map driving the epoll timeout.
/// Single-threaded: all methods must be called from the thread running loop().
class Reactor {
public:
    struct Entry;
    using handle_t = Entry*;

    Reactor();
    ~Reactor();
    Reactor(const Reactor&) = delete;
    Reactor& operator=(const Reactor&) = delete;

    handle_t add_fd(int fd, IoHandler* h);
    /// Unregisters; the handler won't receive further events (even ones already
    /// returned by the current epoll_wait batch). Does not close the fd.
    void rm_fd(handle_t h);
    void set_pollin(handle_t h);
    void reset_pollin(handle_t h);
    void set_pollout(handle_t h);
    void reset_pollout(handle_t h);

    void add_timer(int timeout_ms, IoHandler* h, int id);
    void cancel_timer(IoHandler* h, int id);

    /// Run one iteration: wait for events (bounded by the next timer and
    /// `max_wait_ms`, -1 = unbounded), dispatch them, fire due timers.
    void run_once(int max_wait_ms = -1);

private:
    void update(Entry* e);
    int execute_timers(); // returns ms until next timer, -1 if none

    struct Timer {
        IoHandler* handler;
        int id;
    };

    int epfd_;
    std::multimap<std::chrono::steady_clock::time_point, Timer> timers_;
    std::vector<Entry*> retired_;
};

} // namespace mq::detail
