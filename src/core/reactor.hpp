#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <unordered_map>
#include <vector>

namespace mq::detail {

/// Callbacks for objects registered with a Reactor.
class IoHandler {
public:
    virtual ~IoHandler() = default;
    virtual void in_event() {}
    virtual void out_event() {}
    /// EPOLLERR/EPOLLHUP; by default the error is discovered via the read path.
    virtual void error_event() { in_event(); }
};

/// Level-triggered epoll reactor with a timer map driving the epoll timeout.
/// Single-threaded: all methods must be called from the thread running it.
/// Used by the I/O threads and by mq::event_loop.
class Reactor {
public:
    struct Entry;
    using handle_t = Entry*;
    using timer_id = std::uint64_t; ///< never 0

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

    /// One-shot timer. Callbacks may add or cancel timers.
    timer_id add_timer(int timeout_ms, std::move_only_function<void()> fn);
    /// No-op if the timer already fired or was cancelled.
    void cancel_timer(timer_id id);

    /// Run one iteration: wait for events (bounded by the next timer and
    /// `max_wait_ms`, -1 = unbounded), dispatch them, fire due timers.
    void run_once(int max_wait_ms = -1);

private:
    using clock = std::chrono::steady_clock;
    using timer_map = std::multimap<clock::time_point, std::pair<timer_id, std::move_only_function<void()>>>;

    void update(Entry* e);
    [[nodiscard]] int next_timeout() const; // ms until the next timer, -1 if none
    void execute_timers();

    int epfd_;
    timer_map timers_;
    std::unordered_map<timer_id, timer_map::iterator> timer_index_;
    timer_id next_timer_ = 1;
    std::vector<Entry*> retired_;
};

} // namespace mq::detail
