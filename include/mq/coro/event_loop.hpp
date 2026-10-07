#pragma once

#include <atomic>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "mq/coro/task.hpp"

namespace mq {

/// Single-threaded executor for mq coroutines. Coroutines are only ever
/// resumed on the thread calling run(), never on mq's I/O threads, so sockets
/// used from coroutines of one loop need no synchronisation.
class event_loop {
public:
    using clock = std::chrono::steady_clock;
    using timer_id = std::uint64_t;

    /// Something registered for fd readiness (see async_socket).
    class fd_watcher {
    public:
        virtual void on_ready() = 0;

    protected:
        ~fd_watcher() = default;
    };

    event_loop();
    ~event_loop();
    event_loop(const event_loop&) = delete;
    event_loop& operator=(const event_loop&) = delete;

    /// Start a detached task; the loop owns it. Exceptions escaping it are
    /// rethrown from run().
    void spawn(task<void> t);

    /// Run until `t` completes and return its result.
    template <class T>
    T run(task<T> t);

    /// Run until every spawned task completed or stop() was called.
    void run();

    /// Make run() return (thread-safe).
    void stop();

    /// Execute `fn` on the loop thread (thread-safe).
    void post(std::move_only_function<void()> fn);

    /// Awaitable that continues the coroutine on the loop thread.
    [[nodiscard]] auto schedule() noexcept {
        struct awaiter {
            event_loop& loop;
            bool await_ready() const noexcept { return false; }
            void await_suspend(std::coroutine_handle<> h) {
                loop.post([&l = loop, h] { l.schedule_handle(h); });
            }
            void await_resume() const noexcept {}
        };
        return awaiter{*this};
    }

    /// Awaitable pause of the current coroutine.
    [[nodiscard]] auto sleep_for(std::chrono::milliseconds d) {
        struct awaiter {
            event_loop& loop;
            std::chrono::milliseconds d;
            timer_id id = 0;
            bool await_ready() const noexcept { return d.count() <= 0; }
            void await_suspend(std::coroutine_handle<> h) {
                id = loop.add_timer(d, [this, h] {
                    id = 0;
                    loop.schedule_handle(h);
                });
            }
            void await_resume() const noexcept {}
            ~awaiter() {
                if (id) loop.cancel_timer(id);
            }
        };
        return awaiter{*this, d};
    }

    // ---- integration API (loop thread only) ----
    void watch_fd(int fd, fd_watcher* w);
    void unwatch_fd(int fd);
    timer_id add_timer(std::chrono::milliseconds d, std::move_only_function<void()> fn);
    void cancel_timer(timer_id id);
    /// Queue a coroutine for resumption in the current/next iteration.
    void schedule_handle(std::coroutine_handle<> h) { ready_.push_back(h); }
    [[nodiscard]] bool in_loop_thread() const noexcept;

private:
    struct detached;
    static detached spawn_wrapper(event_loop* loop, task<void> t);

    template <class T>
    static task<void> run_wrapper(task<T> t, std::optional<T>* out, std::exception_ptr* ex, bool* done);
    static task<void> run_wrapper_void(task<void> t, std::exception_ptr* ex, bool* done);

    /// Resume ready coroutines and wait for I/O / timers until `finished()`
    /// holds or stop() is called.
    template <class Pred>
    void drive(Pred finished) {
        while (!stop_.load(std::memory_order_relaxed)) {
            run_ready();
            if (finished()) return;
            poll_io(ready_.empty());
        }
    }
    void run_ready();
    void poll_io(bool block);
    void rethrow_detached();

    int epfd_ = -1;
    int wake_fd_ = -1;
    std::deque<std::coroutine_handle<>> ready_;
    std::mutex post_mutex_;
    std::vector<std::move_only_function<void()>> posted_;
    std::multimap<clock::time_point, std::pair<timer_id, std::move_only_function<void()>>> timers_;
    std::unordered_map<timer_id, decltype(timers_)::iterator> timer_index_;
    timer_id next_timer_ = 1;
    std::unordered_map<int, fd_watcher*> watchers_;
    std::unordered_set<void*> detached_frames_;
    std::exception_ptr detached_error_;
    std::atomic<bool> stop_{false};
    std::thread::id loop_thread_;
};

// ----------------------------------------------------------------- inline

template <class T>
task<void> event_loop::run_wrapper(task<T> t, std::optional<T>* out, std::exception_ptr* ex, bool* done) {
    try {
        out->emplace(co_await std::move(t));
    } catch (...) {
        *ex = std::current_exception();
    }
    *done = true;
}

template <class T>
T event_loop::run(task<T> t) {
    bool done = false;
    std::exception_ptr ex;
    if constexpr (std::is_void_v<T>) {
        auto w = run_wrapper_void(std::move(t), &ex, &done);
        schedule_handle(w.handle());
        loop_thread_ = std::this_thread::get_id();
        stop_.store(false);
        drive([&] { return done; });
        rethrow_detached();
        if (ex) std::rethrow_exception(ex);
    } else {
        std::optional<T> out;
        auto w = run_wrapper<T>(std::move(t), &out, &ex, &done);
        schedule_handle(w.handle());
        loop_thread_ = std::this_thread::get_id();
        stop_.store(false);
        drive([&] { return done; });
        rethrow_detached();
        if (ex) std::rethrow_exception(ex);
        if (!out) throw std::runtime_error("mq::event_loop::run: stopped before the task completed");
        return std::move(*out);
    }
}

} // namespace mq
