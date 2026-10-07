#include "mq/coro/event_loop.hpp"

#include <cerrno>
#include <cstdint>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <system_error>
#include <unistd.h>

namespace mq {

// Detached coroutine frame for spawn(): starts suspended, self-destroys on
// completion, and registers itself with the loop so that destroying the loop
// destroys still-pending tasks.
struct event_loop::detached {
    struct promise_type {
        event_loop* loop;

        promise_type(event_loop* l, task<void>&) noexcept : loop(l) {
            loop->detached_frames_.insert(std::coroutine_handle<promise_type>::from_promise(*this).address());
        }
        ~promise_type() {
            loop->detached_frames_.erase(std::coroutine_handle<promise_type>::from_promise(*this).address());
        }
        detached get_return_object() noexcept {
            return detached{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept {
            if (!loop->detached_error_) loop->detached_error_ = std::current_exception();
        }
    };
    std::coroutine_handle<promise_type> h;
};

event_loop::detached event_loop::spawn_wrapper(event_loop*, task<void> t) { co_await std::move(t); }

task<void> event_loop::run_wrapper_void(task<void> t, std::exception_ptr* ex, bool* done) {
    try {
        co_await std::move(t);
    } catch (...) {
        *ex = std::current_exception();
    }
    *done = true;
}

event_loop::event_loop() {
    epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
    wake_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (epfd_ < 0 || wake_fd_ < 0) throw std::system_error(errno, std::system_category(), "mq::event_loop");
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.ptr = nullptr; // null = wakeup fd
    ::epoll_ctl(epfd_, EPOLL_CTL_ADD, wake_fd_, &ev);
    loop_thread_ = std::this_thread::get_id();
}

event_loop::~event_loop() {
    // Destroy pending detached tasks (their frames unregister themselves).
    while (!detached_frames_.empty()) {
        void* addr = *detached_frames_.begin();
        std::coroutine_handle<>::from_address(addr).destroy();
    }
    ::close(wake_fd_);
    ::close(epfd_);
}

bool event_loop::in_loop_thread() const noexcept { return std::this_thread::get_id() == loop_thread_; }

void event_loop::spawn(task<void> t) {
    auto d = spawn_wrapper(this, std::move(t));
    schedule_handle(d.h);
}

void event_loop::run() {
    loop_thread_ = std::this_thread::get_id();
    stop_.store(false);
    drive([this] { return detached_frames_.empty(); });
    rethrow_detached();
}

void event_loop::rethrow_detached() {
    if (detached_error_) std::rethrow_exception(std::exchange(detached_error_, nullptr));
}

void event_loop::stop() {
    stop_.store(true);
    post([] {}); // wake up epoll_wait
}

void event_loop::post(std::move_only_function<void()> fn) {
    {
        std::lock_guard lk(post_mutex_);
        posted_.push_back(std::move(fn));
    }
    const std::uint64_t one = 1;
    [[maybe_unused]] auto n = ::write(wake_fd_, &one, sizeof(one));
}

void event_loop::watch_fd(int fd, fd_watcher* w) {
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.ptr = w;
    if (::epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) < 0)
        throw std::system_error(errno, std::system_category(), "mq::event_loop::watch_fd");
    watchers_[fd] = w;
}

void event_loop::unwatch_fd(int fd) {
    ::epoll_ctl(epfd_, EPOLL_CTL_DEL, fd, nullptr);
    watchers_.erase(fd);
}

event_loop::timer_id event_loop::add_timer(std::chrono::milliseconds d, std::move_only_function<void()> fn) {
    const timer_id id = next_timer_++;
    auto it = timers_.emplace(clock::now() + d, std::pair{id, std::move(fn)});
    timer_index_.emplace(id, it);
    return id;
}

void event_loop::cancel_timer(timer_id id) {
    if (auto it = timer_index_.find(id); it != timer_index_.end()) {
        timers_.erase(it->second);
        timer_index_.erase(it);
    }
}

void event_loop::run_ready() {
    // Bounded so that a coroutine re-scheduling itself cannot starve I/O.
    for (std::size_t n = ready_.size(); n > 0 && !ready_.empty(); --n) {
        auto h = ready_.front();
        ready_.pop_front();
        h.resume();
    }
}

void event_loop::poll_io(bool block) {
    // Wait for I/O, bounded by the next timer.
    int timeout = -1;
    if (!block) {
        timeout = 0;
    } else if (!timers_.empty()) {
        auto ms = std::chrono::ceil<std::chrono::milliseconds>(timers_.begin()->first - clock::now()).count();
        timeout = ms > 0 ? static_cast<int>(ms) : 0;
    }

    epoll_event events[64];
    const int n = ::epoll_wait(epfd_, events, 64, timeout);
    for (int i = 0; i < n; ++i) {
        auto* w = static_cast<fd_watcher*>(events[i].data.ptr);
        if (!w) {
            std::uint64_t v;
            [[maybe_unused]] auto r = ::read(wake_fd_, &v, sizeof(v));
            std::vector<std::move_only_function<void()>> fns;
            {
                std::lock_guard lk(post_mutex_);
                fns.swap(posted_);
            }
            for (auto& f : fns) f();
        } else {
            w->on_ready();
        }
    }

    // Fire due timers.
    const auto now = clock::now();
    while (!timers_.empty() && timers_.begin()->first <= now) {
        auto it = timers_.begin();
        auto fn = std::move(it->second.second);
        timer_index_.erase(it->second.first);
        timers_.erase(it);
        fn();
    }
}

} // namespace mq
