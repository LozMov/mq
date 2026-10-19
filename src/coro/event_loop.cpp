#include "mq/coro/event_loop.hpp"

#include <mutex>
#include <unordered_map>
#include <vector>

#include "core/reactor.hpp"
#include "core/signaler.hpp"

namespace mq {

// I/O and timers run on the same Reactor as mq's I/O threads, which also
// guarantees that a watcher unregistered by an earlier callback in the same
// epoll batch is never called.
struct event_loop::impl {
    // Forwards readiness of one fd to its fd_watcher.
    struct watch final : detail::IoHandler {
        fd_watcher* w = nullptr;
        detail::Reactor::handle_t handle = nullptr;
        void in_event() override { w->on_ready(); }
    };
    // Runs posted closures when the eventfd fires.
    struct waker final : detail::IoHandler {
        impl* self = nullptr;
        void in_event() override { self->run_posted(); }
    };

    impl() {
        wake.self = this;
        wake_handle = reactor.add_fd(signaler.fd(), &wake);
        reactor.set_pollin(wake_handle);
    }
    ~impl() {
        for (auto& [fd, w] : watches) reactor.rm_fd(w->handle);
        reactor.rm_fd(wake_handle);
    }

    void run_posted() {
        signaler.drain();
        std::vector<std::move_only_function<void()>> fns;
        {
            std::lock_guard lk(post_mutex);
            fns.swap(posted);
        }
        for (auto& f : fns) f();
    }

    detail::Reactor reactor;
    detail::Signaler signaler;
    waker wake;
    detail::Reactor::handle_t wake_handle = nullptr;
    std::unordered_map<int, std::unique_ptr<watch>> watches;
    std::mutex post_mutex;
    std::vector<std::move_only_function<void()>> posted;
};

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

event_loop::event_loop() : impl_(std::make_unique<impl>()), loop_thread_(std::this_thread::get_id()) {}

event_loop::~event_loop() {
    // Destroy pending detached tasks (their frames unregister themselves).
    while (!detached_frames_.empty()) {
        void* addr = *detached_frames_.begin();
        std::coroutine_handle<>::from_address(addr).destroy();
    }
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
        std::lock_guard lk(impl_->post_mutex);
        impl_->posted.push_back(std::move(fn));
    }
    impl_->signaler.send();
}

void event_loop::watch_fd(int fd, fd_watcher* w) {
    auto watch = std::make_unique<impl::watch>();
    watch->w = w;
    watch->handle = impl_->reactor.add_fd(fd, watch.get()); // throws std::system_error
    impl_->reactor.set_pollin(watch->handle);
    impl_->watches[fd] = std::move(watch);
}

void event_loop::unwatch_fd(int fd) {
    auto it = impl_->watches.find(fd);
    if (it == impl_->watches.end()) return;
    impl_->reactor.rm_fd(it->second->handle);
    impl_->watches.erase(it);
}

event_loop::timer_id event_loop::add_timer(std::chrono::milliseconds d, std::move_only_function<void()> fn) {
    return impl_->reactor.add_timer(static_cast<int>(d.count()), std::move(fn));
}

void event_loop::cancel_timer(timer_id id) { impl_->reactor.cancel_timer(id); }

void event_loop::run_ready() {
    // Bounded so that a coroutine re-scheduling itself cannot starve I/O.
    for (std::size_t n = ready_.size(); n > 0 && !ready_.empty(); --n) {
        auto h = ready_.front();
        ready_.pop_front();
        h.resume();
    }
}

void event_loop::poll_io(bool block) { impl_->reactor.run_once(block ? -1 : 0); }

} // namespace mq
