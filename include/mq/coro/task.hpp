#pragma once

#include <coroutine>
#include <exception>
#include <optional>
#include <utility>

namespace mq {

template <class T = void>
class task;

namespace coro_detail {

struct promise_base {
    std::coroutine_handle<> continuation = std::noop_coroutine();
    std::exception_ptr exception;

    std::suspend_always initial_suspend() noexcept { return {}; }

    struct final_awaiter {
        bool await_ready() noexcept { return false; }
        template <class P>
        std::coroutine_handle<> await_suspend(std::coroutine_handle<P> h) noexcept {
            return h.promise().continuation; // symmetric transfer back to the awaiter
        }
        void await_resume() noexcept {}
    };
    final_awaiter final_suspend() noexcept { return {}; }

    void unhandled_exception() noexcept { exception = std::current_exception(); }
};

template <class T>
struct task_promise : promise_base {
    std::optional<T> value;

    task<T> get_return_object() noexcept;

    template <class U>
    void return_value(U&& v) {
        value.emplace(std::forward<U>(v));
    }

    T result() {
        if (exception) std::rethrow_exception(exception);
        return std::move(*value);
    }
};

template <>
struct task_promise<void> : promise_base {
    task<void> get_return_object() noexcept;
    void return_void() noexcept {}
    void result() {
        if (exception) std::rethrow_exception(exception);
    }
};

} // namespace coro_detail

/// Lazily started coroutine producing a T. Await it from another coroutine,
/// or run it with mq::event_loop::run().
template <class T>
class [[nodiscard]] task {
public:
    using promise_type = coro_detail::task_promise<T>;
    using handle_type = std::coroutine_handle<promise_type>;

    task() noexcept = default;
    explicit task(handle_type h) noexcept : h_(h) {}
    task(task&& o) noexcept : h_(std::exchange(o.h_, {})) {}
    task& operator=(task&& o) noexcept {
        if (this != &o) {
            if (h_) h_.destroy();
            h_ = std::exchange(o.h_, {});
        }
        return *this;
    }
    task(const task&) = delete;
    task& operator=(const task&) = delete;
    ~task() {
        if (h_) h_.destroy();
    }

    [[nodiscard]] bool done() const noexcept { return !h_ || h_.done(); }
    [[nodiscard]] handle_type handle() const noexcept { return h_; }

    auto operator co_await() && noexcept { return awaiter{h_}; }
    auto operator co_await() & noexcept { return awaiter{h_}; }

private:
    struct awaiter {
        handle_type h;
        bool await_ready() const noexcept { return !h || h.done(); }
        std::coroutine_handle<> await_suspend(std::coroutine_handle<> caller) noexcept {
            h.promise().continuation = caller;
            return h;
        }
        T await_resume() { return h.promise().result(); }
    };

    handle_type h_;
};

namespace coro_detail {
template <class T>
task<T> task_promise<T>::get_return_object() noexcept {
    return task<T>{std::coroutine_handle<task_promise<T>>::from_promise(*this)};
}
inline task<void> task_promise<void>::get_return_object() noexcept {
    return task<void>{std::coroutine_handle<task_promise<void>>::from_promise(*this)};
}
} // namespace coro_detail

} // namespace mq
