#pragma once

#include <chrono>
#include <coroutine>
#include <system_error>
#include <vector>

#include "mq/coro/event_loop.hpp"
#include "mq/coro/task.hpp"
#include "mq/socket.hpp"

namespace mq {

/// Coroutine front-end for an mq::socket bound to an event_loop.
///
///   mq::async_socket s(loop, mq::socket(ctx, mq::socket_type::rep));
///   auto req = co_await s.async_recv();
///   co_await s.async_send(mq::message("world"));
///
/// Every operation first tries to complete without blocking; only if the
/// socket is not ready does the coroutine suspend until the socket's
/// notification fd fires on the loop. At most one pending send and one pending
/// receive per socket (a second concurrent one fails with errc::fsm).
/// Must be destroyed before its event_loop; pending operations then complete
/// with errc::closed.
class async_socket final : private event_loop::fd_watcher {
    struct op_base {
        std::coroutine_handle<> handle;
        std::error_code ec;
        event_loop::timer_id timer = 0;
        bool registered = false; ///< currently parked in recv_op_/send_op_
        virtual bool try_complete() = 0; // true when finished (successfully or not)

    protected:
        ~op_base() = default;
    };

public:
    async_socket(event_loop& loop, socket&& s) : loop_(loop), sock_(std::move(s)) {
        loop_.watch_fd(sock_.fd(), this);
    }
    ~async_socket() {
        loop_.unwatch_fd(sock_.fd());
        fail_pending(recv_op_);
        fail_pending(send_op_);
    }
    async_socket(const async_socket&) = delete;
    async_socket& operator=(const async_socket&) = delete;

    [[nodiscard]] socket& get() noexcept { return sock_; }
    [[nodiscard]] event_loop& loop() noexcept { return loop_; }

    /// timeout < 0: wait forever; on timeout the result is errc::again.
    [[nodiscard]] auto async_recv(std::chrono::milliseconds timeout = std::chrono::milliseconds(-1)) {
        return recv_awaiter{*this, timeout};
    }

    [[nodiscard]] auto async_send(message&& m, send_flags flags = send_flags::none,
                                  std::chrono::milliseconds timeout = std::chrono::milliseconds(-1)) {
        return send_awaiter{*this, std::move(m), flags, timeout};
    }
    [[nodiscard]] auto async_send(std::string_view data, send_flags flags = send_flags::none) {
        return async_send(message(data), flags);
    }

    task<result<std::vector<message>>> async_recv_multipart() {
        std::vector<message> parts;
        auto first = co_await async_recv();
        if (!first) co_return std::unexpected(first.error());
        bool more = first->more();
        parts.push_back(std::move(*first));
        while (more) { // remaining frames are already local
            auto r = sock_.recv(recv_flags::dontwait);
            if (!r) co_return std::unexpected(r.error());
            more = r->more();
            parts.push_back(std::move(*r));
        }
        co_return parts;
    }

    task<result<std::size_t>> async_send_multipart(std::vector<message> parts) {
        std::size_t total = 0;
        for (std::size_t i = 0; i < parts.size(); ++i) {
            const auto flags = i + 1 < parts.size() ? send_flags::sndmore : send_flags::none;
            auto r = co_await async_send(std::move(parts[i]), flags);
            if (!r) co_return std::unexpected(r.error());
            total += *r;
        }
        co_return total;
    }

private:
    struct recv_awaiter final : op_base {
        async_socket& s;
        std::chrono::milliseconds timeout;
        message msg;

        recv_awaiter(async_socket& sock, std::chrono::milliseconds t) : s(sock), timeout(t) {}
        recv_awaiter(const recv_awaiter&) = delete;
        ~recv_awaiter() {
            if (registered) s.unregister(s.recv_op_, this);
        }

        bool try_complete() override {
            auto r = s.sock_.recv(msg, recv_flags::dontwait);
            if (r) return true;
            if (r.error() == errc::again) return false;
            ec = r.error();
            return true;
        }
        bool await_ready() { return try_complete(); }
        bool await_suspend(std::coroutine_handle<> h) {
            if (s.recv_op_) {
                ec = errc::fsm;
                return false;
            }
            handle = h;
            registered = true;
            s.arm(s.recv_op_, this, timeout);
            return true;
        }
        result<message> await_resume() {
            if (ec) return std::unexpected(ec);
            return std::move(msg);
        }
    };

    struct send_awaiter final : op_base {
        async_socket& s;
        message msg;
        send_flags flags;
        std::chrono::milliseconds timeout;
        std::size_t size;

        send_awaiter(async_socket& sock, message&& m, send_flags f, std::chrono::milliseconds t)
            : s(sock), msg(std::move(m)), flags(f), timeout(t), size(msg.size()) {}
        send_awaiter(const send_awaiter&) = delete;
        ~send_awaiter() {
            if (registered) s.unregister(s.send_op_, this);
        }

        bool try_complete() override {
            auto r = s.sock_.send(msg, flags | send_flags::dontwait);
            if (r) return true;
            if (r.error() == errc::again) return false;
            ec = r.error();
            return true;
        }
        bool await_ready() { return try_complete(); }
        bool await_suspend(std::coroutine_handle<> h) {
            if (s.send_op_) {
                ec = errc::fsm;
                return false;
            }
            handle = h;
            registered = true;
            s.arm(s.send_op_, this, timeout);
            return true;
        }
        result<std::size_t> await_resume() {
            if (ec) return std::unexpected(ec);
            return size;
        }
    };

    void arm(op_base*& slot, op_base* op, std::chrono::milliseconds timeout) {
        slot = op;
        if (timeout.count() >= 0) {
            op->timer = loop_.add_timer(timeout, [this, &slot, op] {
                op->timer = 0;
                if (slot != op) return;
                slot = nullptr;
                op->registered = false;
                op->ec = errc::again;
                loop_.schedule_handle(op->handle);
            });
        }
    }

    void unregister(op_base*& slot, op_base* op) {
        if (op->timer) loop_.cancel_timer(std::exchange(op->timer, 0));
        if (slot == op) slot = nullptr;
        op->registered = false;
    }

    void complete(op_base*& slot) {
        op_base* op = slot;
        if (!op || !op->try_complete()) return;
        slot = nullptr;
        op->registered = false;
        if (op->timer) loop_.cancel_timer(std::exchange(op->timer, 0));
        loop_.schedule_handle(op->handle);
    }

    void fail_pending(op_base*& slot) {
        if (op_base* op = std::exchange(slot, nullptr)) {
            if (op->timer) loop_.cancel_timer(std::exchange(op->timer, 0));
            op->registered = false;
            op->ec = errc::closed;
            loop_.schedule_handle(op->handle);
        }
    }

    void on_ready() override {
        (void)sock_.events(); // drain the notification fd and process commands
        complete(recv_op_);
        complete(send_op_);
    }

    event_loop& loop_;
    socket sock_;
    op_base* recv_op_ = nullptr;
    op_base* send_op_ = nullptr;
};

} // namespace mq
