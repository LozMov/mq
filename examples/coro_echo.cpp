// Coroutine echo: one event loop runs a REP server and a REQ client as
// coroutines on the same thread.
#include <iostream>
#include <string>

#include "mq/coro/async_socket.hpp"
#include "mq/coro/event_loop.hpp"
#include "mq/mq.hpp"

namespace {
mq::task<void> server(mq::async_socket& rep, int n) {
    for (int i = 0; i < n; ++i) {
        auto req = co_await rep.async_recv();
        if (!req) co_return;
        (void)co_await rep.async_send(std::move(*req)); // echo
    }
}

mq::task<int> client(mq::async_socket& req, int n) {
    int ok = 0;
    for (int i = 0; i < n; ++i) {
        const std::string body = "ping " + std::to_string(i);
        if (!co_await req.async_send(body)) break;
        auto reply = co_await req.async_recv(std::chrono::seconds(5));
        if (reply && reply->to_string_view() == body) ++ok;
    }
    co_return ok;
}
} // namespace

int main() {
    mq::context ctx;
    mq::event_loop loop;
    mq::async_socket rep(loop, mq::socket(ctx, mq::socket_type::rep));
    rep.get().bind("tcp://127.0.0.1:*");
    mq::async_socket req(loop, mq::socket(ctx, mq::socket_type::req));
    req.get().connect(rep.get().get(mq::opt::last_endpoint));

    constexpr int n = 5;
    loop.spawn(server(rep, n));
    const int ok = loop.run(client(req, n));
    std::cout << "coro_echo: " << ok << "/" << n << " round trips OK\n";
    return ok == n ? 0 : 1;
}
