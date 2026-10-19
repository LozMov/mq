#include <gtest/gtest.h>

#include <memory>
#include <stdexcept>
#include <sys/eventfd.h>
#include <unistd.h>
#include <thread>
#include <zmq.hpp>

#include "mq/coro/async_socket.hpp"
#include "mq/coro/event_loop.hpp"
#include "mq/coro/task.hpp"
#include "mq/mq.hpp"
#include "support/test_util.hpp"

using namespace mq;
using namespace std::chrono_literals;

namespace {
task<int> add(int a, int b) { co_return a + b; }
task<int> chain() {
    int x = co_await add(1, 2);
    int y = co_await add(x, 10);
    co_return y;
}
task<void> thrower() {
    throw std::runtime_error("boom");
    co_return;
}
} // namespace

TEST(Coro, TaskChaining) {
    event_loop loop;
    EXPECT_EQ(loop.run(chain()), 13);
}

TEST(Coro, ExceptionsPropagate) {
    event_loop loop;
    EXPECT_THROW(loop.run(thrower()), std::runtime_error);
}

TEST(Coro, SleepAndScheduleStayOnLoopThread) {
    event_loop loop;
    const auto tid = std::this_thread::get_id();
    auto t = [](event_loop& l, std::thread::id expected) -> task<int> {
        const auto t0 = std::chrono::steady_clock::now();
        co_await l.sleep_for(20ms);
        EXPECT_EQ(std::this_thread::get_id(), expected);
        co_await l.schedule();
        EXPECT_EQ(std::this_thread::get_id(), expected);
        co_return static_cast<int>(std::chrono::duration_cast<std::chrono::milliseconds>(
                                       std::chrono::steady_clock::now() - t0)
                                       .count());
    };
    EXPECT_GE(loop.run(t(loop, tid)), 19);
}

TEST(Coro, PostFromOtherThread) {
    event_loop loop;
    int value = 0;
    auto waiter = [](event_loop& l, int& v) -> task<void> {
        while (v == 0) co_await l.sleep_for(1ms);
    };
    std::thread other([&] {
        std::this_thread::sleep_for(20ms);
        loop.post([&] { value = 42; });
    });
    loop.run(waiter(loop, value));
    other.join();
    EXPECT_EQ(value, 42);
}

TEST(Coro, AsyncPingPong) {
    context ctx;
    event_loop loop;
    async_socket rep(loop, socket(ctx, socket_type::rep));
    rep.get().set(opt::linger, 0);
    const auto ep = test::bind_ephemeral(rep.get());
    async_socket req(loop, socket(ctx, socket_type::req));
    req.get().set(opt::linger, 0);
    req.get().connect(ep);

    const auto tid = std::this_thread::get_id();
    constexpr int rounds = 1000;
    auto server = [](async_socket& s, std::thread::id t) -> task<void> {
        for (int i = 0; i < rounds; ++i) {
            auto m = co_await s.async_recv();
            EXPECT_EQ(std::this_thread::get_id(), t);
            if (!m) throw std::runtime_error(m.error().message());
            auto r = co_await s.async_send(std::move(*m));
            if (!r) throw std::runtime_error(r.error().message());
        }
    };
    auto client = [](async_socket& s, std::thread::id t) -> task<int> {
        int ok = 0;
        for (int i = 0; i < rounds; ++i) {
            const auto body = std::to_string(i);
            if (!co_await s.async_send(body)) co_return ok;
            auto m = co_await s.async_recv();
            EXPECT_EQ(std::this_thread::get_id(), t);
            if (m && m->to_string() == body) ++ok;
        }
        co_return ok;
    };
    loop.spawn(server(rep, tid));
    EXPECT_EQ(loop.run(client(req, tid)), rounds);
    loop.run(); // let the server finish
}

TEST(Coro, AsyncRecvTimeout) {
    context ctx;
    event_loop loop;
    async_socket rep(loop, socket(ctx, socket_type::rep));
    rep.get().set(opt::linger, 0);
    test::bind_ephemeral(rep.get());
    auto t = [](async_socket& s) -> task<std::error_code> {
        auto r = co_await s.async_recv(30ms);
        co_return r ? std::error_code{} : r.error();
    };
    const auto t0 = std::chrono::steady_clock::now();
    EXPECT_EQ(loop.run(t(rep)), errc::again);
    EXPECT_GE(std::chrono::steady_clock::now() - t0, 25ms);
}

TEST(Coro, ManyCoroutinesManySockets) {
    context ctx(2);
    event_loop loop;
    constexpr int pairs = 25; // 50 sockets
    constexpr int per_pair = 4; // 100 coroutines
    std::vector<std::unique_ptr<async_socket>> reps, reqs;
    for (int i = 0; i < pairs; ++i) {
        reps.push_back(std::make_unique<async_socket>(loop, socket(ctx, socket_type::rep)));
        reps.back()->get().set(opt::linger, 0);
        const auto ep = test::bind_ephemeral(reps.back()->get());
        reqs.push_back(std::make_unique<async_socket>(loop, socket(ctx, socket_type::req)));
        reqs.back()->get().set(opt::linger, 0);
        reqs.back()->get().connect(ep);
    }
    int done = 0;
    auto server = [](async_socket& s, int n) -> task<void> {
        for (int i = 0; i < n; ++i) {
            auto m = co_await s.async_recv();
            if (!m) co_return;
            (void)co_await s.async_send(std::move(*m));
        }
    };
    // Several client coroutines share one REQ socket in turn: each waits for
    // its predecessor via a shared counter (REQ allows one request at a time).
    auto client = [](event_loop& l, async_socket& s, int idx, int& turn, int& done_count) -> task<void> {
        while (turn != idx) co_await l.sleep_for(1ms);
        auto r = co_await s.async_send(std::to_string(idx));
        if (r) {
            auto m = co_await s.async_recv();
            if (m && m->to_string() == std::to_string(idx)) ++done_count;
        }
        ++turn;
    };
    std::vector<int> turns(pairs, 0);
    for (int p = 0; p < pairs; ++p) {
        loop.spawn(server(*reps[static_cast<std::size_t>(p)], per_pair));
        for (int c = 0; c < per_pair; ++c)
            loop.spawn(client(loop, *reqs[static_cast<std::size_t>(p)], c, turns[static_cast<std::size_t>(p)], done));
    }
    loop.run();
    EXPECT_EQ(done, pairs * per_pair);
}

TEST(Coro, AsyncSubFromZmqPub) {
    zmq::context_t zctx;
    zmq::socket_t pub(zctx, zmq::socket_type::pub);
    pub.set(zmq::sockopt::linger, 0);
    pub.bind("tcp://127.0.0.1:*");
    const std::string ep = pub.get(zmq::sockopt::last_endpoint);

    context ctx;
    event_loop loop;
    async_socket sub(loop, socket(ctx, socket_type::sub));
    sub.get().set(opt::linger, 0);
    sub.get().set(opt::subscribe, "");
    sub.get().connect(ep);

    std::atomic<bool> stop{false};
    std::thread publisher([&] {
        while (!stop) {
            pub.send(zmq::str_buffer("tick"), zmq::send_flags::none);
            std::this_thread::sleep_for(2ms);
        }
    });
    auto t = [](async_socket& s) -> task<int> {
        int n = 0;
        while (n < 10) {
            auto m = co_await s.async_recv(5000ms);
            if (!m) co_return -1;
            if (m->to_string() == "tick") ++n;
        }
        co_return n;
    };
    EXPECT_EQ(loop.run(t(sub)), 10);
    stop = true;
    publisher.join();
}

TEST(Coro, DestroyLoopWithPendingTasks) {
    context ctx;
    auto loop = std::make_unique<event_loop>();
    auto rep = std::make_unique<async_socket>(*loop, socket(ctx, socket_type::rep));
    rep->get().set(opt::linger, 0);
    test::bind_ephemeral(rep->get());
    auto forever = [](async_socket& s) -> task<void> { (void)co_await s.async_recv(); };
    loop->spawn(forever(*rep));
    loop->post([l = loop.get()] { l->stop(); });
    loop->run();
    rep.reset();  // pending recv completes with errc::closed (queued, not resumed)
    loop.reset(); // destroys the suspended task (ASan checks for leaks)
}

namespace {
// Two watchers that become ready in the same epoll batch; whichever runs first
// unwatches and destroys the other.
struct Rival final : event_loop::fd_watcher {
    event_loop& loop;
    int fd;
    std::unique_ptr<Rival>* other = nullptr;
    int* calls;
    Rival(event_loop& l, int* c) : loop(l), fd(::eventfd(1, EFD_NONBLOCK | EFD_CLOEXEC)), calls(c) {
        loop.watch_fd(fd, this);
    }
    ~Rival() {
        loop.unwatch_fd(fd);
        ::close(fd);
    }
    void on_ready() override {
        ++*calls;
        std::uint64_t v;
        [[maybe_unused]] auto n = ::read(fd, &v, sizeof(v));
        if (other) {
            std::unique_ptr<Rival> victim = std::move(*other);
            if (victim) victim->other = nullptr;
            other = nullptr;
        }
    }
};
} // namespace

TEST(Coro, WatcherDestroyedEarlierInSameBatchIsNotCalled) {
    event_loop loop;
    int calls = 0;
    auto a = std::make_unique<Rival>(loop, &calls);
    auto b = std::make_unique<Rival>(loop, &calls);
    a->other = &b;
    b->other = &a;
    loop.run([](event_loop& l) -> task<void> { co_await l.sleep_for(20ms); }(loop));
    EXPECT_EQ(calls, 1);
    EXPECT_NE(a == nullptr, b == nullptr); // exactly one survived
}
