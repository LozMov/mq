#include <gtest/gtest.h>

#include <chrono>
#include <thread>

#include "mq/mq.hpp"
#include "support/test_util.hpp"

using namespace mq;
using namespace std::chrono_literals;
using mq::test::bind_ephemeral;
using mq::test::recv_str;
using mq::test::set_timeouts;

TEST(Lifecycle, ContextCreateDestroyLoop) {
    for (int i = 0; i < 300; ++i) {
        context ctx(1 + i % 4);
    }
}

TEST(Lifecycle, SocketsCreateConnectCloseLoop) {
    context ctx(2);
    for (int i = 0; i < 300; ++i) {
        socket rep(ctx, socket_type::rep);
        socket req(ctx, socket_type::req);
        set_timeouts(rep);
        set_timeouts(req);
        req.connect(bind_ephemeral(rep));
        if (i % 3 == 0) {
            ASSERT_TRUE(req.send("x"));
            ASSERT_EQ(recv_str(rep), "x");
        }
    }
}

TEST(Lifecycle, ContextDestroyedWithLiveSocketsDoesNotHang) {
    auto* ctx = new context(2);
    socket rep(*ctx, socket_type::rep);
    socket req(*ctx, socket_type::req);
    req.connect(bind_ephemeral(rep));
    ASSERT_TRUE(req.send("pending"));
    delete ctx; // shutdown: sockets now report terminated
    auto r = rep.recv();
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), errc::terminated);
    rep.set(opt::linger, 0);
    req.set(opt::linger, 0);
}

TEST(Lifecycle, ShutdownInterruptsBlockingRecv) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    bind_ephemeral(rep);
    std::thread t([&] {
        auto r = rep.recv(); // no timeout: blocks until shutdown
        EXPECT_FALSE(r);
        EXPECT_EQ(r.error(), errc::terminated);
    });
    std::this_thread::sleep_for(50ms);
    ctx.shutdown();
    t.join();
    rep.set(opt::linger, 0);
}

TEST(Lifecycle, LingerDeliversPendingMessagesAfterClose) {
    context ctx;
    socket pull(ctx, socket_type::sub);
    set_timeouts(pull);
    pull.set(opt::rcvhwm, 0);
    pull.set(opt::subscribe, "");
    const auto ep = bind_ephemeral(pull);
    constexpr int n = 20'000;
    {
        socket pub(ctx, socket_type::pub);
        pub.set(opt::sndhwm, 0);
        pub.set(opt::linger, 5000);
        pub.connect(ep);
        // Wait for the connection + subscription before publishing.
        pull.set(opt::rcvtimeo, 10);
        bool synced = false;
        for (int i = 0; i < 500 && !synced; ++i) {
            ASSERT_TRUE(pub.send("sync"));
            synced = pull.recv().has_value();
        }
        ASSERT_TRUE(synced);
        while (pull.recv(recv_flags::dontwait)) {
        }
        for (int i = 0; i < n; ++i) ASSERT_TRUE(pub.send(std::string(100, 'p')));
    } // close with pending output: linger must flush it
    pull.set(opt::rcvtimeo, 5000);
    int got = 0;
    while (got < n) {
        auto m = pull.recv();
        ASSERT_TRUE(m) << "after " << got;
        if (m->size() == 100) ++got;
    }
}

TEST(Lifecycle, LingerZeroClosesImmediately) {
    context ctx;
    socket sub(ctx, socket_type::sub);
    sub.set(opt::subscribe, "");
    sub.set(opt::rcvhwm, 1);
    sub.set(opt::linger, 0);
    const auto ep = bind_ephemeral(sub);
    socket pub(ctx, socket_type::pub);
    pub.set(opt::sndhwm, 0);
    pub.set(opt::linger, 0);
    pub.connect(ep);
    std::this_thread::sleep_for(50ms);
    for (int i = 0; i < 100'000; ++i) ASSERT_TRUE(pub.send(std::string(1000, 'x')));
    // ~100 MB queued towards a subscriber that never reads: close must not wait.
    const auto t0 = std::chrono::steady_clock::now();
    pub.close();
    EXPECT_LT(std::chrono::steady_clock::now() - t0, 500ms);
}

TEST(Lifecycle, BindErrors) {
    context ctx;
    socket a(ctx, socket_type::rep);
    a.set(opt::linger, 0);
    const auto ep = bind_ephemeral(a);
    socket b(ctx, socket_type::rep);
    b.set(opt::linger, 0);
    try {
        b.bind(ep);
        FAIL() << "expected EADDRINUSE";
    } catch (const mq::error& e) {
        EXPECT_EQ(e.code(), std::error_code(EADDRINUSE, std::system_category()));
    }
    EXPECT_THROW(b.bind("ipc:///tmp/x"), mq::error);
    EXPECT_THROW(b.connect("tcp://nohost.invalid:1"), mq::error);
}

TEST(Lifecycle, OptionsRoundTrip) {
    context ctx;
    socket s(ctx, socket_type::sub);
    s.set(opt::sndhwm, 42);
    EXPECT_EQ(s.get(opt::sndhwm), 42);
    s.set(opt::linger, 0);
    EXPECT_EQ(s.get(opt::linger), 0);
    s.set(opt::maxmsgsize, std::int64_t{1024});
    EXPECT_EQ(s.get(opt::maxmsgsize), 1024);
    EXPECT_THROW(s.set(opt::sndhwm, -5), mq::error);
    socket p(ctx, socket_type::pub);
    EXPECT_THROW(p.set(opt::subscribe, "x"), mq::error); // only SUB subscribes
    s.bind("tcp://127.0.0.1:0");
    EXPECT_TRUE(s.get(opt::last_endpoint).starts_with("tcp://127.0.0.1:"));
    p.set(opt::linger, 0);
}

TEST(Lifecycle, PollMultipleSocketsAndTimeout) {
    context ctx;
    socket rep1(ctx, socket_type::rep), rep2(ctx, socket_type::rep);
    set_timeouts(rep1);
    set_timeouts(rep2);
    socket req1(ctx, socket_type::req), req2(ctx, socket_type::req);
    set_timeouts(req1);
    set_timeouts(req2);
    req1.connect(bind_ephemeral(rep1));
    req2.connect(bind_ephemeral(rep2));

    poll_item items[] = {{&rep1, -1, poll_events::pollin}, {&rep2, -1, poll_events::pollin}};
    auto t0 = std::chrono::steady_clock::now();
    auto n = mq::poll(items, 50ms);
    ASSERT_TRUE(n);
    EXPECT_EQ(*n, 0);
    EXPECT_GE(std::chrono::steady_clock::now() - t0, 45ms);

    ASSERT_TRUE(req2.send("two"));
    n = mq::poll(items, 2000ms);
    ASSERT_TRUE(n);
    EXPECT_EQ(*n, 1);
    EXPECT_FALSE(any(items[0].revents & poll_events::pollin));
    EXPECT_TRUE(any(items[1].revents & poll_events::pollin));
    EXPECT_EQ(recv_str(rep2), "two");
}

TEST(Lifecycle, MaxMsgSizeDropsConnection) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    set_timeouts(rep, 300);
    rep.set(opt::maxmsgsize, std::int64_t{100});
    socket req(ctx, socket_type::req);
    set_timeouts(req, 300);
    req.connect(bind_ephemeral(rep));
    ASSERT_TRUE(req.send(std::string(1000, 'x')));
    EXPECT_FALSE(rep.recv());
}
