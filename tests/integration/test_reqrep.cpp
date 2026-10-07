#include <gtest/gtest.h>

#include <set>
#include <thread>
#include <vector>

#include "mq/mq.hpp"
#include "support/test_util.hpp"

using namespace mq;
using mq::test::bind_ephemeral;
using mq::test::recv_str;
using mq::test::set_timeouts;

TEST(ReqRep, BasicRoundTrip) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    socket req(ctx, socket_type::req);
    set_timeouts(rep);
    set_timeouts(req);
    req.connect(bind_ephemeral(rep));

    ASSERT_TRUE(req.send("hello"));
    EXPECT_EQ(recv_str(rep), "hello");
    ASSERT_TRUE(rep.send("world"));
    EXPECT_EQ(recv_str(req), "world");
}

TEST(ReqRep, ManyRoundTripsAcrossThreads) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    set_timeouts(rep);
    const auto ep = bind_ephemeral(rep);
    constexpr int n = 10'000;

    std::thread server([&] {
        for (int i = 0; i < n; ++i) {
            auto m = rep.recv();
            ASSERT_TRUE(m);
            ASSERT_TRUE(rep.send(*m));
        }
    });
    socket req(ctx, socket_type::req);
    set_timeouts(req);
    req.connect(ep);
    for (int i = 0; i < n; ++i) {
        const auto body = std::to_string(i);
        ASSERT_TRUE(req.send(body));
        ASSERT_EQ(recv_str(req), body);
    }
    server.join();
}

TEST(ReqRep, Multipart) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    socket req(ctx, socket_type::req);
    set_timeouts(rep);
    set_timeouts(req);
    req.connect(bind_ephemeral(rep));

    std::vector<message> parts;
    parts.emplace_back(std::string_view("a"));
    parts.emplace_back(std::string(5000, 'b'));
    parts.emplace_back(std::string_view(""));
    ASSERT_TRUE(req.send_multipart(parts));

    auto got = rep.recv_multipart();
    ASSERT_TRUE(got);
    ASSERT_EQ(got->size(), 3u);
    EXPECT_EQ((*got)[0].to_string(), "a");
    EXPECT_EQ((*got)[1].size(), 5000u);
    EXPECT_EQ((*got)[2].size(), 0u);
    ASSERT_TRUE(rep.send_multipart(*got));

    auto back = req.recv_multipart();
    ASSERT_TRUE(back);
    ASSERT_EQ(back->size(), 3u);
    EXPECT_EQ((*back)[1].size(), 5000u);
}

TEST(ReqRep, StateMachineErrors) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    socket req(ctx, socket_type::req);
    set_timeouts(rep);
    set_timeouts(req);
    req.connect(bind_ephemeral(rep));

    auto r = req.recv(recv_flags::dontwait); // REQ must send first
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), errc::fsm);
    auto s = rep.send("x", send_flags::dontwait); // REP must receive first
    ASSERT_FALSE(s);
    EXPECT_EQ(s.error(), errc::fsm);

    ASSERT_TRUE(req.send("q"));
    auto s2 = req.send("again", send_flags::dontwait);
    ASSERT_FALSE(s2);
    EXPECT_EQ(s2.error(), errc::fsm);
}

TEST(ReqRep, NoPeerWouldBlock) {
    context ctx;
    socket req(ctx, socket_type::req);
    set_timeouts(req, 100);
    auto r = req.send("x", send_flags::dontwait);
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), errc::again);
    auto t = req.send("x"); // sndtimeo = 100 ms
    ASSERT_FALSE(t);
    EXPECT_EQ(t.error(), errc::again);
}

TEST(ReqRep, RecvTimeout) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    set_timeouts(rep, 50);
    bind_ephemeral(rep);
    const auto t0 = std::chrono::steady_clock::now();
    auto r = rep.recv();
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), errc::again);
    EXPECT_GE(std::chrono::steady_clock::now() - t0, std::chrono::milliseconds(45));
}

TEST(ReqRep, ReqRoundRobinsOverReps) {
    context ctx;
    constexpr int nrep = 3;
    std::vector<socket> reps;
    std::vector<std::string> eps;
    for (int i = 0; i < nrep; ++i) {
        reps.emplace_back(ctx, socket_type::rep);
        set_timeouts(reps.back());
        eps.push_back(bind_ephemeral(reps.back()));
    }
    socket req(ctx, socket_type::req);
    set_timeouts(req);
    for (auto& ep : eps) req.connect(ep);

    // Wait until all three connections are up: probe each REP with a request.
    std::set<int> seen;
    for (int round = 0; round < 60 && seen.size() < nrep; ++round) {
        ASSERT_TRUE(req.send("ping"));
        bool answered = false;
        while (!answered) {
            std::vector<poll_item> items;
            for (auto& r : reps) items.push_back({&r, -1, poll_events::pollin});
            auto n = mq::poll(items, std::chrono::milliseconds(2000));
            ASSERT_TRUE(n && *n > 0);
            for (int i = 0; i < nrep; ++i)
                if (any(items[static_cast<std::size_t>(i)].revents & poll_events::pollin)) {
                    EXPECT_EQ(recv_str(reps[static_cast<std::size_t>(i)]), "ping");
                    ASSERT_TRUE(reps[static_cast<std::size_t>(i)].send(std::to_string(i)));
                    seen.insert(std::stoi(recv_str(req)));
                    answered = true;
                    break;
                }
        }
    }
    EXPECT_EQ(seen.size(), static_cast<std::size_t>(nrep));
}

TEST(ReqRep, RepFairQueuesAndRoutesReplies) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    set_timeouts(rep);
    const auto ep = bind_ephemeral(rep);
    constexpr int nreq = 3;
    std::vector<socket> reqs;
    for (int i = 0; i < nreq; ++i) {
        reqs.emplace_back(ctx, socket_type::req);
        set_timeouts(reqs.back());
        reqs.back().connect(ep);
    }
    for (int i = 0; i < nreq; ++i) ASSERT_TRUE(reqs[static_cast<std::size_t>(i)].send("from" + std::to_string(i)));
    for (int i = 0; i < nreq; ++i) {
        auto body = recv_str(rep);
        ASSERT_EQ(body.substr(0, 4), "from");
        ASSERT_TRUE(rep.send("to" + body.substr(4)));
    }
    for (int i = 0; i < nreq; ++i) EXPECT_EQ(recv_str(reqs[static_cast<std::size_t>(i)]), "to" + std::to_string(i));
}

TEST(ReqRep, IncompatibleSocketTypesNeverConnect) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    set_timeouts(rep, 300);
    socket pub(ctx, socket_type::sub); // SUB cannot talk to REP
    pub.set(opt::linger, 0);
    pub.connect(bind_ephemeral(rep));
    auto r = rep.recv();
    ASSERT_FALSE(r);
    EXPECT_EQ(r.error(), errc::again);
}

TEST(ReqRep, LargeMessages) {
    context ctx;
    socket rep(ctx, socket_type::rep);
    socket req(ctx, socket_type::req);
    set_timeouts(rep);
    set_timeouts(req);
    req.connect(bind_ephemeral(rep));
    for (std::size_t size : {std::size_t{70'000}, std::size_t{1} << 20, std::size_t{8} << 20}) {
        message m(size);
        auto* p = static_cast<unsigned char*>(m.data());
        for (std::size_t i = 0; i < size; ++i) p[i] = static_cast<unsigned char>(i * 31);
        ASSERT_TRUE(req.send(m));
        auto got = rep.recv();
        ASSERT_TRUE(got);
        ASSERT_EQ(got->size(), size);
        auto* q = static_cast<const unsigned char*>(got->data());
        for (std::size_t i = 0; i < size; i += 997) ASSERT_EQ(q[i], static_cast<unsigned char>(i * 31));
        ASSERT_TRUE(rep.send(*got));
        auto back = req.recv();
        ASSERT_TRUE(back);
        ASSERT_EQ(back->size(), size);
    }
}
